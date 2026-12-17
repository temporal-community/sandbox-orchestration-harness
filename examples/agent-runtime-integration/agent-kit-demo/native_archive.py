"""Bounded single-writer JSONL archive with durable exact-run acknowledgements."""

from __future__ import annotations

from dataclasses import asdict
import json
import os
from pathlib import Path
import threading
import time
import uuid

from native_records import NativeRecord

SOURCE = "capture-v1"
RECORD_BYTES = 1024 * 1024
RUN_BYTES = 16 * 1024 * 1024
STORE_BYTES = 64 * 1024 * 1024
RETENTION = 24 * 3600
RUNS = 1024


def encoded(value: dict) -> bytes:
    """Encode one canonical JSONL entry without changing nested JSON strings."""
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def replace_jsonl(path: Path, rows: list[dict]) -> None:
    """Replace a bounded log atomically and persist its directory entry."""
    temporary = path.with_suffix(path.suffix + ".tmp")
    try:
        with temporary.open("wb") as stream:
            os.chmod(temporary, 0o600)
            for row in rows:
                stream.write(encoded(row))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


class CaptureStore:
    """Keep immutable records, cursor identity and sticky gap checkpoints in one log.

    The terminal process is the only writer. Readers can construct a fresh view;
    this object serializes concurrent access from its service's request handlers.
    """

    def __init__(self, path: Path, *, initialize: bool = True) -> None:
        """Load bounded replay or initialize a durable archive; reject unavailable storage."""
        self.path = Path(path)
        self.lock = threading.RLock()
        self.source_id = str(uuid.uuid4())
        self.runs: dict[tuple[str, str], dict] = {}
        self.damaged = False
        self.blocked = False
        if self.path.exists():
            self._load()
        elif initialize:
            self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            replace_jsonl(self.path, [{"type": "archive", "source_id": self.source_id}])
        else:
            raise FileNotFoundError(self.path)

    def _run(self, workflow: str, run: str) -> dict:
        key = (workflow, run)
        if key not in self.runs:
            if len(self.runs) >= RUNS:
                raise ValueError("native capture run limit reached")
            self.runs[key] = {"records": [], "identities": {}, "sequences": {}, "bytes": 0, "next_offset": 0,
                              "state": "open", "gap": self.damaged, "updated": time.time()}
        return self.runs[key]

    def _apply(self, row: dict) -> None:
        kind = row["type"]
        if kind == "archive":
            if not isinstance(row["source_id"], str) or not row["source_id"]:
                raise ValueError("invalid archive identity")
            self.source_id = row["source_id"]
            self.damaged = row.get("damaged", False)
            return
        value = self._run(row["workflow_id"], row["run_id"])
        if kind == "record":
            record = NativeRecord(**row["record"])
            if (record.workflow_id, record.run_id) != (row["workflow_id"], row["run_id"]) or type(row["offset"]) is not int:
                raise ValueError("invalid archive record identity")
            identity = (record.connection_id, record.kind, record.sequence)
            if identity in value["identities"] or row["offset"] != value["next_offset"]:
                raise ValueError("invalid archive record order")
            connection = (record.connection_id, record.kind)
            if record.sequence != value["sequences"].get(connection, 0) + 1:
                value.update(gap=True, state="incomplete")
            value["sequences"][connection] = record.sequence
            value["identities"][identity] = len(value["records"])
            value["records"].append(row)
            value["next_offset"] += 1
            value["bytes"] += len(encoded(row["record"]))
        elif kind == "checkpoint":
            if type(row["gap"]) is not bool or row["capture_state"] not in ("open", "sealed", "incomplete"):
                raise ValueError("invalid archive checkpoint")
            value["gap"] = value["gap"] or row["gap"]
            value["state"] = "incomplete" if value["gap"] else row["capture_state"]
            value["next_offset"] = row.get("next_offset", value["next_offset"])
            value["expired"] = row.get("expired", False)
            if "mirror_state" in row:
                value["mirror_state"] = row["mirror_state"]
        elif kind == "mirror":
            value["records"][row["offset"]]["mirror"] = row["mirror"]
        else:
            raise ValueError("unknown archive entry")
        value["updated"] = row.get("updated", time.time())

    def _load(self) -> None:
        if self.path.stat().st_size > STORE_BYTES:
            raise OSError("native archive exceeds storage bound")
        good = 0
        with self.path.open("rb") as stream:
            for line in stream:
                try:
                    if len(line) > RECORD_BYTES + 8192 or not line.endswith(b"\n"):
                        raise ValueError("partial archive line")
                    row = json.loads(line)
                    if not isinstance(row, dict) or (row.get("type") == "archive") != (good == 0):
                        raise ValueError("invalid archive header")
                    self._apply(row)
                    good += 1
                except (ValueError, KeyError, TypeError, IndexError):
                    self.damaged = True
                    break
        if not good:
            self.damaged = True
        if self.damaged:
            for value in self.runs.values():
                value.update(gap=True, state="incomplete")
            self._compact()

    def _compact(self) -> None:
        rows = [{"type": "archive", "source_id": self.source_id, "damaged": self.damaged}]
        for (workflow, run), value in self.runs.items():
            rows.extend(value["records"])
            rows.append({"type": "checkpoint", "workflow_id": workflow, "run_id": run,
                         "gap": value["gap"], "capture_state": value["state"],
                         "next_offset": value["next_offset"], "expired": value.get("expired", False),
                         **({"mirror_state": value["mirror_state"]} if "mirror_state" in value else {}),
                         "updated": value["updated"]})
        if sum(len(encoded(row)) for row in rows) > STORE_BYTES:
            raise OSError("native capture storage limit reached")
        replace_jsonl(self.path, rows)

    def _commit(self, row: dict) -> None:
        data = encoded(row)
        limit = STORE_BYTES - min(4 * 1024 * 1024, STORE_BYTES // 16) if row["type"] == "record" else STORE_BYTES
        if self.path.stat().st_size + len(data) > limit:
            self._compact()
        if self.path.stat().st_size + len(data) > limit:
            raise ValueError("native capture storage limit reached")
        # A failed write can leave an uncertain tail. Reload before another ACK.
        try:
            with self.path.open("ab") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        except OSError:
            self.blocked = True
            raise
        self._apply(row)

    def append(self, record: NativeRecord, *, mirror: str = "pending") -> int:
        """Fsync an immutable record and return its cursor; reject conflicts and bounds."""
        with self.lock:
            if self.blocked:
                raise OSError("native archive has an uncertain tail")
            if mirror not in ("disabled", "pending", "accepted", "undeliverable"):
                raise ValueError("invalid native mirror state")
            size = len(encoded(asdict(record)))
            if size > RECORD_BYTES:
                raise ValueError("native capture record exceeds byte limit")
            value = self._run(record.workflow_id, record.run_id)
            identity = (record.connection_id, record.kind, record.sequence)
            old = value["identities"].get(identity)
            if old is not None:
                if value["records"][old]["record"] != asdict(record):
                    raise ValueError("conflicting native observation identity")
                return old
            if value["state"] == "sealed" or value.get("expired"):
                raise ValueError("native capture is already sealed")
            if value["bytes"] + size > RUN_BYTES:
                raise ValueError("native capture storage limit reached")
            cursor = value["next_offset"]
            self._commit({"type": "record", "workflow_id": record.workflow_id, "run_id": record.run_id,
                          "offset": cursor, "record": asdict(record), "mirror": mirror, "updated": time.time()})
            return cursor

    def finish(self, workflow: str, run: str, complete: bool, expected_records: int | None = None,
               *, mirror_state: str | None = None) -> None:
        """Persist terminal proof, preserving earlier gaps and rejecting invalid mirror state."""
        with self.lock:
            if self.blocked:
                raise OSError("native archive has an uncertain tail")
            if mirror_state is not None and mirror_state not in ("disabled", "pending", "caught-up", "undeliverable"):
                raise ValueError("invalid native mirror state")
            value = self._run(workflow, run)
            gap = value["gap"] or not complete or self.damaged
            if expected_records is not None and expected_records != value["next_offset"]:
                gap = True
            self._commit({"type": "checkpoint", "workflow_id": workflow, "run_id": run,
                          "gap": gap, "capture_state": "incomplete" if gap else "sealed",
                          **({"mirror_state": mirror_state} if mirror_state is not None else {}),
                          "updated": time.time()})

    def mark_incomplete(self, workflow: str, run: str, reason: str = "gap") -> None:
        """Persist an irreversible gap for the exact run; reason describes the caller's cause."""
        self.finish(workflow, run, False)

    def recover(self) -> None:
        """Mark interrupted runs incomplete and expire payloads while retaining cursor tombstones."""
        with self.lock:
            for (workflow, run), value in list(self.runs.items()):
                expired = value["updated"] < time.time() - RETENTION
                if value["state"] == "open" or expired:
                    self.finish(workflow, run, False)
                if expired:
                    value.update(records=[], identities={}, bytes=0, expired=True)
            self._compact()

    def rows(self, workflow: str, run: str, offset: int = 0, limit: int = 128) -> list[dict]:
        """Return at most 128 exact-run records from the inclusive canonical cursor."""
        with self.lock:
            value = self.runs.get((workflow, run))
            return [] if value is None else [
                {"source": SOURCE, "source_id": self.source_id, "workflow_id": workflow,
                 "run_id": run, "offset": row["offset"], "record": dict(row["record"])}
                for row in value["records"] if row["offset"] >= max(0, offset)][:min(128, max(0, limit))]

    def status(self, workflow: str, run: str) -> dict:
        """Report archive identity, cursor, completeness and independent mirror proof."""
        with self.lock:
            value = self.runs.get((workflow, run))
            records = value["records"] if value else []
            mirrors = {row.get("mirror", "disabled") for row in records}
            mirror = next((state for state in ("undeliverable", "pending", "disabled") if state in mirrors), "caught-up")
            if value:
                mirror = value.get("mirror_state", mirror)
            return {"source": SOURCE, "source_id": self.source_id, "workflow_id": workflow, "run_id": run,
                    "state": "capture-status", "capture_state": value["state"] if value else "unknown",
                    "gap": value["gap"] if value else True, "next_offset": value["next_offset"] if value else 0,
                    "tail_offset": value["next_offset"] - 1 if value else -1,
                    "expired": value.get("expired", False) if value else False, "mirror_state": mirror}

    def pending(self) -> tuple[str, str, int, str] | None:
        """Return the first pending legacy mirror record, or None when none remains."""
        with self.lock:
            for (workflow, run), value in self.runs.items():
                for row in value["records"]:
                    if row.get("mirror") == "pending":
                        return workflow, run, row["offset"], json.dumps(row["record"])
            return None

    def mirrored(self, workflow: str, run: str, offset: int, state: str) -> None:
        """Persist a legacy mirror acknowledgement without removing canonical replay."""
        with self.lock:
            if state not in ("accepted", "pending", "disabled", "undeliverable"):
                raise ValueError("invalid native mirror state")
            self._commit({"type": "mirror", "workflow_id": workflow, "run_id": run,
                          "offset": offset, "mirror": state, "updated": time.time()})
