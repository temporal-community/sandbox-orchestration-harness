"""Worker-owned durable pending delivery with optional terminal HTTP observation."""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import timedelta
import json
import logging
import os
from pathlib import Path
import time
from typing import Literal, cast
from urllib.request import Request, urlopen

from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from native_archive import CaptureStore, SOURCE, RECORD_BYTES, RUN_BYTES, STORE_BYTES, encoded, replace_jsonl
from native_records import NativeRecord

NATIVE_TOPIC = "native_claude_records_v1"
Policy = Literal["disabled", "best-effort", "durable", "required"]
POLICIES = ("disabled", "best-effort", "durable", "required")
logger = logging.getLogger(__name__)


def policy() -> Policy:
    """Read the configured observation policy; reject unsupported values."""
    value = os.environ.get("AGENT_KIT_NATIVE_TELEMETRY_POLICY", "durable")
    if value not in POLICIES:
        raise ValueError("unsupported native observation policy")
    return cast(Policy, value)


def capture_path() -> Path:
    """Locate the worker's pending-only log on its separate named volume."""
    return Path(os.environ.get("AGENT_KIT_NATIVE_OUTBOX", "/outbox/pending.jsonl"))


class PendingOutbox:
    """One bounded FIFO and bounded control metadata, never a replay archive."""

    def __init__(self, path: Path, deployment: str) -> None:
        """Recover one deployment's pending FIFO and control state, or initialize it durably."""
        self.path = path
        self.deployment = deployment
        self.runs: dict[str, dict] = {}
        self.entries: list[dict] = []
        self.next_id = 0
        self.uncertain = False
        self.source_id: str | None = None
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if path.exists():
            if path.stat().st_size > STORE_BYTES:
                raise OSError("native outbox exceeds storage bound")
            try:
                with path.open("rb") as stream:
                    header = json.loads(next(stream))
                    if not isinstance(header, dict) or header.get("type") != "outbox":
                        raise ValueError("invalid native outbox header")
                    if header["deployment_id"] != deployment:
                        raise OSError("native outbox deployment identity mismatch")
                    self.runs = header["runs"]
                    self.next_id = header["next_id"]
                    if not isinstance(self.runs, dict) or type(self.next_id) is not int:
                        self.runs = {}
                        raise ValueError("invalid native outbox metadata")
                    if any(not isinstance(value, dict) or not {"count", "bytes", "gap", "finished", "updated"} <= value.keys() for value in self.runs.values()):
                        self.runs = {}
                        raise ValueError("invalid native outbox run metadata")
                    self.source_id = header.get("source_id")
                    self.uncertain = header.get("uncertain", False)
                    for line in stream:
                        if len(line) > RECORD_BYTES + 8192 or not line.endswith(b"\n"):
                            raise ValueError("partial native outbox entry")
                        entry = json.loads(line)
                        if not isinstance(entry, dict) or entry.get("type") not in ("record", "checkpoint") or type(entry.get("envelope_id")) is not int:
                            raise ValueError("invalid native outbox envelope")
                        if entry["type"] == "record":
                            NativeRecord(**entry["record"])
                        self.entries.append(entry)
                if len(self.entries) > 128 or len(self.runs) > 1024:
                    raise ValueError("native outbox capacity exceeded")
            except (ValueError, KeyError, TypeError, StopIteration):
                self.uncertain = True
                for value in self.runs.values():
                    value["gap"] = True
                for entry in self.entries:
                    if entry.get("type") == "checkpoint":
                        entry["complete"] = False
            for value in self.runs.values():
                if not value.get("finished", False):
                    value["gap"] = True
            for entry in self.entries:
                if entry["type"] == "checkpoint":
                    # A queued transport-close candidate is not a receiver ACK.
                    self.state(entry["workflow_id"], entry["run_id"])["gap"] = True
                    entry["complete"] = False
        pending_runs = {(entry.get("record", entry).get("workflow_id"), entry.get("record", entry).get("run_id")) for entry in self.entries}
        for key, value in list(self.runs.items()):
            if tuple(json.loads(key)) not in pending_runs and value["updated"] < time.time() - 24 * 3600:
                del self.runs[key]
        self.save()

    @staticmethod
    def key(workflow: str, run: str) -> str:
        """Encode an unambiguous exact-run key for durable control metadata."""
        return json.dumps([workflow, run])

    def state(self, workflow: str, run: str) -> dict:
        """Return mutable exact-run control state, rejecting creation beyond the run bound."""
        key = self.key(workflow, run)
        if key not in self.runs:
            if len(self.runs) >= 1024:
                raise ValueError("native outbox run limit reached")
            self.runs[key] = {"count": 0, "bytes": 0, "gap": self.uncertain,
                              "finished": False, "mirror_state": "disabled", "mirror_pending": 0,
                              "mirror_gap": False, "updated": time.time()}
        return self.runs[key]

    def save(self) -> None:
        """Atomically persist bounded control state and pending payloads with directory fsync."""
        rows = [{"type": "outbox", "deployment_id": self.deployment,
                 "next_id": self.next_id, "runs": self.runs, "source_id": self.source_id,
                 "uncertain": self.uncertain}, *self.entries]
        if sum(len(encoded(row)) for row in rows) > STORE_BYTES:
            raise ValueError("native outbox storage limit reached")
        replace_jsonl(self.path, rows)

    def add(self, body: dict) -> int:
        """Commit a stable FIFO envelope identifier; reject a full or unavailable outbox."""
        if len(self.entries) >= 128:
            raise ValueError("native outbox queue limit reached")
        identity = self.next_id
        self.entries.append({**body, "deployment_id": self.deployment, "envelope_id": identity})
        self.next_id += 1
        try:
            self.save()
        except Exception:
            self.entries.pop()
            self.next_id -= 1
            raise
        return identity

    def ack(self, identity: int) -> None:
        """Remove only the acknowledged head atomically and retain it if persistence fails."""
        if not self.entries or self.entries[0]["envelope_id"] != identity:
            raise ValueError("native outbox acknowledgement is out of order")
        entry = self.entries.pop(0)
        state = self.state(entry["workflow_id"], entry["run_id"]) if entry["type"] == "checkpoint" else None
        finished = state["finished"] if state is not None else None
        if state is not None:
            state["finished"] = True
        try:
            self.save()
        except Exception:
            self.entries.insert(0, entry)
            if state is not None:
                state["finished"] = finished
            raise

    def status(self, workflow: str, run: str) -> dict:
        """Report producer control state without exposing acknowledged payloads as replay."""
        value = self.runs.get(self.key(workflow, run))
        return {"capture_state": "unknown" if value is None else "incomplete" if value["gap"] else "sealed" if value["finished"] else "open",
                "gap": value["gap"] if value else True,
                "mirror_state": value["mirror_state"] if value else "disabled",
                "next_offset": value["count"] if value else 0}


class CaptureService:
    """Persist locally before durable callbacks, then POST in FIFO order."""

    def __init__(self, path: Path, selected: Policy) -> None:
        """Initialize worker publication; only required policy propagates unavailable storage."""
        self.policy = selected
        self.path = path
        self.store: PendingOutbox | None = None
        self.client: Client | None = None
        self.queue: asyncio.Queue[NativeRecord] = asyncio.Queue(maxsize=128)
        self.queue_bytes = 0
        self.failed: set[tuple[str, str]] = set()
        self.completeness_unknown = False
        self.task: asyncio.Task[None] | None = None
        self.accepting = True
        self.url = os.environ.get("AGENT_KIT_TERMINAL_URL", "http://terminal:8002").rstrip("/") + "/ingest"
        self.deployment = os.environ.get("AGENT_KIT_DEPLOYMENT_ID", "local")
        self.source_id: str | None = None
        self.busy: set[int] = set()
        if selected != "disabled":
            try:
                self.store = PendingOutbox(path, self.deployment)
                self.source_id = self.store.source_id
            except (OSError, ValueError):
                self.completeness_unknown = True
                if selected == "required":
                    raise
                logger.exception("native outbox unavailable; stock handling continues")

    def degraded(self, workflow: str, run: str) -> None:
        """Record bounded sticky gap state and prevent queued candidates from claiming completion."""
        if len(self.failed) < 128:
            self.failed.add((workflow, run))
        elif (workflow, run) not in self.failed:
            self.completeness_unknown = True
        if self.store:
            try:
                self.store.state(workflow, run)["gap"] = True
                for entry in self.store.entries:
                    if entry.get("type") == "checkpoint" and (entry["workflow_id"], entry["run_id"]) == (workflow, run):
                        entry["complete"] = False
                self.store.save()
            except (OSError, ValueError):
                self.completeness_unknown = True
                logger.exception("could not persist native capture gap")

    def _append(self, record: NativeRecord) -> int:
        if self.store is None:
            raise OSError("native outbox unavailable")
        size = len(encoded(asdict(record)))
        if size > RECORD_BYTES:
            raise ValueError("native capture record exceeds byte limit")
        state = self.store.state(record.workflow_id, record.run_id)
        if state["bytes"] + size > RUN_BYTES:
            raise ValueError("native capture run byte limit reached")
        # A later native connection extends the same run before its terminal seal.
        self.store.entries[:] = [entry for entry in self.store.entries
                                 if not (entry["type"] == "checkpoint" and
                                         (entry["workflow_id"], entry["run_id"]) == (record.workflow_id, record.run_id))]
        state["finished"] = False
        state["count"] += 1
        state["bytes"] += size
        state["updated"] = time.time()
        state["mirror_state"] = "pending" if self.policy == "required" else "disabled"
        if self.policy == "required":
            state["mirror_pending"] = state.get("mirror_pending", 0) + 1
        try:
            return self.store.add({"type": "record", "record": asdict(record),
                                   "mirror_state": "pending" if self.policy == "required" else "disabled"})
        except Exception:
            state["count"] -= 1
            state["bytes"] -= size
            if self.policy == "required":
                state["mirror_pending"] -= 1
            raise

    async def capture(self, record: NativeRecord) -> None:
        """Optional observation never waits for HTTP or prevents stock mapping."""
        if self.policy == "disabled":
            return
        try:
            if not self.accepting or self.store is None:
                raise OSError("native capture intake unavailable")
            if self.policy == "best-effort":
                size = len(encoded(asdict(record)))
                if size > RECORD_BYTES or self.queue_bytes + size > RUN_BYTES:
                    raise ValueError("native capture queue byte limit reached")
                self.queue.put_nowait(record)
                self.queue_bytes += size
            else:
                identity = self._append(record)
                if self.policy == "required":
                    self.busy.add(identity)
                    try:
                        await self.publish(record)
                        self._mirror_ack(identity, record, "accepted")
                    finally:
                        self.busy.discard(identity)
        except Exception:
            self.degraded(record.workflow_id, record.run_id)
            if self.policy == "required":
                raise
            logger.exception("optional native capture failed; stock handling continues")

    def _mirror_ack(self, identity: int, record: NativeRecord, result: str) -> None:
        if self.store is None:
            raise OSError("native outbox unavailable")
        for entry in self.store.entries:
            if entry["envelope_id"] == identity:
                previous = entry["mirror_state"]
                entry["mirror_state"] = result
                break
        else:
            raise ValueError("native mirror acknowledgement has no pending record")
        state = self.store.state(record.workflow_id, record.run_id)
        if previous == "pending":
            state["mirror_pending"] = max(0, state.get("mirror_pending", 1) - 1)
        state["mirror_gap"] = state.get("mirror_gap", False) or result == "undeliverable"
        state["mirror_state"] = "undeliverable" if state["mirror_gap"] else "pending" if state["mirror_pending"] else "caught-up"
        self.store.save()

    async def finish(self, workflow: str, run: str, complete: bool) -> None:
        """Queue a terminal checkpoint after the producer's committed records."""
        if self.policy == "disabled":
            return
        try:
            if self.policy == "best-effort":
                await asyncio.wait_for(self.queue.join(), timeout=1)
            if self.store is None:
                raise OSError("native outbox unavailable")
            state = self.store.state(workflow, run)
            state["gap"] |= not complete or self.completeness_unknown or (workflow, run) in self.failed
            self.store.add({"type": "checkpoint", "workflow_id": workflow, "run_id": run,
                            "complete": not state["gap"], "expected_records": state["count"],
                            "mirror_state": state["mirror_state"]})
        except Exception:
            self.degraded(workflow, run)
            if self.policy == "required":
                raise

    async def publish(self, record: NativeRecord) -> None:
        """Preserve the explicit required Workflow Signal policy independently."""
        if self.policy != "required":
            return
        if self.client is None:
            raise OSError("native mirror publisher is unavailable")
        handle = self.client.get_workflow_handle(record.workflow_id, run_id=record.run_id)
        async with asyncio.timeout(2):
            if (await handle.describe()).status != WorkflowExecutionStatus.RUNNING:
                raise ValueError("native mirror run is closed")
            stream = WorkflowStreamClient(handle, client=self.client, max_retry_duration=timedelta(seconds=1))
            stream.topic(NATIVE_TOPIC, type=NativeRecord).publish(record)
            await stream.flush()

    def _post(self, body: dict) -> dict:
        request = Request(self.url, data=encoded(body), headers={"Content-Type": "application/json"}, method="POST")
        with urlopen(request, timeout=2) as response:
            data = response.read(8193)
            if len(data) > 8192:
                raise ValueError("native acknowledgement exceeds byte limit")
            result = json.loads(data)
        record = body.get("record", body)
        if (result.get("accepted") is not True
                or any(result.get(key) != record[key] for key in ("workflow_id", "run_id"))
                or any(result.get(key) != body[key] for key in ("envelope_id", "deployment_id"))):
            raise ValueError("native acknowledgement identity mismatch")
        source = result.get("source_id")
        if not isinstance(source, str) or not source:
            raise ValueError("native acknowledgement lacks archive identity")
        if self.source_id is not None and source != self.source_id:
            raise ValueError("native archive identity changed; pending delivery retained")
        if body["type"] == "record":
            if type(result.get("offset")) is not int or result["offset"] < 0:
                raise ValueError("invalid native record acknowledgement")
        elif result.get("expected_records") != body["expected_records"]:
            raise ValueError("native checkpoint acknowledgement mismatch")
        return result

    async def run(self) -> None:
        """Retry finite HTTP calls with bounded pacing and ordered ACK removal."""
        backoff = .1
        while True:
            try:
                while not self.queue.empty():
                    record = self.queue.get_nowait()
                    self.queue_bytes -= len(encoded(asdict(record)))
                    try:
                        self._append(record)
                    except Exception:
                        self.degraded(record.workflow_id, record.run_id)
                        logger.exception("optional queued native capture failed")
                    finally:
                        self.queue.task_done()
                store = self.store
                if store and store.entries:
                    body = store.entries[0]
                    identity = body["envelope_id"]
                    if identity in self.busy:
                        await asyncio.sleep(.01)
                        continue
                    if body["type"] == "checkpoint":
                        # A transport close is not the lifetime of the whole run.
                        # Hold its seal until every native connection has stopped.
                        if self.client is None:
                            raise OSError("native checkpoint run authority unavailable")
                        handle = self.client.get_workflow_handle(body["workflow_id"], run_id=body["run_id"])
                        async with asyncio.timeout(2):
                            if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                                await asyncio.sleep(.1)
                                continue
                        if not store.entries or store.entries[0]["envelope_id"] != identity:
                            continue
                        state = store.state(body["workflow_id"], body["run_id"])
                        body.update(expected_records=state["count"], complete=not state["gap"], mirror_state=state["mirror_state"])
                    if body["type"] == "record" and body.get("mirror_state") == "pending":
                        record = NativeRecord(**body["record"])
                        if self.policy == "required":
                            self.busy.add(identity)
                            try:
                                await self.publish(record)
                                self._mirror_ack(identity, record, "accepted")
                            except ValueError:
                                self._mirror_ack(identity, record, "undeliverable")
                            finally:
                                self.busy.discard(identity)
                        else:
                            body["mirror_state"] = "undeliverable"
                    result = await asyncio.to_thread(self._post, dict(body))
                    self.source_id = result["source_id"]
                    store.source_id = self.source_id
                    store.ack(identity)
                    backoff = .1
                    continue
                await asyncio.sleep(.05)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning("native terminal delivery unavailable; pending outbox retained", exc_info=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5)

    def start(self, client: Client) -> None:
        """Bind exact-run authority and start one publisher unless observation is disabled."""
        self.client = client
        if self.policy != "disabled":
            self.task = asyncio.create_task(self.run(), name="native-capture-publisher")

    async def close(self) -> None:
        """Drain briefly, retaining pending payloads when the receiver is unavailable."""
        self.accepting = False
        if self.task:
            deadline = asyncio.get_running_loop().time() + 3
            while asyncio.get_running_loop().time() < deadline:
                if self.queue.empty() and (self.store is None or not self.store.entries):
                    break
                await asyncio.sleep(.05)
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        while not self.queue.empty():
            record = self.queue.get_nowait()
            self.queue.task_done()
            self.degraded(record.workflow_id, record.run_id)
