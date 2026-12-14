"""Bounded local native replay and an explicitly required exact-run mirror.

Committed records survive worker restart on this host. Optional storage failures
continue execution and can lose records; a missing terminal seal is never complete.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from collections.abc import Iterator
from dataclasses import asdict
from datetime import timedelta
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
from typing import Literal, TypedDict, cast

from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from native_observer import NATIVE_TOPIC, NativeRecord

SOURCE = "capture-v1"
Policy = Literal["disabled", "best-effort", "durable", "required"]
MirrorState = Literal["disabled", "pending", "caught-up", "undeliverable"]
POLICIES = ("disabled", "best-effort", "durable", "required")
RECORD_BYTES = 1024 * 1024
STORE_BYTES = 64 * 1024 * 1024
RUN_BYTES = 16 * 1024 * 1024
RETENTION = 24 * 3600
logger = logging.getLogger(__name__)


class RecordFields(TypedDict):
    kind: Literal["input", "output"]
    workflow_id: str
    run_id: str
    connection_id: str
    sequence: int
    query_context_json: str
    message_json: str


class CaptureRow(TypedDict):
    source: str
    workflow_id: str
    run_id: str
    offset: int
    record: RecordFields


class CaptureStatus(TypedDict):
    source: str
    workflow_id: str
    run_id: str
    state: str
    capture_state: str
    gap: bool
    next_offset: int
    mirror_state: MirrorState


def policy() -> Policy:
    value = os.environ.get("AGENT_KIT_NATIVE_TELEMETRY_POLICY", "durable")
    if value not in POLICIES:
        raise ValueError("unsupported native observation policy")
    return cast(Policy, value)


def capture_path() -> Path:
    """Locate shared single-host replay storage independently of client connections."""
    return Path(os.environ.get("AGENT_KIT_OUTPUT", "/tmp/agent-kit-native-output")) / "telemetry" / "capture.sqlite3"


class CaptureStore:
    """Keep immutable records, per-run cursors and terminal checkpoints together."""

    def __init__(self, path: Path, *, initialize: bool = True) -> None:
        self.path = path
        if initialize:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            with self.open() as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS runs (
                        workflow TEXT, run TEXT, state TEXT NOT NULL DEFAULT 'open',
                        gap INTEGER NOT NULL DEFAULT 0, updated REAL NOT NULL,
                        PRIMARY KEY(workflow,run));
                    CREATE TABLE IF NOT EXISTS records (
                        workflow TEXT, run TEXT, offset INTEGER, identity TEXT,
                        payload TEXT NOT NULL, size INTEGER NOT NULL, created REAL,
                        mirror TEXT NOT NULL DEFAULT 'pending',
                        PRIMARY KEY(workflow,run,offset), UNIQUE(workflow,run,identity));
                """)
            path.chmod(0o600)

    @contextmanager
    def open(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=0.1)
        try:
            db.execute("PRAGMA synchronous=FULL")
            pagesize = db.execute("PRAGMA page_size").fetchone()[0]
            db.execute(f"PRAGMA max_page_count={STORE_BYTES // pagesize}")
            with db:
                yield db
        finally:
            db.close()

    def append(self, record: NativeRecord, *, mirror: Literal["disabled", "pending"] = "pending") -> int:
        """Commit one immutable observation and mirror policy; return its run cursor."""
        payload = json.dumps(asdict(record), ensure_ascii=False, sort_keys=True)
        size = len(payload.encode())
        if size > RECORD_BYTES:
            raise ValueError("native capture record exceeds byte limit")
        identity = json.dumps([record.connection_id, record.kind, record.sequence])
        with self.open() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT offset,payload FROM records WHERE workflow=? AND run=? AND identity=?",
                             (record.workflow_id, record.run_id, identity)).fetchone()
            if old:
                if old[1] != payload:
                    raise ValueError("conflicting native observation identity")
                return old[0]
            total = db.execute("SELECT COALESCE(SUM(size),0) FROM records").fetchone()[0]
            used = db.execute("SELECT COALESCE(SUM(size),0),COALESCE(MAX(offset)+1,0) FROM records WHERE workflow=? AND run=?",
                              (record.workflow_id, record.run_id)).fetchone()
            if total + size > STORE_BYTES or used[0] + size > RUN_BYTES:
                raise ValueError("native capture storage limit reached")
            existing = db.execute("SELECT state FROM runs WHERE workflow=? AND run=?", (record.workflow_id, record.run_id)).fetchone()
            if existing is None and db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] >= 1024:
                raise ValueError("native capture run limit reached")
            if existing and existing[0] == "sealed":
                raise ValueError("native capture is already sealed")
            db.execute("INSERT INTO runs(workflow,run,updated) VALUES(?,?,?) ON CONFLICT(workflow,run) DO UPDATE SET updated=excluded.updated",
                       (record.workflow_id, record.run_id, time.time()))
            db.execute("INSERT INTO records(workflow,run,offset,identity,payload,size,created,mirror) VALUES(?,?,?,?,?,?,?,?)",
                       (record.workflow_id, record.run_id, used[1], identity, payload, size, time.time(), mirror))
            return used[1]

    def finish(self, workflow: str, run: str, complete: bool) -> None:
        """Commit terminal proof; an earlier known gap is irreversible."""
        with self.open() as db:
            if db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] >= 1024 and not db.execute("SELECT 1 FROM runs WHERE workflow=? AND run=?", (workflow, run)).fetchone():
                raise sqlite3.OperationalError("native capture run limit reached")
            db.execute("INSERT INTO runs(workflow,run,state,gap,updated) VALUES(?,?,?,?,?) ON CONFLICT(workflow,run) DO UPDATE SET state=CASE WHEN runs.gap=1 THEN 'incomplete' ELSE excluded.state END,gap=MAX(runs.gap,excluded.gap),updated=excluded.updated",
                       (workflow, run, "sealed" if complete else "incomplete", int(not complete), time.time()))

    def recover(self) -> None:
        """Mark interrupted capture incomplete and expire old record payloads."""
        with self.open() as db:
            db.execute("UPDATE runs SET state='incomplete',gap=1 WHERE state='open'")
            # Keep expired run tombstones so missing replay cannot look complete.
            db.execute("UPDATE runs SET state='incomplete',gap=1 WHERE updated<?", (time.time() - RETENTION,))
            db.execute("DELETE FROM records WHERE created<?", (time.time() - RETENTION,))

    def rows(self, workflow: str, run: str, offset: int) -> list[CaptureRow]:
        """Read at most 128 records under this exact run's cursor namespace."""
        with self.open() as db:
            rows = db.execute("SELECT offset,payload FROM records WHERE workflow=? AND run=? AND offset>=? ORDER BY offset LIMIT 128", (workflow, run, offset)).fetchall()
        return [{"source": SOURCE, "workflow_id": workflow, "run_id": run,
                 "offset": cursor, "record": json.loads(payload)} for cursor, payload in rows]

    def status(self, workflow: str, run: str) -> CaptureStatus:
        """Separate terminal capture proof from live mirror acknowledgement."""
        with self.open() as db:
            row = db.execute("SELECT state,gap FROM runs WHERE workflow=? AND run=?", (workflow, run)).fetchone()
            mirrors = dict(db.execute("SELECT mirror,COUNT(*) FROM records WHERE workflow=? AND run=? GROUP BY mirror", (workflow, run)))
            tail = db.execute("SELECT COALESCE(MAX(offset)+1,0) FROM records WHERE workflow=? AND run=?", (workflow, run)).fetchone()[0]
        return {"source": SOURCE, "workflow_id": workflow, "run_id": run,
                "state": "capture-status", "capture_state": row[0] if row else "unknown",
                "gap": bool(row[1]) if row else True,
                "next_offset": tail,
                "mirror_state": "disabled" if mirrors.get("disabled") else "undeliverable" if mirrors.get("undeliverable") else "pending" if mirrors.get("pending") else "caught-up"}

    def pending(self) -> tuple[str, str, int, str] | None:
        """Return one persisted pending mirror record, never an unbounded batch."""
        with self.open() as db:
            return db.execute("SELECT workflow,run,offset,payload FROM records WHERE mirror='pending' ORDER BY created,offset LIMIT 1").fetchone()

    def mirrored(self, workflow: str, run: str, offset: int, state: str) -> None:
        """Retain replay payload while recording mirror delivery separately."""
        with self.open() as db:
            db.execute("UPDATE records SET mirror=? WHERE workflow=? AND run=? AND offset=?", (state, workflow, run, offset))


class CaptureService:
    """Worker-owned capture intake and supervised finite remote attempts."""

    def __init__(self, path: Path, selected: Policy) -> None:
        self.policy = selected
        self.path = path
        self.store: CaptureStore | None = None
        self.client: Client | None = None
        self.queue: asyncio.Queue[NativeRecord] = asyncio.Queue(maxsize=128)
        self.failed: set[tuple[str, str]] = set()
        self.completeness_unknown = False
        self.task: asyncio.Task[None] | None = None
        self.accepting = True
        if selected != "disabled":
            try:
                self.store = CaptureStore(path)
                self.store.recover()
            except (OSError, sqlite3.Error):
                self.completeness_unknown = True
                if selected == "required":
                    raise
                logger.exception("native capture unavailable; replay completeness is unknown")

    def degraded(self, workflow: str, run: str) -> None:
        # Bound volatile health too; unrecordable failures leave a missing seal.
        if len(self.failed) < 128:
            self.failed.add((workflow, run))
        elif (workflow, run) not in self.failed:
            self.completeness_unknown = True
        if self.store:
            try:
                self.store.finish(workflow, run, False)
            except (OSError, sqlite3.Error):
                logger.exception("could not persist native capture gap")

    async def capture(self, record: NativeRecord) -> None:
        """Apply the selected acknowledgement policy without optional remote waits."""
        if self.policy == "disabled":
            return
        try:
            if not self.accepting or self.store is None:
                raise OSError("native capture intake unavailable")
            if self.policy == "best-effort":
                # Check serialization before retaining a potentially huge object.
                if len(json.dumps(asdict(record), ensure_ascii=False).encode()) > RECORD_BYTES:
                    raise ValueError("native capture record exceeds byte limit")
                self.queue.put_nowait(record)
            else:
                cursor = self.store.append(record, mirror="pending" if self.policy == "required" else "disabled")
                if self.policy == "required":
                    await self.publish(record)
                    self.store.mirrored(record.workflow_id, record.run_id, cursor, "accepted")
        except Exception:
            self.degraded(record.workflow_id, record.run_id)
            if self.policy == "required":
                raise
            logger.exception("optional native capture failed; stock handling continues")

    async def finish(self, workflow: str, run: str, complete: bool) -> None:
        """Drain best-effort intake before committing a terminal checkpoint."""
        if self.policy == "disabled":
            return
        try:
            if self.policy == "best-effort":
                await asyncio.wait_for(self.queue.join(), timeout=1)
            if self.store is None:
                raise OSError("native capture storage unavailable")
            self.store.finish(workflow, run,
                              complete and not self.completeness_unknown and (workflow, run) not in self.failed)
        except Exception:
            self.degraded(workflow, run)
            if self.policy == "required":
                raise

    async def publish(self, record: NativeRecord) -> None:
        """Mirror only explicitly required observation; optional policies never Signal."""
        if self.policy != "required":
            return
        if self.client is None:
            raise OSError("native mirror publisher is unavailable")
        handle = self.client.get_workflow_handle(record.workflow_id, run_id=record.run_id)
        async with asyncio.timeout(2):
            if (await handle.describe()).status != WorkflowExecutionStatus.RUNNING:
                raise ValueError("native mirror run is closed")
            # Explicit flush needs no background flusher or exit-time network I/O.
            stream = WorkflowStreamClient(handle, client=self.client,
                                          max_retry_duration=timedelta(seconds=1))
            stream.topic(NATIVE_TOPIC, type=NativeRecord).publish(record)
            await stream.flush()

    async def run(self) -> None:
        """Drain best-effort capture or retry explicitly required mirror records."""
        backoff = 0.1
        retry_key = None
        retry_since = time.monotonic()
        while True:
            try:
                while not self.queue.empty():
                    record = self.queue.get_nowait()
                    try:
                        if self.store:
                            self.store.append(record, mirror="disabled")
                    except Exception:
                        self.degraded(record.workflow_id, record.run_id)
                        logger.exception("best-effort native capture failed")
                    finally:
                        self.queue.task_done()
                store = self.store
                row = store.pending() if store and self.policy == "required" else None
                if row and store is not None:
                    workflow, run, cursor, payload = row
                    if retry_key != (workflow, run, cursor):
                        retry_key, retry_since = (workflow, run, cursor), time.monotonic()
                    try:
                        await self.publish(NativeRecord(**json.loads(payload)))
                        store.mirrored(workflow, run, cursor, "accepted")
                        backoff, retry_since = 0.1, time.monotonic()
                        continue
                    except ValueError:
                        store.mirrored(workflow, run, cursor, "undeliverable")
                        continue
                    except Exception:
                        # Retain pending durable records through transient outages.
                        # A cycle pauses at sixty seconds, then retries independently.
                        if time.monotonic() - retry_since >= 60:
                            await asyncio.sleep(5)
                            retry_since = time.monotonic()
                        logger.warning("native live mirror unavailable; committed replay retained")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 5)
            except (OSError, sqlite3.Error):
                logger.exception("native publisher storage unavailable")
                await asyncio.sleep(1)
            except Exception:
                logger.exception("native publisher failed; committed replay retained, retrying")
                if self.policy == "required":
                    raise
                await asyncio.sleep(1)

    def start(self, client: Client) -> None:
        """Start only the best-effort drain or explicitly required mirror retry."""
        self.client = client
        if self.policy in ("best-effort", "required"):
            self.task = asyncio.create_task(self.run(), name="native-capture-publisher")

    async def close(self) -> None:
        """Stop intake, drain within three seconds and cancel/join the publisher."""
        self.accepting = False
        if self.task:
            try:
                await asyncio.wait_for(self.queue.join(), timeout=3)
            except TimeoutError:
                while not self.queue.empty():
                    record = self.queue.get_nowait()
                    self.degraded(record.workflow_id, record.run_id)
                    self.queue.task_done()
            finally:
                self.task.cancel()
                await asyncio.gather(self.task, return_exceptions=True)
