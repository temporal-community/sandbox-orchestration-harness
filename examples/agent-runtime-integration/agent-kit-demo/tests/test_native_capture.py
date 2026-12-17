"""Exercise bounded replay, pending-only durability and independent mirror policy."""

import asyncio
from dataclasses import asdict, replace
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from temporalio.client import WorkflowExecutionStatus
from temporalio.converter import DataConverter
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from native_archive import CaptureStore
from native_capture import CaptureService, PendingOutbox
from native_records import NativeRecord


def record(sequence=1, **kwargs):
    return replace(NativeRecord("output", "w", "r", "connection", sequence, "null", '{"type":"future"}'), **kwargs)


def client(status=WorkflowExecutionStatus.COMPLETED):
    result = Mock()
    result.get_workflow_handle.return_value.describe = AsyncMock(return_value=SimpleNamespace(status=status))
    return result


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "native.jsonl"

    def test_cursor_lost_ack_dedup_conflict_exact_run_and_restart(self):
        store = CaptureStore(self.path)
        self.assertEqual(store.append(record()), 0)
        size = self.path.stat().st_size
        self.assertEqual(store.append(record()), 0)
        self.assertEqual(self.path.stat().st_size, size)
        self.assertEqual(store.append(record(2)), 1)
        with self.assertRaisesRegex(ValueError, "conflicting native observation identity"):
            store.append(record(message_json="{}"))
        self.assertEqual(store.rows("w", "other", 0), [])
        recovered = CaptureStore(self.path)
        recovered.recover()
        self.assertEqual(recovered.source_id, store.source_id)
        self.assertEqual([r["offset"] for r in recovered.rows("w", "r", 1)], [1])
        self.assertTrue(recovered.status("w", "r")["gap"])
        recovered.finish("w", "r", True, expected_records=2)
        self.assertEqual(recovered.status("w", "r")["capture_state"], "incomplete")

    def test_expected_tail_gap_sequence_and_seal_are_irreversible(self):
        for missing in ("tail", "middle", "explicit"):
            store = CaptureStore(self.path.with_name(missing))
            store.append(record(2 if missing == "middle" else 1), mirror="disabled")
            if missing == "explicit":
                store.finish("w", "r", False)
            store.finish("w", "r", True, expected_records=2 if missing == "tail" else 1)
            self.assertTrue(store.status("w", "r")["gap"])
            self.assertEqual(store.status("w", "r")["capture_state"], "incomplete")
        store = CaptureStore(self.path)
        store.append(record(), mirror="disabled")
        store.finish("w", "r", True, expected_records=1, mirror_state="disabled")
        self.assertEqual(store.status("w", "r")["capture_state"], "sealed")
        self.assertEqual(store.append(record()), 0)
        with self.assertRaisesRegex(ValueError, "sealed"):
            store.append(record(2))
        self.assertEqual(CaptureStore(self.path).status("w", "r")["capture_state"], "sealed")

    def test_partial_corrupt_recovery_never_creates_complete_tail(self):
        for tail in (b'{"type":"record"', b'{}\n'):
            path = self.path.with_name(str(len(tail)))
            store = CaptureStore(path)
            store.append(record())
            with path.open("ab") as stream:
                stream.write(tail)
            recovered = CaptureStore(path)
            recovered.append(record(2))
            recovered.finish("w", "r", True, expected_records=2)
            self.assertTrue(recovered.status("w", "r")["gap"])
            self.assertEqual(len(CaptureStore(path).rows("w", "r")), 2)

    def test_record_run_total_and_run_count_bounds(self):
        for symbol in ("RECORD_BYTES", "RUN_BYTES", "STORE_BYTES"):
            store = CaptureStore(self.path.with_name(symbol))
            with patch("native_archive." + symbol, 1), self.assertRaises((ValueError, OSError)):
                store.append(record())
            self.assertEqual(store.rows("w", "r"), [])
        store = CaptureStore(self.path)
        with patch("native_archive.RUNS", 1):
            store.append(record())
            with self.assertRaisesRegex(ValueError, "run limit"):
                store.append(record(run_id="another"))

    def test_page_limit_mirror_proof_and_expiration_tombstone(self):
        store = CaptureStore(self.path)
        for sequence in range(1, 131):
            store.append(record(sequence))
        self.assertEqual(len(store.rows("w", "r", limit=999)), 128)
        self.assertEqual([row["offset"] for row in store.rows("w", "r", 128)], [128, 129])
        store.finish("w", "r", True, 130, mirror_state="undeliverable")
        self.assertEqual(store.status("w", "r")["mirror_state"], "undeliverable")
        with patch("native_archive.time.time", return_value=store.runs[("w", "r")]["updated"] + 86401):
            store.recover()
        recovered = CaptureStore(self.path)
        status = recovered.status("w", "r")
        self.assertTrue(status["expired"])
        self.assertTrue(status["gap"])
        self.assertEqual(status["next_offset"], 130)
        self.assertEqual(recovered.rows("w", "r"), [])

    def test_fsync_failure_prevents_ack_and_future_false_seal(self):
        store = CaptureStore(self.path)
        with patch("native_archive.os.fsync", side_effect=OSError("disk failed")):
            with self.assertRaises(OSError):
                store.append(record())
        with self.assertRaises(OSError):
            store.finish("w", "r", True)


class CaptureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / "pending.jsonl"

    async def asyncTearDown(self):
        self.directory.cleanup()

    async def test_durable_callback_commits_before_return_and_restart_marks_open_gap(self):
        service = CaptureService(self.path, "durable")
        await service.capture(record())
        persisted = [json.loads(line) for line in self.path.read_bytes().splitlines()]
        self.assertEqual(persisted[1]["record"], asdict(record()))
        self.assertEqual(persisted[0]["runs"][PendingOutbox.key("w", "r")]["count"], 1)
        recovered = CaptureService(self.path, "durable")
        self.assertEqual(recovered.store.entries, service.store.entries)
        self.assertTrue(recovered.store.status("w", "r")["gap"])
        await recovered.finish("w", "r", True)
        self.assertFalse(recovered.store.entries[-1]["complete"])

    async def test_fifo_lost_ack_retry_checkpoint_and_ack_deletion(self):
        service = CaptureService(self.path, "durable")
        archive = CaptureStore(self.path.with_name("archive.jsonl"))
        attempts = []
        posted = asyncio.Event()
        loop = asyncio.get_running_loop()
        lost = True

        def post(body):
            nonlocal lost
            attempts.append((body["type"], body["envelope_id"]))
            if body["type"] == "record":
                offset = archive.append(NativeRecord(**body["record"]), mirror=body["mirror_state"])
                if lost:
                    lost = False
                    raise OSError("ACK lost after receiver fsync")
            else:
                archive.finish(body["workflow_id"], body["run_id"], body["complete"], body["expected_records"])
                loop.call_soon_threadsafe(posted.set)
            return {"source_id": archive.source_id}

        await service.capture(record())
        await service.capture(record(2))
        await service.finish("w", "r", True)
        service._post = post
        service.start(client())
        try:
            await asyncio.wait_for(posted.wait(), 2)
        finally:
            await service.close()
        self.assertEqual(attempts, [("record", 0), ("record", 0), ("record", 1), ("checkpoint", 2)])
        self.assertEqual(service.store.entries, [])
        self.assertEqual(len(self.path.read_bytes().splitlines()), 1)
        self.assertEqual(archive.status("w", "r")["capture_state"], "sealed")
        self.assertEqual([row["offset"] for row in archive.rows("w", "r")], [0, 1])

    async def test_optional_outage_does_not_stop_capture_or_stock_signal(self):
        for selected in ("disabled", "best-effort", "durable"):
            service = CaptureService(self.path.with_name(selected), selected)
            service._post = Mock(side_effect=OSError("receiver down"))
            target = client()
            service.start(target)
            await service.capture(record())
            if selected == "best-effort":
                await asyncio.wait_for(service.queue.join(), 1)
            await service.publish(record())
            target.get_workflow_handle.assert_not_called()
            if service.task:
                await asyncio.sleep(.02)
                self.assertFalse(service.task.done())
                service.task.cancel()
                await asyncio.gather(service.task, return_exceptions=True)
            if selected != "disabled":
                self.assertEqual(len(service.store.entries), 1)
                self.assertEqual(service.store.status("w", "r")["mirror_state"], "disabled")

    async def test_bounds_disk_failure_queue_overflow_and_sticky_gap(self):
        for symbol in ("RECORD_BYTES", "RUN_BYTES", "STORE_BYTES"):
            service = CaptureService(self.path.with_name(symbol), "durable")
            with patch("native_capture." + symbol, 1):
                await service.capture(record())
            self.assertTrue(service.store.status("w", "r")["gap"])
            self.assertEqual(service.store.entries, [])
        service = CaptureService(self.path, "best-effort")
        service.queue = asyncio.Queue(maxsize=1)
        await service.capture(record())
        await service.capture(record(2))
        self.assertEqual(service.queue.qsize(), 1)
        self.assertTrue(service.store.status("w", "r")["gap"])
        service = CaptureService(self.path.with_name("failure"), "durable")
        with patch.object(service.store, "save", side_effect=OSError("disk down")):
            await service.capture(record())
        self.assertIn(("w", "r"), service.failed)
        await service.finish("w", "r", True)
        self.assertFalse(service.store.entries[-1]["complete"])

    async def test_checkpoint_waits_for_run_close_and_later_connection_extends_tail(self):
        service = CaptureService(self.path, "durable")
        target = client(WorkflowExecutionStatus.RUNNING)
        seen = []
        service._post = lambda body: (seen.append(dict(body)) or {"source_id": "archive"})
        await service.capture(record())
        await service.finish("w", "r", True)
        service.start(target)
        try:
            await asyncio.sleep(.05)
            self.assertEqual([row["type"] for row in seen], ["record"])
            await service.capture(record(1, connection_id="another"))
            await service.finish("w", "r", True)
            target.get_workflow_handle.return_value.describe.return_value.status = WorkflowExecutionStatus.COMPLETED
            async with asyncio.timeout(2):
                while service.store.entries:
                    await asyncio.sleep(.01)
        finally:
            await service.close()
        self.assertEqual([row["type"] for row in seen], ["record", "record", "checkpoint"])
        self.assertEqual(seen[-1]["expected_records"], 2)

    async def test_wrong_ack_deployment_archive_and_checkpoint_count_retain_pending(self):
        service = CaptureService(self.path, "durable")
        await service.capture(record())
        body = service.store.entries[0]
        ack = {"accepted": True, "workflow_id": "w", "run_id": "r", "source_id": "archive",
               "offset": 0, "envelope_id": body["envelope_id"], "deployment_id": service.deployment}
        for change in ({"run_id": "wrong"}, {"envelope_id": 44}, {"deployment_id": "wrong"}, {"source_id": ""}, {"offset": True}):
            response = Mock()
            response.__enter__ = Mock(return_value=io.BytesIO(json.dumps({**ack, **change}).encode()))
            response.__exit__ = Mock(return_value=False)
            with patch("native_capture.urlopen", return_value=response), self.assertRaises(ValueError):
                service._post(body)
        self.assertEqual(len(service.store.entries), 1)
        with self.assertRaisesRegex(OSError, "deployment identity"):
            PendingOutbox(self.path, "another-installation")

    async def test_required_signal_ack_is_independent_of_http_receipt(self):
        service = CaptureService(self.path, "required")
        target = client(WorkflowExecutionStatus.RUNNING)
        target.get_workflow_handle.return_value.signal = AsyncMock()
        target.data_converter = DataConverter.default
        service.client = target
        await service.capture(record())
        target.get_workflow_handle.return_value.signal.assert_awaited_once()
        self.assertEqual(service.store.status("w", "r")["mirror_state"], "caught-up")
        self.assertEqual(service.store.entries[0]["mirror_state"], "accepted")
        self.assertEqual(len(service.store.entries), 1)
        self.assertEqual(service.store.entries[0]["record"], asdict(record()))

    async def test_actual_public_required_flush_is_finite_and_has_no_exit_reflush(self):
        service = CaptureService(self.path, "required")
        target = client(WorkflowExecutionStatus.RUNNING)
        canceled = asyncio.Event()

        async def hanging_signal(*args, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                canceled.set()

        target.get_workflow_handle.return_value.signal = AsyncMock(side_effect=hanging_signal)
        target.data_converter = DataConverter.default
        service.client = target
        before = asyncio.all_tasks()
        started = asyncio.get_running_loop().time()
        with patch.object(WorkflowStreamClient, "__aenter__", side_effect=AssertionError("background lifetime forbidden")), patch.object(WorkflowStreamClient, "__aexit__", side_effect=AssertionError("exit reflush forbidden")):
            with self.assertRaises(TimeoutError):
                await service.publish(record())
        self.assertLess(asyncio.get_running_loop().time() - started, 3)
        self.assertTrue(canceled.is_set())
        self.assertEqual(asyncio.all_tasks(), before)

    async def test_partial_outbox_and_failed_ack_replacement_retain_incomplete_truth(self):
        service = CaptureService(self.path, "durable")
        await service.capture(record())
        await service.finish("w", "r", True)
        with self.path.open("ab") as stream:
            stream.write(b'{"type":')
        recovered = PendingOutbox(self.path, service.deployment)
        self.assertTrue(recovered.status("w", "r")["gap"])
        self.assertFalse(recovered.entries[-1]["complete"])
        with patch("native_capture.replace_jsonl", side_effect=OSError("disk down")):
            with self.assertRaises(OSError):
                recovered.ack(0)
        self.assertEqual(recovered.entries[0]["envelope_id"], 0)
        self.assertEqual(PendingOutbox(self.path, service.deployment).entries[0]["envelope_id"], 0)

    async def test_pending_checkpoint_crash_is_incomplete_until_receiver_ack(self):
        service = CaptureService(self.path, "durable")
        await service.capture(record())
        await service.finish("w", "r", True)
        self.assertTrue(service.store.entries[-1]["complete"])
        self.assertFalse(service.store.state("w", "r")["finished"])
        recovered = PendingOutbox(self.path, service.deployment)
        self.assertFalse(recovered.entries[-1]["complete"])
        self.assertTrue(recovered.status("w", "r")["gap"])

        path = self.path.with_name("acknowledged.jsonl")
        clean = CaptureService(path, "durable")
        await clean.capture(record())
        await clean.finish("w", "r", True)
        clean.store.ack(0)
        clean.store.ack(1)
        acknowledged = PendingOutbox(path, clean.deployment)
        self.assertEqual(acknowledged.entries, [])
        self.assertEqual(acknowledged.status("w", "r")["capture_state"], "sealed")
        self.assertFalse(acknowledged.status("w", "r")["gap"])
