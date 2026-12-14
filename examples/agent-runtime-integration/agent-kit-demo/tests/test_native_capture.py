"""Check capture persistence, resource bounds, interruption and mirror failure."""

import asyncio
from dataclasses import replace
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from temporalio.client import WorkflowExecutionStatus
from temporalio.converter import DataConverter
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from native_capture import CaptureService, CaptureStore
from native_observer import NativeRecord


def record(sequence=1):
    return NativeRecord("output", "w", "r", "connection", sequence, "null", '{"type":"future"}')


class CaptureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / "c"

    async def asyncTearDown(self):
        self.directory.cleanup()

    async def test_restart_cursor_dedup_conflict_and_exact_run(self):
        store = CaptureStore(self.path)
        self.assertEqual(store.append(record()), 0)
        self.assertEqual(store.append(record()), 0)
        self.assertEqual(store.append(record(2)), 1)
        with self.assertRaisesRegex(ValueError, "conflicting native observation identity"):
            store.append(replace(record(), message_json="{}"))
        self.assertEqual(store.rows("w", "other", 0), [])
        recovered = CaptureService(self.path, "durable")
        self.assertEqual([r["offset"] for r in recovered.store.rows("w", "r", 1)], [1])
        self.assertEqual(recovered.store.status("w", "r")["capture_state"], "incomplete")

    async def test_seal_distinct_from_mirror_and_gap_sticky(self):
        service = CaptureService(self.path, "durable")
        await service.capture(record())
        await service.finish("w", "r", True)
        status = service.store.status("w", "r")
        self.assertEqual((status["capture_state"], status["mirror_state"]), ("sealed", "disabled"))
        service.degraded("w", "r")
        await service.finish("w", "r", True)
        self.assertEqual(service.store.status("w", "r")["capture_state"], "incomplete")

    async def test_record_run_store_limits_are_optional_and_visible(self):
        for limit in ("RECORD_BYTES", "RUN_BYTES", "STORE_BYTES"):
            with self.subTest(limit=limit):
                service = CaptureService(self.path.with_name(limit), "durable")
                with patch("native_capture." + limit, 1):
                    await service.capture(record())
                self.assertTrue(service.store.status("w", "r")["gap"])
                self.assertEqual(service.store.rows("w", "r", 0), [])

    async def test_best_effort_capacity_lost_tail_is_explicit(self):
        service = CaptureService(self.path, "best-effort")
        service.queue = asyncio.Queue(maxsize=1)
        await service.capture(record())
        await service.capture(record(2))
        self.assertEqual(service.queue.qsize(), 1)
        self.assertTrue(service.store.status("w", "r")["gap"])
        service.publish = AsyncMock(side_effect=OSError("offline"))
        service.start(object())
        await asyncio.wait_for(service.queue.join(), 1)
        await service.close()
        self.assertTrue(service.task.done())
        self.assertEqual(len(CaptureStore(self.path).rows("w", "r", 0)), 1)
        service.publish.assert_not_awaited()

    async def test_closed_run_stops_mirror_and_preserves_replay(self):
        service = CaptureService(self.path, "required")
        service.publish = AsyncMock(side_effect=ValueError("native mirror run is closed"))
        service.store.append(record())
        service.start(object())
        await asyncio.sleep(0.05)
        self.assertEqual(service.store.status("w", "r")["mirror_state"], "undeliverable")
        await service.close()
        self.assertEqual(len(service.store.rows("w", "r", 0)), 1)

    async def test_required_ack_and_unavailable_store(self):
        service = CaptureService(self.path, "required")
        service.publish = AsyncMock()
        await service.capture(record())
        service.publish.assert_awaited_once()
        self.assertEqual(service.store.status("w", "r")["mirror_state"], "caught-up")
        self.path.with_name("block").write_text("file")
        optional = CaptureService(self.path.with_name("block") / "c", "durable")
        await optional.capture(record())
        self.assertIsNone(optional.store)
        with self.assertRaises(OSError):
            CaptureService(self.path.with_name("block") / "c", "required")

    async def test_unpersisted_gap_after_health_capacity_prevents_later_seal(self):
        service = CaptureService(self.path, "durable")
        service.failed = {("w", str(index)) for index in range(128)}
        with patch.object(service.store, "finish", side_effect=OSError("disk unavailable")), self.assertLogs("native_capture", level="ERROR"):
            service.degraded("w", "untracked-run")
        self.assertEqual(len(service.failed), 128)
        self.assertTrue(service.completeness_unknown)
        await service.finish("w", "untracked-run", True)
        self.assertEqual(service.store.status("w", "untracked-run")["capture_state"], "incomplete")
        await service.finish("w", "other-later-run", True)
        self.assertEqual(service.store.status("w", "other-later-run")["capture_state"], "incomplete")

    async def test_actual_public_flush_times_out_without_flusher_or_exit_reflush(self):
        service = CaptureService(self.path, "required")
        handle = Mock()
        handle.describe = AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.RUNNING))
        canceled = asyncio.Event()
        async def hanging_signal(*args, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                canceled.set()
        handle.signal = AsyncMock(side_effect=hanging_signal)
        client = Mock()
        client.get_workflow_handle.return_value = handle
        client.data_converter = DataConverter.default
        service.client = client
        before = asyncio.all_tasks()
        started = asyncio.get_running_loop().time()
        with patch.object(WorkflowStreamClient, "__aenter__", side_effect=AssertionError("background lifetime forbidden")), patch.object(WorkflowStreamClient, "__aexit__", side_effect=AssertionError("exit reflush forbidden")):
            with self.assertRaises(TimeoutError):
                await service.publish(record())
        self.assertLess(asyncio.get_running_loop().time() - started, 3)
        self.assertTrue(canceled.is_set())
        handle.signal.assert_awaited_once()
        client.get_workflow_handle.assert_called_once_with("w", run_id="r")
        self.assertEqual(asyncio.all_tasks(), before)

    async def test_optional_policies_leave_last_signal_capacity_for_stock_delivery(self):
        for selected in ("disabled", "best-effort", "durable"):
            with self.subTest(policy=selected):
                service = CaptureService(self.path.with_name(selected), selected)
                client = Mock()
                handle = Mock()
                handle.id = "w"
                handle.describe = AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.RUNNING))
                accepted = 9999
                async def signal(*args, **kwargs):
                    nonlocal accepted
                    if accepted >= 10000:
                        raise RuntimeError("maximumSignalsPerExecution")
                    accepted += 1
                handle.signal = AsyncMock(side_effect=signal)
                client.get_workflow_handle.return_value = handle
                client.data_converter = DataConverter.default
                service.start(client)
                await service.capture(record())
                if selected == "best-effort":
                    await asyncio.wait_for(service.queue.join(), 1)
                await service.publish(record())
                await handle.signal("stock-native-output", [{}])
                client.get_workflow_handle.assert_not_called()
                self.assertEqual(accepted, 10000)
                if selected != "disabled":
                    self.assertEqual(service.store.status("w", "r")["mirror_state"], "disabled")
                await service.close()

    async def test_optional_restart_does_not_publish_historical_pending_records(self):
        for selected in ("best-effort", "durable"):
            with self.subTest(policy=selected):
                path = self.path.with_name(selected)
                CaptureStore(path).append(record())
                service = CaptureService(path, selected)
                service.publish = AsyncMock(side_effect=AssertionError("optional mirror forbidden"))
                service.start(Mock())
                await asyncio.sleep(.02)
                await service.close()
                service.publish.assert_not_awaited()
                self.assertEqual(service.store.status("w", "r")["mirror_state"], "pending")

    async def test_required_policy_retains_actual_public_workflow_signal(self):
        service = CaptureService(self.path, "required")
        handle = Mock()
        handle.describe = AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.RUNNING))
        handle.signal = AsyncMock()
        client = Mock()
        client.get_workflow_handle.return_value = handle
        client.data_converter = DataConverter.default
        service.client = client
        await service.capture(record())
        handle.signal.assert_awaited_once()
        client.get_workflow_handle.assert_called_once_with("w", run_id="r")
        self.assertEqual(service.store.status("w", "r")["mirror_state"], "caught-up")
