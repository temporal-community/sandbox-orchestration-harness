"""Verify optional capture isolation and explicit mandatory acknowledgement."""

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from native_capture import CaptureService
from native_observer import observer_hooks


class NativeObserverTests(unittest.IsolatedAsyncioTestCase):
    async def test_original_records_and_identity_survive_capture(self):
        with tempfile.TemporaryDirectory() as raw:
            service = CaptureService(Path(raw) / "capture.db", "durable")
            hook = observer_hooks(service)()
            messages = [{"type": "future", "nested": [None, "原文\n"]}] * 2
            with patch("native_observer.activity.info", return_value=SimpleNamespace(workflow_id="w", workflow_run_id="r")), patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
                for message in messages:
                    await hook.on_message(message, None)
            rows = service.store.rows("w", "r", 0)
            self.assertEqual([r["record"]["sequence"] for r in rows], [1, 2])
            self.assertEqual([json.loads(r["record"]["message_json"]) for r in rows], messages)
            self.assertEqual(stock.await_count, 2)
            self.assertIs(stock.await_args.args[0], messages[-1])

    async def test_storage_and_format_failures_preserve_stock(self):
        for malformed in (False, True):
            with tempfile.TemporaryDirectory() as raw:
                service = CaptureService(Path(raw) / "c", "durable")
                message = {"type": "future", "value": object() if malformed else "value"}
                with patch.object(service.store, "append", side_effect=OSError("disk down")), patch("native_observer.activity.info", return_value=SimpleNamespace(workflow_id="w", workflow_run_id="r")), patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
                    await observer_hooks(service)().on_message(message, None)
                stock.assert_awaited_once_with(message, None)
                self.assertTrue(service.store.status("w", "r")["gap"])

    async def test_required_failure_stops_stock(self):
        with tempfile.TemporaryDirectory() as raw:
            service = CaptureService(Path(raw) / "c", "required")
            with patch("native_observer.activity.info", return_value=SimpleNamespace(workflow_id="w", workflow_run_id="r")), patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
                with self.assertRaisesRegex(OSError, "publisher is unavailable"):
                    await observer_hooks(service)().on_message({"type": "future"}, None)
            stock.assert_not_awaited()

    async def test_disabled_performs_only_stock(self):
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "missing" / "c"
            service = CaptureService(path, "disabled")
            with patch("native_observer.activity.info", side_effect=AssertionError("not needed")), patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
                await observer_hooks(service)().on_message({"type": "future"}, None)
            stock.assert_awaited_once()
            self.assertFalse(path.exists())
