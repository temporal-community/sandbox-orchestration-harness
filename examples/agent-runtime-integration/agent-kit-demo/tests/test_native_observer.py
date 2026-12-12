"""Exercise the public hook composition and unmodified native record contract."""

import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from native_observer import NATIVE_TOPIC, NativeObserverHooks, NativeRecord


class NativeObserverTests(unittest.IsolatedAsyncioTestCase):
    """Keep publication identity separate from content and console translation."""

    async def test_original_nested_unknown_and_identical_records_are_not_dropped(self):
        publisher = Mock()
        publisher.flush = AsyncMock()
        hook = NativeObserverHooks()
        messages = [
            {"type": "assistant", "parent_tool_use_id": "parent", "session_id": "native",
             "message": {"id": "m", "content": [{"type": "thinking", "thinking": "supplied only"}]}},
            {"type": "future", "value": {"nested": [1, None, "原文\n"]}},
            {"type": "future", "value": {"nested": [1, None, "原文\n"]}},
        ]
        context = {"turn_id": "turn", "turn_number": 1, "agent_id": "agent", "message_id": "request"}
        with patch("native_observer.activity.info", return_value=SimpleNamespace(workflow_id="agent-job", workflow_run_id="run")), \
             patch("native_observer.WorkflowStreamClient.from_within_activity", return_value=publisher), \
             patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
            for message in messages:
                await hook.on_message(message, context)
        publisher.topic.assert_called_with(NATIVE_TOPIC, type=NativeRecord)
        records = [call.args[0] for call in publisher.topic.return_value.publish.call_args_list]
        self.assertEqual([r.sequence for r in records], [1, 2, 3])
        self.assertEqual([json.loads(r.message_json) for r in records], messages)
        self.assertTrue(all(json.loads(r.query_context_json) == context for r in records))
        self.assertEqual(len({r.connection_id for r in records}), 1)
        self.assertEqual(stock.await_count, 3)
        self.assertIs(stock.await_args_list[0].args[0], messages[0])
        self.assertEqual(publisher.flush.await_count, 3)

    async def test_null_context_is_captured_and_publication_failure_is_not_silent(self):
        publisher = Mock()
        publisher.flush = AsyncMock(side_effect=OSError("publication unavailable"))
        hook = NativeObserverHooks()
        message = {"type": "system", "subtype": "init", "session_id": "native"}
        with patch("native_observer.activity.info", return_value=SimpleNamespace(workflow_id="agent-job", workflow_run_id="run")), \
             patch("native_observer.WorkflowStreamClient.from_within_activity", return_value=publisher), \
             patch("native_observer.AgentKitConnectionHooks.on_message", new_callable=AsyncMock) as stock:
            with self.assertRaisesRegex(OSError, "publication unavailable"):
                await hook.on_message(message, None)
        record = publisher.topic.return_value.publish.call_args.args[0]
        self.assertEqual(record.query_context_json, "null")
        self.assertEqual(json.loads(record.message_json), message)
        stock.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
