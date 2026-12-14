"""Observe actual SDK writes without synchronous output archive I/O."""

from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from claude_agent_sdk import Transport
from connector import Binding, HarnessTransport
from native_capture import CaptureService


class NativeTranscriptTests(unittest.IsolatedAsyncioTestCase):
    def transport(self, service=None):
        binding = Binding("a" * 64, "00000000-0000-4000-8000-000000000001", "queue", "b" * 64,
                          "sha256:" + "c" * 64, "d" * 64, "e" * 64, "f" * 64)
        delegate = Mock(spec=Transport)
        delegate.write = AsyncMock()
        return HarnessTransport(delegate, binding, "launch-1", service)

    async def test_actual_user_wire_preserved_control_not_rendered(self):
        with tempfile.TemporaryDirectory() as raw:
            service = CaptureService(Path(raw) / "c", "durable")
            transport = self.transport(service)
            wire = '{"type":"user","message":{"role":"user","content":[{"type":"text","text":"原文"}]},"session_id":"native","uuid":"exact"}\n'
            with patch("connector.activity.info", return_value=SimpleNamespace(workflow_id="w", workflow_run_id="r")):
                await transport.write(wire)
                await transport.write('{"type":"control_request","request_id":"id"}\n')
            rows = service.store.rows("w", "r", 0)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["record"]["message_json"], wire.rstrip("\n"))
            self.assertEqual(transport.delegate.write.await_args_list[0].args[0], wire)

    async def test_no_archive_io_and_original_output_identity(self):
        message = {"type": "assistant", "message": {"content": "native text"}}
        async def messages():
            yield message
        transport = self.transport()
        transport.delegate.read_messages.return_value = messages()
        with patch("pathlib.Path.mkdir", side_effect=OSError("storage down")):
            received = [item async for item in transport.read_messages()]
        self.assertIs(received[0], message)
        self.assertTrue(transport.read_ended)

    async def test_only_successful_clean_read_and_matching_input_results_can_seal(self):
        for read_ended, inputs, results, expected in ((False, 1, 1, False), (True, 2, 1, False), (True, 0, 0, False), (True, 2, 2, True)):
            service = Mock()
            service.finish = AsyncMock()
            transport = self.transport(service)
            transport.delegate.close = AsyncMock()
            transport.identity = ("w", "r")
            transport.read_ended, transport.input_sequence, transport.results = read_ended, inputs, results
            with patch("connector.control", new_callable=AsyncMock), patch("connector.runtime.stopped"):
                await transport.close()
            service.finish.assert_awaited_once_with("w", "r", expected)
