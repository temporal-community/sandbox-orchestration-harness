"""Check that native capture observes, rather than replaces, transport output."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from claude_agent_sdk import Transport

from connector import Binding, HarnessTransport


class NativeTranscriptTests(unittest.IsolatedAsyncioTestCase):
    """Check capture at the existing worker-side transport boundary."""

    async def test_records_are_yielded_unchanged_and_captured_privately(self):
        message = {"type": "assistant", "message": {"content": [{"type": "text", "text": "actual native text\n"}]}}

        async def messages():
            yield message

        delegate = Mock(spec=Transport)
        delegate.read_messages.return_value = messages()
        binding = Binding("a" * 64, "00000000-0000-4000-8000-000000000001", "queue", "b" * 64,
                          "sha256:" + "c" * 64, "d" * 64, "e" * 64, "f" * 64)
        with tempfile.TemporaryDirectory() as raw, patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}):
            transport = HarnessTransport(delegate, binding, "launch-1")
            received = [item async for item in transport.read_messages()]
            self.assertIs(received[0], message)
            directory = Path(raw) / "jobs" / binding.job_id / "native"
            self.assertEqual(json.loads((directory / "launch-1.jsonl").read_text()), message)
            self.assertIn("actual native text\n", (directory / "launch-1.txt").read_text())
            for name in ("launch-1.jsonl", "launch-1.txt"):
                self.assertEqual((directory / name).stat().st_mode & 0o777, 0o600)

    async def test_capture_failure_prevents_silent_delivery(self):
        async def messages():
            yield {"type": "assistant", "message": {"content": "native text"}}

        delegate = Mock(spec=Transport)
        delegate.read_messages.return_value = messages()
        binding = Binding("a" * 64, "00000000-0000-4000-8000-000000000001", "queue", "b" * 64,
                          "sha256:" + "c" * 64, "d" * 64, "e" * 64, "f" * 64)
        with tempfile.TemporaryDirectory() as raw, patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}):
            (Path(raw) / "jobs").write_text("not a directory")
            with self.assertRaises(OSError):
                [item async for item in HarnessTransport(delegate, binding, "launch-1").read_messages()]


if __name__ == "__main__":
    unittest.main()
