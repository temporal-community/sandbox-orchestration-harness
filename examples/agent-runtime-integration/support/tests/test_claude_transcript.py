"""Check native content fidelity and the boundary before Agent Kit mapping."""

import io
import json
from pathlib import Path
import subprocess
import sys
import unittest

from native_runtime_support.claude_transcript import record_message, render_message


class ClaudeTranscriptTests(unittest.TestCase):
    """Exercise native content, unsupported values and standalone execution."""

    def test_text_and_native_tool_content(self):
        text = "Read café.txt\n```python\nprint('exact text')\n```"
        message = {"type": "assistant", "message": {"content": [
            {"type": "text", "text": text},
            {"type": "tool_use", "id": "tool-1", "name": "Bash", "input": {"command": "cat café.txt"}},
        ]}}
        output = render_message(message)
        self.assertIn(text, output)
        self.assertIn("[Tool: Bash (tool-1)]", output)
        self.assertIn("cat café.txt", output)
        result = {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "tool-1", "is_error": True,
             "content": [{"type": "text", "text": "original stderr\n"}]},
        ]}}
        self.assertIn("[Tool result: tool-1, error]\noriginal stderr\n", render_message(result))

    def test_partial_events_do_not_repeat_complete_text(self):
        partial = {"type": "stream_event", "event": {"type": "content_block_delta", "delta": {"text": "hello"}}}
        complete = {"type": "assistant", "message": {"content": [{"type": "text", "text": "hello"}]}}
        self.assertEqual(render_message(partial) + render_message(complete), "\n[Assistant]\nhello\n")

    def test_unknown_blocks_and_records_remain_visible(self):
        record = {"type": "assistant", "message": {"content": [{"type": "image", "source": {"data": "synthetic"}}]}}
        self.assertIn('"data": "synthetic"', render_message(record))
        self.assertIn('"detail": "retained"', render_message({"type": "new_record", "detail": "retained"}))

    def test_result_is_not_an_owner_success_claim(self):
        self.assertIn("[Native result: error]\n", render_message({"type": "result", "is_error": True, "errors": ["native failure"]}))
        self.assertIn("the final text", render_message({"type": "result", "subtype": "success", "result": "the final text"}))

    def test_raw_records_preserve_control_values_and_partial_events(self):
        record = {"type": "control_request", "request_id": "r1", "request": {"subtype": "can_use_tool", "input": {"command": "echo café"}}}
        raw, text = io.StringIO(), io.StringIO()
        record_message(record, raw, text)
        self.assertEqual(json.loads(raw.getvalue()), record)
        self.assertIn("echo café", text.getvalue())
        self.assertEqual(record["request_id"], "r1")

    def test_recording_error_propagates(self):
        raw = io.StringIO()
        raw.close()
        with self.assertRaises(ValueError):
            record_message({"type": "system"}, raw, io.StringIO())

    def test_agent_kit_envelope_is_refused(self):
        with self.assertRaisesRegex(ValueError, "native Claude"):
            render_message({"event": {"event": {"type": "reply_delta", "text": "wrong layer"}}})

    def test_standalone_file_needs_no_sdk_or_installed_package(self):
        adapter = Path(__file__).resolve().parents[1] / "native_runtime_support/claude_transcript.py"
        payload = '{"type":"assistant","message":{"content":[{"type":"text","text":"standalone"}]}}\n'
        result = subprocess.run([sys.executable, "-I", str(adapter)], input=payload, capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout, "\n[Assistant]\nstandalone\n")
        bad = subprocess.run([sys.executable, "-I", str(adapter)], input='{"event":{}}\n', capture_output=True, text=True)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("line 1", bad.stderr)


if __name__ == "__main__":
    unittest.main()
