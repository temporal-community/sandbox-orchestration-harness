"""Check optional terminal identities, replay completeness and content visibility."""

import io
import json
from contextlib import ExitStack
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from claude_terminal.__main__ import main, read_lines
from claude_terminal.display import lines, wrap_rows
from claude_terminal.transcript import Transcript


def envelope(offset, message, *, session="native", connection="connection", kind="output", sequence=None):
    """Build a complete delivery observation without assigning content identity."""
    return {"offset": offset, "record": {
        "workflow_id": "admitted", "run_id": "run", "connection_id": connection,
        "sequence": offset + 1 if sequence is None else sequence, "kind": kind,
        "query_context_json": "null", "message_json": json.dumps({"session_id": session, **message}),
    }}


class ClaudeTerminalTests(unittest.TestCase):
    """Exercise counterexamples that text-based or unscoped mapping loses."""

    def test_partial_and_final_share_native_block_but_identical_messages_do_not(self):
        transcript = Transcript()
        messages = [
            {"type": "stream_event", "event": {"type": "message_start", "message": {"id": "one"}}},
            {"type": "stream_event", "event": {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}},
            {"type": "stream_event", "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "same"}}},
            {"type": "assistant", "uuid": "first", "message": {"id": "one", "content": [{"type": "text", "text": "same"}]}},
            {"type": "assistant", "uuid": "second", "message": {"id": "two", "content": [{"type": "text", "text": "same"}]}},
        ]
        for offset, message in enumerate(messages):
            transcript.accept(envelope(offset, message))
        self.assertEqual([block.value["text"] for block in transcript.blocks.values()], ["same", "same"])
        self.assertEqual(len(transcript.records), 5)
        transcript.accept(envelope(4, messages[4]))
        self.assertEqual(len(transcript.blocks), 2)

    def test_tool_ids_are_scoped_by_session_and_native_parent(self):
        transcript = Transcript()
        offset = 0
        for session, parent in (("a", ""), ("a", "nested"), ("b", "")):
            for message in (
                {"type": "assistant", "parent_tool_use_id": parent, "message": {"id": "m", "content": [{"type": "tool_use", "id": "repeated", "name": "Bash", "input": {"command": "pwd"}}]}},
                {"type": "user", "parent_tool_use_id": parent, "message": {"content": [{"type": "tool_result", "tool_use_id": "repeated", "content": session + parent}]}},
            ):
                transcript.accept(envelope(offset, message, session=session))
                offset += 1
        values = []
        for block in transcript.blocks.values():
            assert block.result is not None
            values.append(block.result["content"]["content"])
        self.assertEqual(values, ["a", "anested", "b"])

    def test_protocol_retains_unknown_thinking_and_original_json_when_folded(self):
        transcript = Transcript()
        transcript.accept(envelope(0, {"type": "future", "original": ["untranslated", 1]}))
        transcript.accept(envelope(1, {"type": "assistant", "message": {"id": "m", "content": [
            {"type": "thinking", "thinking": "supplied thinking"},
            {"type": "text", "text": '{"original":  1}'},
            {"type": "future_block", "opaque": [1, 2]},
        ]}}))
        self.assertIn("supplied thinking", "\n".join(text for text, _ in lines(transcript, expanded=True)))
        self.assertIn(('● {"original":  1}', "dim"), lines(transcript))
        protocol = json.loads(transcript.protocol_json())
        self.assertEqual(json.loads(protocol[0]["record"]["message_json"])["original"], ["untranslated", 1])
        self.assertEqual(len(transcript.records), 2)

    def test_replay_conflicts_gaps_and_run_changes_are_explicit(self):
        for mutation, diagnostic in (("sequence", "sequence is incomplete"), ("run_id", "Workflow run changed")):
            with self.subTest(mutation=mutation):
                transcript = Transcript()
                transcript.accept(envelope(0, {"type": "future"}))
                row = envelope(2, {"type": "future"}, sequence=2)
                row["record"][mutation] = 4 if mutation == "sequence" else "another"
                with self.assertRaisesRegex(ValueError, diagnostic):
                    transcript.accept(row)
        transcript = Transcript()
        transcript.accept(envelope(0, {"type": "future"}))
        with self.assertRaisesRegex(ValueError, "conflicting source replay"):
            transcript.accept(envelope(0, {"type": "different"}))

    def test_receiver_truncated_tail_and_unknown_completion_are_not_clean_eof(self):
        with self.assertRaisesRegex(ValueError, "incomplete native delivery tail"):
            read_lines(io.BytesIO(b'{"state":"source-ended"}'), lambda row: None)
        transcript = Transcript()
        transcript.accept({"state": "incomplete", "error": "reader failed"})
        self.assertFalse(transcript.source_ended)
        self.assertEqual(transcript.errors, ["reader failed"])
        with self.assertRaisesRegex(ValueError, "unknown delivery state"):
            transcript.accept({"state": "success"})

    def test_saved_replay_completion_is_distinct_from_live_reconnect(self):
        record = envelope(0, {"type": "assistant", "message": {"id": "complete",
            "content": [{"type": "text", "text": "original complete text"}]}})
        end = {"state": "source-ended", "workflow_id": "admitted", "run_id": "run"}
        cases = [
            ("complete-record truncation", [record], False, "incomplete saved capture"),
            ("empty replay", [], False, "incomplete saved capture"),
            ("completed replay", [record, end], False, "source ended"),
            ("explicit reader failure", [record, {"state": "incomplete", "error": "original reader error"}], False, "original reader error"),
            ("live reconnect", [record], True, "source following"),
        ]
        partial = [
            envelope(0, {"type": "stream_event", "event": {"type": "message_start", "message": {"id": "partial"}}}),
            envelope(1, {"type": "stream_event", "event": {"type": "content_block_start", "index": 0,
                "content_block": {"type": "text", "text": "original fragment"}}}),
        ]
        cases.extend([
            ("empty timeout detail", [record, {"state": "incomplete", "error": ""}], False, "incomplete native delivery"),
            ("whitespace timeout detail", [record, {"state": "incomplete", "error": " \t "}], False, "incomplete native delivery"),
            ("partial reply", [*partial, end], False, "incomplete native reply"),
        ])
        for (name, records, live, expected), columns in (
            (case, columns) for case in cases for columns in (20, 40, 100)
        ):
            with self.subTest(name=name, columns=columns), TemporaryDirectory() as directory, ExitStack() as stack:
                capture = Path(directory) / "observation.jsonl"
                original = "".join(json.dumps(row) + "\n" for row in records).encode()
                capture.write_bytes(original)
                arguments = ["observer", "--session", "admitted", "--capture", str(capture)] if live else ["observer", "--replay", str(capture)]
                window = Mock()
                window.getmaxyx.return_value = (20, columns)
                window.getch.return_value = ord("q")
                stack.enter_context(patch.object(sys, "argv", arguments))
                stack.enter_context(patch("claude_terminal.__main__.curses.wrapper", side_effect=lambda render: render(window)))
                receiver = stack.enter_context(patch("claude_terminal.__main__.threading.Thread"))
                for function in ("start_color", "use_default_colors", "init_pair", "color_pair"):
                    stack.enter_context(patch("claude_terminal.__main__.curses." + function, return_value=0))
                main()
                footer = window.addnstr.call_args.args[2]
                self.assertIn(expected, footer)
                visible = footer[:window.addnstr.call_args.args[3]]
                state = "source following" if live else "source ended" if name == "completed replay" else "incomplete" if name == "partial reply" else "error:"
                self.assertTrue(visible.startswith(state), visible)
                self.assertEqual(window.addnstr.call_args.args[3], columns - 1)
                self.assertEqual(capture.read_bytes(), original)
                if live:
                    receiver.return_value.start.assert_called_once_with()
                    self.assertNotIn("incomplete saved capture", footer)
                else:
                    receiver.assert_not_called()

    def test_agent_caption_parent_indent_and_failed_tool_content_are_preserved(self):
        transcript = Transcript()
        messages = [
            {"type": "assistant", "message": {"id": "parent", "content": [{"type": "tool_use", "id": "agent", "name": "Agent", "input": {"description": "Inspect original files", "prompt": "unabridged native prompt"}}]}},
            {"type": "assistant", "parent_tool_use_id": "agent", "message": {"id": "child", "content": [{"type": "text", "text": "Original child explanation"}, {"type": "tool_use", "id": "bad", "name": "Bash", "input": {"command": "exit 7"}}]}},
            {"type": "user", "parent_tool_use_id": "agent", "message": {"content": [{"type": "tool_result", "tool_use_id": "bad", "content": "Exit code 7\noriginal error text", "is_error": True}]}},
        ]
        for offset, message in enumerate(messages):
            transcript.accept(envelope(offset, message))
        collapsed = lines(transcript)
        self.assertIn(("● Agent(Inspect original files)", "pending"), collapsed)
        self.assertIn(("  ● Original child explanation", "text"), collapsed)
        self.assertIn(("  ● Bash(exit 7)", "error"), collapsed)
        self.assertIn(("  original error text", "error"), collapsed)
        self.assertFalse(any("Ran " in text for text, _ in collapsed))
        self.assertIn("unabridged native prompt", "\n".join(text for text, _ in lines(transcript, expanded=True)))

    def test_conflicting_native_uuid_is_not_silently_deduplicated(self):
        transcript = Transcript()
        transcript.accept(envelope(0, {"type": "future", "uuid": "identity", "value": "first"}))
        with self.assertRaisesRegex(ValueError, "conflicting native UUID replay"):
            transcript.accept(envelope(1, {"type": "future", "uuid": "identity", "value": "changed"}))

    def test_wrap_uses_terminal_cell_width_and_keeps_unicode_content(self):
        from rich.cells import cell_len
        original = "original 中文 explanation with e\u0301 and a_long_unbroken_value"
        wrapped = wrap_rows([(original, "text")], 20)
        self.assertTrue(all(cell_len(text) <= 20 for text, _ in wrapped))
        self.assertEqual("".join(text for text, _ in wrapped).replace(" ", ""), original.replace(" ", ""))

    def test_a_replaced_partial_message_remains_present_and_marked_interrupted(self):
        transcript = Transcript()
        for offset, event in enumerate([
            {"type": "message_start", "message": {"id": "old"}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "original interrupted fragment"}},
            {"type": "message_start", "message": {"id": "new"}},
        ]):
            transcript.accept(envelope(offset, {"type": "stream_event", "event": event}))
        block = next(iter(transcript.blocks.values()))
        self.assertTrue(block.interrupted)
        self.assertEqual(block.value["text"], "original interrupted fragment")
        self.assertIn(("● original interrupted fragment", "text"), lines(transcript))


if __name__ == "__main__":
    unittest.main()
