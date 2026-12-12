"""Check scripted tool selection without replacing actual native tool execution."""

import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location("terminal_fixture_model", Path(__file__).with_name("model.py"))
assert SPEC is not None and SPEC.loader is not None
MODEL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODEL)


class TerminalModelTests(unittest.TestCase):
    """Keep root and nested fixture routing distinct, including Skill instructions."""

    def test_root_does_not_become_child_when_skill_mentions_nested_prompt(self):
        messages = [{"role": "user", "content": "COMPLEX_TERMINAL"},
                    {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_skill", "content": "loaded"}]},
                    {"role": "user", "content": "Use NESTED_TERMINAL_PROBE in the child"}]
        tools = MODEL.answer({"messages": messages})
        self.assertEqual([tool["name"] for tool in tools], ["Bash", "Bash"])
        messages.append({"role": "user", "content": [{"type": "tool_result", "tool_use_id": name, "content": "actual"} for name in ("toolu_artifact", "toolu_parallel")]})
        foreground = MODEL.answer({"messages": messages})
        self.assertEqual([tool["name"] for tool in foreground], ["Agent"])
        self.assertIs(foreground[0]["input"]["run_in_background"], False)
        nested = MODEL.answer({"messages": [{"role": "user", "content": "NESTED_TERMINAL_PROBE"}]})
        self.assertEqual([tool["id"] for tool in nested], ["toolu_long", "toolu_failure"])

    def test_parallel_tool_blocks_use_distinct_native_stream_indices(self):
        tools = MODEL.complex_answer([{"role": "user", "content": "NESTED_TERMINAL_PROBE"}], True)
        raw = MODEL.stream(tools, "claude-sonnet-4-6")
        events = [json.loads(line[6:]) for line in raw.decode().splitlines() if line.startswith("data: ")]
        starts = [event for event in events if event["type"] == "content_block_start"]
        self.assertEqual([event["index"] for event in starts], [0, 1, 2])
        self.assertEqual([event["content_block"].get("id") for event in starts], [None, "toolu_long", "toolu_failure"])


if __name__ == "__main__":
    unittest.main()
