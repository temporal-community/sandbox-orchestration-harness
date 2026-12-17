"""Challenge the scripted model's actual instruction and result dependencies."""

import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location("scripted_model", Path(__file__).resolve().parents[1] / "model.py")
model = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(model)


class ModelTests(unittest.TestCase):
    """Keep capability selection distinct from producing a computed report."""

    def test_skill_instructions_and_observed_helper_output(self) -> None:
        """Require real skill instructions, then return only supplied tool output."""
        messages = [{"role": "user", "content": "RUN_ORDER_SUMMARY"}]
        skill = model.answer({"messages": messages})
        self.assertEqual(skill["name"], "Skill")
        result = {"type": "tool_result", "tool_use_id": skill["id"], "content": "Launching skill"}
        messages.append({"role": "user", "content": [result]})
        with self.assertRaisesRegex(ValueError, "actual skill instructions"):
            model.answer({"messages": messages})
        messages[-1]["content"].append({"type": "text", "text": model.HELPER})
        helper = model.answer({"messages": messages})
        self.assertEqual(helper["input"]["command"], model.HELPER)
        report = {"job_id": "synthetic", "input_sha256": "fixture", "total": 37}
        messages.append({"role": "user", "content": [{"type": "tool_result", "tool_use_id": helper["id"], "content": json.dumps(report)}]})
        self.assertEqual(json.loads(model.answer({"messages": messages})), report)

    def test_reconnect_uses_a_distinct_tool_and_its_own_result(self) -> None:
        """An earlier turn's report cannot complete the harmless read turn."""
        old = {"type": "tool_result", "tool_use_id": "toolu_helper", "content": '{"job_id":"old","input_sha256":"old"}'}
        messages = [{"role": "user", "content": [old]}, {"role": "user", "content": "READ_EXISTING_REPORT"}]
        helper = model.answer({"messages": messages})
        self.assertEqual(helper["id"], "toolu_existing")
        self.assertTrue(helper["input"]["command"].endswith(" --show"))
        messages.append({"role": "user", "content": [{**old, "tool_use_id": "toolu_existing", "content": '{"job_id":"current","input_sha256":"current"}'}]})
        self.assertEqual(json.loads(model.answer({"messages": messages}))["job_id"], "current")

    def test_failed_or_missing_helper_output_refuses(self) -> None:
        """A tool error or absent report cannot become successful model text."""
        for block, reason in (({"is_error": True, "content": "failure"}, "native tool failed"), ({"content": "no report"}, "no actual report")):
            messages = [{"role": "user", "content": "READ_EXISTING_REPORT"}, {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_existing", **block}]}]
            with self.assertRaisesRegex(ValueError, reason):
                model.answer({"messages": messages})
