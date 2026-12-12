"""Exercise the showcase's actual stdio service, report checks and scripted selections."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from support import prepared

ROOT = Path(__file__).parent / "fixtures/showcase"


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MODEL = load("showcase_model", Path(__file__).with_name("model.py"))
REPORT = load("showcase_report", ROOT / "plugin/scripts/report.py")


class ShowcaseTests(unittest.TestCase):
    def test_package_admits_and_report_detects_changed_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            job = prepared(Path(temporary), "showcase")
            workspace = Path(job["job_root"]) / "workspace/project"
            with self.assertRaisesRegex(ValueError, "corrected"):
                REPORT.build(workspace)
            plan = workspace / "plan.json"
            plan.write_text(plan.read_text().replace('"bolt"', '"BOLT"'))
            report = REPORT.build(workspace)
            self.assertEqual(report["total_cents"], 16200)
            self.assertEqual(report["quantities"], {"BOLT": 24, "PANEL": 3, "CABLE": 8})
            helper = ROOT.resolve() / "plugin/scripts/report.py"
            subprocess.run([sys.executable, str(helper)], cwd=workspace, check=True, capture_output=True)
            subprocess.run([sys.executable, str(helper), "--verify"], cwd=workspace, check=True, capture_output=True)
            original = report["input_sha256"]
            inventory = workspace / "inventory.csv"
            inventory.write_text(inventory.read_text().replace("BOLT,24", "BOLT,25"))
            self.assertNotEqual(REPORT.build(workspace)["input_sha256"], original)
            self.assertEqual(REPORT.build(workspace)["total_cents"], 16325)
            invalid = subprocess.run([sys.executable, str(helper), "--verify"], cwd=workspace, capture_output=True, text=True)
            self.assertNotEqual(invalid.returncode, 0)
            self.assertIn("report differs from recomputed", invalid.stderr)

    def test_script_requires_actual_error_and_exposed_mcp_tools(self):
        messages = [{"role": "user", "content": "SHOWCASE_RECONCILE"}]
        results = []
        for identity in ("showcase_skill", "showcase_discover", "showcase_input"):
            results.append({"type": "tool_result", "tool_use_id": identity, "content": "observed"})
        messages.append({"role": "user", "content": results})
        messages.append({"role": "user", "content": "Skill instructions mention SHOWCASE_READ_REPORT for a later turn."})
        with self.assertRaisesRegex(ValueError, "exposed catalog"):
            MODEL.showcase_answer(messages, [])
        tools = [{"name": "mcp__actual_catalog__lookup"}, {"name": "mcp__actual_catalog__inventory_value"}]
        _, calls = MODEL.showcase_answer(messages, tools)
        self.assertEqual(calls[0]["name"], "mcp__actual_catalog__lookup")
        self.assertEqual(calls[0]["input"], {"sku": "bolt"})
        results.append({"type": "tool_result", "tool_use_id": "showcase_bad_sku", "content": "Error executing tool lookup: unknown synthetic SKU; valid SKUs: BOLT, PANEL, CABLE"})
        with self.assertRaisesRegex(ValueError, "expected lowercase"):
            MODEL.showcase_answer(messages, tools)
        results[-1]["is_error"] = True
        phase, calls = MODEL.showcase_answer(messages, tools)
        self.assertIn("Correct", phase)
        self.assertEqual(calls[0]["input"], {"sku": "BOLT"})
        results.append({"type": "tool_result", "tool_use_id": "showcase_edit", "is_error": True})
        with self.assertRaisesRegex(ValueError, "unexpected showcase"):
            MODEL.showcase_answer(messages, tools)

    def test_only_expected_catalog_rejection_can_recover(self):
        messages = [{"role": "user", "content": "SHOWCASE_RECONCILE"},
                    {"role": "user", "content": [{"type": "tool_result", "tool_use_id": identity, "content": "observed"}
                        for identity in ("showcase_skill", "showcase_discover", "showcase_input")]}]
        for content in ("MCP server unavailable: transport disconnected", "Permission denied", ""):
            with self.subTest(content=content):
                result = {"type": "tool_result", "tool_use_id": "showcase_bad_sku", "is_error": True, "content": content}
                with self.assertRaisesRegex(ValueError, "unexpected showcase tool failure: showcase_bad_sku"):
                    MODEL.showcase_answer(messages + [{"role": "user", "content": [result]}], [])

    def test_second_turn_reads_without_rewriting_and_child_is_parallel(self):
        messages = [{"role": "user", "content": [{"type": "text", "text": "<system-reminder>metadata</system-reminder>\n\nSHOWCASE_READ_REPORT\n\n<system-reminder>more metadata</system-reminder>"}]}]
        _, calls = MODEL.showcase_answer(messages, [])
        self.assertEqual(calls[0]["input"]["command"], "python /job/files/plugin/scripts/report.py --verify")
        actual = {"verified": True, "report": {"total_cents": 16200}}
        messages.append({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "showcase_existing", "content": json.dumps(actual) + "\n<system-reminder>internal metadata</system-reminder>"}]})
        self.assertEqual(json.loads(MODEL.showcase_answer(messages, [])[1]), actual)
        messages[-1]["content"][0]["content"] = "malformed actual helper output"
        with self.assertRaisesRegex(ValueError, "contains no JSON"):
            MODEL.showcase_answer(messages, [])
        _, calls = MODEL.showcase_answer([{"role": "user", "content": "SHOWCASE_CHILD"}], [])
        self.assertEqual([call["name"] for call in calls], ["Bash", "Bash"])

    def test_showcase_stream_has_tools_without_intermediate_narration(self):
        _, calls = MODEL.showcase_answer([{"role": "user", "content": "SHOWCASE_RECONCILE"}], [])
        raw = MODEL.stream(calls, "claude-sonnet-4-6", tool_only=True)
        events = [json.loads(line[6:]) for line in raw.decode().splitlines() if line.startswith("data: ")]
        starts = [event["content_block"] for event in events if event["type"] == "content_block_start"]
        self.assertEqual([block["type"] for block in starts], ["tool_use"])
        self.assertFalse(any(event.get("delta", {}).get("type") == "text_delta" for event in events))
        final = MODEL.stream('{"verified":true}', "claude-sonnet-4-6", tool_only=True)
        self.assertNotIn(b"Synthetic progress", final)
        self.assertNotIn(b"Scripted local demonstration", final)


class ShowcaseMCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_stdio_catalog_failure_correction_and_calculation(self):
        params = StdioServerParameters(command=sys.executable, args=[str(ROOT / "plugin/scripts/catalog.py")], cwd=ROOT / "workspace")
        async with stdio_client(params) as (reader, writer):
            async with ClientSession(reader, writer) as session:
                await session.initialize()
                names = {tool.name for tool in (await session.list_tools()).tools}
                self.assertEqual(names, {"lookup", "inventory_value"})
                bad = await session.call_tool("lookup", {"sku": "bolt"})
                self.assertTrue(bad.is_error)
                self.assertIn("valid SKUs: BOLT, PANEL, CABLE", str(bad.content))
                corrected = await session.call_tool("lookup", {"sku": "BOLT"})
                self.assertFalse(corrected.is_error)
                value = await session.call_tool("inventory_value", {})
                self.assertFalse(value.is_error)
                self.assertIn("16200", str(value.content))


if __name__ == "__main__":
    unittest.main()
