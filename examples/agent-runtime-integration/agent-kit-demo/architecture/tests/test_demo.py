"""Exercise the three-view entry without a real browser, job or process signal."""

import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import tempfile
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("architecture_demo_entry", Path(__file__).resolve().parents[1] / "demo.py")
entry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(entry)


class DemoTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name)
        (self.output / "observers").mkdir()
        (self.output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PROJECT": "project",
            "AGENT_KIT_PORT": "18031", "AGENT_KIT_OUTPUT": str(self.output)}))
        self.config = entry.deployment(self.output, 18032)
        self.snapshot = {"project": "project", "console_url": self.config["console_url"],
                         "sources": {"docker": "connected", "events": "connected"},
                         "observer": {"id": "observer", "pid": 123, "capability": entry.PAGE_CAPABILITY}}
        self.receipt = self.output / "observers/architecture-18032.json"

    def identity(self):
        return {"pid": 123, "start_ticks": "321", "uid": os.getuid(), "command": ["python3",
            str(entry.HERE / "observer.py"), "--project", "project", "--console-url", self.config["console_url"],
            "--port", "18032"]}

    def test_entry_preflights_opens_graph_then_delegates_one_reconnect(self):
        order = []
        def collect(*args):
            order.append("collector")
            return self.receipt, {**self.config, "observer_id": "observer"}
        def opened(*args, **kwargs):
            order.append("browser")
            self.assertTrue(args[0][-1].startswith(self.config["url"] + "/?architecture_launch="))
            self.assertTrue(kwargs["start_new_session"])
            return Mock(poll=Mock(return_value=0))
        with patch.object(entry.stack, "terminal_preflight", side_effect=lambda: (order.append("preflight") or ([], {}, None))), \
             patch.object(entry, "assets_ready", side_effect=lambda: order.append("assets")), \
             patch.object(entry, "collector", side_effect=collect), \
             patch.object(entry.subprocess, "Popen", side_effect=opened), \
             patch.object(entry, "page_ready", side_effect=lambda *args: (order.append("page-observed") or {"ready": True})), \
             patch.object(entry.stack, "demo", side_effect=lambda *args: order.append("parent-demo")) as parent:
            entry.demo(self.output, "lines", "agent-kit-existing-native")
        self.assertEqual(order, ["preflight", "assets", "collector", "browser", "page-observed", "parent-demo"])
        parent.assert_called_once_with(self.output, "lines", "agent-kit-existing-native")
        self.assertEqual(json.loads(self.receipt.read_text())["state"], "architecture-page-observed")

    def test_default_cli_uses_showcase(self):
        with patch.object(entry.sys, "argv", ["demo.py", "--output", str(self.output)]), patch.object(entry, "demo") as demo:
            entry.main()
        demo.assert_called_once_with(self.output.resolve(), "showcase", None, port=18032)

    def test_failed_terminal_preflight_cannot_start_any_view_or_job(self):
        with patch.object(entry.stack, "terminal_preflight", side_effect=RuntimeError("no terminal")), \
             patch.object(entry, "collector") as collector, patch.object(entry.subprocess, "Popen") as opened, \
             patch.object(entry.stack, "demo") as parent:
            with self.assertRaisesRegex(RuntimeError, "no terminal"):
                entry.demo(self.output)
        collector.assert_not_called(); opened.assert_not_called(); parent.assert_not_called()

    def test_incomplete_assets_fail_before_collector(self):
        (self.output / "dist").mkdir()
        (self.output / "dist/index.html").write_text('<script src="/assets/missing.js"></script>')
        with patch.object(entry, "HERE", self.output), patch.object(entry.stack, "terminal_preflight", return_value=([], {}, None)), \
             patch.object(entry, "collector") as collector:
            with self.assertRaisesRegex(RuntimeError, "assets are incomplete"):
                entry.demo(self.output)
        collector.assert_not_called()

    def test_foreign_port_is_refused_without_process_start(self):
        foreign = {**self.snapshot, "project": "other-project"}
        with patch.object(entry.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(foreign).encode())), \
             patch.object(entry.subprocess, "Popen") as start:
            with self.assertRaisesRegex(RuntimeError, "another project or console"):
                entry.collector(self.output, self.config)
        start.assert_not_called()

    def test_matching_collector_reused_without_claiming_pid_ownership(self):
        with patch.object(entry, "probe", return_value=self.snapshot), patch.object(entry.subprocess, "Popen") as start:
            receipt, state = entry.collector(self.output, self.config)
        self.assertTrue(state["reused"])
        self.assertIsNone(state["identity"])
        self.assertEqual(state["state"], "collector-ready")
        self.assertTrue(receipt.is_file())
        start.assert_not_called()

    def test_old_collector_capability_is_refused_before_startup(self):
        old = {key: value for key, value in self.snapshot.items() if key != "observer"}
        with patch.object(entry.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(old).encode())), \
             patch.object(entry.subprocess, "Popen") as started:
            with self.assertRaisesRegex(RuntimeError, "lacks page-observation capability"):
                entry.collector(self.output, self.config)
        started.assert_not_called()

    def test_browser_opener_success_cannot_bypass_page_observation(self):
        with patch.object(entry.stack, "terminal_preflight", return_value=([], {}, None)), \
             patch.object(entry, "assets_ready"), \
             patch.object(entry, "collector", return_value=(self.receipt, {**self.config, "observer_id": "observer"})), \
             patch.object(entry.subprocess, "Popen", return_value=Mock(poll=Mock(return_value=0))), \
             patch.object(entry, "page_ready", side_effect=TimeoutError("no page SSE")), patch.object(entry.stack, "demo") as parent:
            with self.assertRaisesRegex(TimeoutError, "no page SSE"):
                entry.demo(self.output)
        parent.assert_not_called()

    def test_page_observation_requires_exact_nonce_and_observer_identity(self):
        row = {"project": "project", "console_url": self.config["console_url"], "observer_id": "observer",
               "launch_id": "fresh", "capability": entry.PAGE_CAPABILITY, "ready": True, "mode": "page-sse-observed"}
        opener = Mock(poll=Mock(return_value=0))
        for changed in ({"observer_id": "other"}, {"launch_id": "old"}, {"project": "foreign"}):
            with patch.object(entry.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps({**row, **changed}).encode())):
                with self.assertRaisesRegex(RuntimeError, "identity does not match"):
                    entry.page_ready(self.config, "observer", "fresh", opener)
        with patch.object(entry.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(row).encode())):
            self.assertEqual(entry.page_ready(self.config, "observer", "fresh", opener), row)

    def test_new_collector_is_detached_and_ready_before_return(self):
        def identity(pid):
            return {**self.identity(), "command": started.call_args.args[0]}
        with patch.object(entry, "probe", side_effect=[None, None, self.snapshot]), \
             patch.object(entry.subprocess, "Popen", return_value=Mock(pid=123)) as started, \
             patch.object(entry, "process_identity", side_effect=identity), patch.object(entry.time, "sleep"):
            _, state = entry.collector(self.output, self.config)
        self.assertFalse(state["reused"])
        self.assertEqual(state["state"], "collector-ready")
        self.assertTrue(started.call_args.kwargs["start_new_session"])
        self.assertEqual(started.call_args.kwargs["stdin"], entry.subprocess.DEVNULL)
        self.assertEqual(Path(state["record"]).name, "architecture-18032-events.jsonl")

    def test_stale_pid_identity_never_receives_signal(self):
        identity = self.identity()
        self.receipt.write_text(json.dumps({**self.config, "identity": identity}))
        with patch.object(entry.os, "pidfd_open", return_value=7), patch.object(entry.os, "close") as close, \
             patch.object(entry, "process_identity", return_value={**identity, "start_ticks": "different"}), \
             patch.object(entry.signal, "pidfd_send_signal") as send:
            with self.assertRaisesRegex(RuntimeError, "identity is stale"):
                entry.stop_observer(self.output, self.config)
        send.assert_not_called(); close.assert_called_once_with(7)

    def test_shutdown_uses_checked_pidfd_without_owner_controls(self):
        identity = self.identity()
        self.receipt.write_text(json.dumps({**self.config, "identity": identity}))
        with patch.object(entry.os, "pidfd_open", return_value=7), patch.object(entry.os, "close"), \
             patch.object(entry, "process_identity", return_value=copy.deepcopy(identity)), \
             patch.object(entry, "probe", return_value=self.snapshot), \
             patch.object(entry.signal, "pidfd_send_signal") as send, \
             patch.object(entry.select, "select", return_value=([7], [], [])), patch.object(entry.stack, "demo") as owner:
            entry.stop_observer(self.output, self.config)
        send.assert_called_once_with(7, signal.SIGTERM)
        owner.assert_not_called()
        self.assertEqual(json.loads(self.receipt.read_text())["state"], "observer-stopped")

    def test_unowned_reuse_refuses_shutdown(self):
        self.receipt.write_text(json.dumps({**self.config, "identity": None}))
        with patch.object(entry.os, "pidfd_open") as opened:
            with self.assertRaisesRegex(RuntimeError, "not owned by this entry"):
                entry.stop_observer(self.output, self.config)
        opened.assert_not_called()


if __name__ == "__main__":
    unittest.main()
