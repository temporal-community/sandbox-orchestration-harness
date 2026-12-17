"""Exercise the three-view entry without a real browser, job or process signal."""

import copy
from contextlib import ExitStack
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import tempfile
import unittest
from types import SimpleNamespace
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
        with patch.object(entry.stack, "terminal_preflight", side_effect=lambda output: (order.append("preflight") or ([], {}, None))), \
             patch.object(entry, "collector", side_effect=collect), \
             patch.object(entry.subprocess, "Popen", side_effect=opened), \
             patch.object(entry, "page_ready", side_effect=lambda *args: (order.append("page-observed") or {"ready": True})), \
             patch.object(entry.stack, "demo", side_effect=lambda *args: order.append("parent-demo")) as parent:
            entry.demo(self.output, "lines", "agent-kit-existing-native")
        self.assertEqual(order, ["preflight", "collector", "browser", "page-observed", "parent-demo"])
        parent.assert_called_once_with(self.output, "lines", "agent-kit-existing-native")
        self.assertEqual(json.loads(self.receipt.read_text())["state"], "architecture-page-observed")

    def composed_launch(self, failure=None):
        """Exercise both real launchers and terminal helpers with external effects replaced.

        Image inspection and Docker startup remain visible in the event sequence;
        no terminal preflight, terminal readiness helper or parent demo is mocked.
        """
        deployment = json.loads((self.output / "deployment.json").read_text())
        deployment["AGENT_KIT_TERMINAL_IMAGE"] = "terminal:prepared"
        (self.output / "deployment.json").write_text(json.dumps(deployment))
        (self.output / "build-identity.json").write_text(json.dumps({"terminal_image": "sha256:prepared"}))
        events = []
        container_id = "a" * 64
        container = {"Id": container_id, "Image": "sha256:prepared", "State": {"Running": True},
            "Config": {"Labels": {"com.docker.compose.project": "project", "com.docker.compose.service": "terminal",
                                   "com.docker.compose.config-hash": "configured"}}}

        def command(arguments, **kwargs):
            if "image" in arguments and "inspect" in arguments:
                events.append("image-check")
                return json.dumps([{"Id": "sha256:wrong" if failure == "image" else "sha256:prepared"}])
            if "up" in arguments:
                events.append("terminal-start" if arguments[-1] == "terminal" else "execution-start")
                return "ready"
            if "ps" in arguments:
                return container_id
            if "inspect" in arguments:
                return json.dumps([container])
            raise AssertionError(arguments)

        def collect(*args):
            events.append("collector")
            return self.receipt, {**self.config, "observer_id": "observer"}

        def opened(arguments, **kwargs):
            events.append("graph-open" if "architecture_launch=" in arguments[-1] else "stock-open")
            return Mock(poll=Mock(return_value=0))

        def page(*args):
            if failure == "page":
                raise TimeoutError("no graph page")
            events.append("graph-observed")
            return {"ready": True}

        def curses(*args, **kwargs):
            events.append("curses")
            return SimpleNamespace(returncode=1 if failure == "curses" else 0, stderr="curses unavailable")

        def request(output, path, *, data=None):
            if path == "/health":
                return {"ready": True}
            self.assertEqual(path, "/api/sessions")
            events.append("admission")
            return {"job_id": data["session_id"], "workflow_id": "agent-kit-" + data["session_id"] + "-native",
                    "agent_run_id": "native-run", "agent_workflow_type": "showcase"}

        with ExitStack() as contexts:
            contexts.enter_context(patch.object(entry.stack.sys.stdin, "isatty", return_value=True))
            contexts.enter_context(patch.object(entry.stack.sys.stdout, "isatty", return_value=True))
            contexts.enter_context(patch.dict(os.environ, {"DISPLAY": ":synthetic"}))
            contexts.enter_context(patch.object(entry.stack.os, "get_terminal_size", return_value=os.terminal_size((80, 24))))
            contexts.enter_context(patch.object(entry.stack.shutil, "which", return_value="/usr/bin/docker"))
            contexts.enter_context(patch.object(entry.stack.webbrowser, "get", return_value=SimpleNamespace(name="chromium")))
            contexts.enter_context(patch.object(entry.stack, "run", side_effect=command))
            contexts.enter_context(patch.object(entry, "collector", side_effect=collect))
            contexts.enter_context(patch.object(entry.subprocess, "Popen", side_effect=opened))
            contexts.enter_context(patch.object(entry, "page_ready", side_effect=page))
            contexts.enter_context(patch.object(entry.stack.subprocess, "run", side_effect=curses))
            contexts.enter_context(patch.object(entry.stack, "request", side_effect=request))
            contexts.enter_context(patch.object(entry.stack, "native_ready", side_effect=lambda *a, **k: (
                events.append("native-init") or "native-run")))
            contexts.enter_context(patch.object(entry.stack, "browser_ready", side_effect=lambda *a, **k: (
                events.append("stock-observed") or {"ready": True, "mode": "stream-attached"})))
            contexts.enter_context(patch.object(entry.stack.os, "execve", side_effect=lambda *a: events.append("viewer")))
            if failure:
                error = TimeoutError if failure == "page" else RuntimeError
                with self.assertRaises(error):
                    entry.demo(self.output)
            else:
                entry.demo(self.output)
        return events

    def test_composed_launcher_observes_graph_before_terminal_and_execution_start(self):
        events = self.composed_launch()
        self.assertEqual(events, ["image-check", "collector", "graph-open", "graph-observed", "image-check",
            "terminal-start", "curses", "execution-start", "admission", "stock-open", "native-init", "stock-observed", "viewer"])

    def test_real_image_prerequisite_failure_prevents_every_view_and_service(self):
        self.assertEqual(self.composed_launch("image"), ["image-check"])

    def test_unobserved_graph_prevents_terminal_and_execution_start(self):
        self.assertEqual(self.composed_launch("page"), ["image-check", "collector", "graph-open"])

    def test_container_curses_failure_prevents_execution_start_and_admission(self):
        self.assertEqual(self.composed_launch("curses"), ["image-check", "collector", "graph-open", "graph-observed",
            "image-check", "terminal-start", "curses"])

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
                entry.assets_ready()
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
            _, state = entry.host_collector(self.output, self.config)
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

    def container_fixture(self):
        identity = {"kind": "container", "id": "a" * 64, "project": "project", "image_id": "image",
                    "config_hash": "config", "configuration_sha256": "configuration"}
        snapshot = {**self.snapshot, "observer": {**self.snapshot["observer"],
                    "hostname": identity["id"][:12], "public_origin": self.config["url"]}}
        return identity, snapshot

    def test_owned_new_collector_retries_only_reset_and_rechecks_native_identity(self):
        identity, snapshot = self.container_fixture()
        for failure in (ConnectionResetError("starting"), entry.urllib.error.URLError(ConnectionResetError("starting"))):
            with self.subTest(failure=type(failure).__name__), \
                 patch.object(entry.urllib.request, "urlopen", side_effect=[
                     entry.urllib.error.URLError(ConnectionRefusedError()), failure,
                     io.BytesIO(json.dumps(snapshot).encode())]) as opened, \
                 patch.object(entry.stack, "run", side_effect=["", "", identity["id"]]) as run, \
                 patch.object(entry, "container_identity", return_value=identity) as inspect, \
                 patch.object(entry.time, "sleep"):
                _, state = entry.collector(self.output, self.config)
            self.assertEqual(state["state"], "collector-ready")
            self.assertEqual(state["observer_id"], "observer")
            self.assertFalse(state["reused"])
            self.assertEqual(opened.call_count, 3)
            self.assertEqual(inspect.call_count, 2)
            self.assertEqual(run.call_args_list[1].args[0][-4:], ["up", "--detach", "--no-deps", "architecture"])

    def test_reset_on_initial_unowned_port_is_not_retried_or_adopted(self):
        with patch.object(entry.urllib.request, "urlopen", side_effect=ConnectionResetError("busy")) as opened, \
             patch.object(entry.stack, "run") as run, patch.object(entry, "container_identity") as inspect:
            with self.assertRaisesRegex(RuntimeError, "readable collector snapshot"):
                entry.collector(self.output, self.config)
        self.assertEqual(opened.call_count, 1)
        run.assert_not_called()
        inspect.assert_not_called()
        self.assertFalse(self.receipt.exists())

    def test_reset_on_reused_collector_does_not_gain_startup_retry(self):
        identity, snapshot = self.container_fixture()
        for owned in (False, True):
            if owned:
                self.receipt.write_text(json.dumps({**self.config, "identity": identity, "observer_id": "observer"}))
            reset = RuntimeError("readable collector snapshot")
            reset.__cause__ = ConnectionResetError("reset after reuse")
            with self.subTest(owned=owned), patch.object(entry, "probe", side_effect=[snapshot, reset]) as probe, \
                 patch.object(entry.stack, "run") as run, patch.object(entry.time, "sleep") as sleep, \
                 patch.object(entry, "container_identity", return_value=identity) as inspect:
                with self.assertRaisesRegex(RuntimeError, "readable collector snapshot"):
                    entry.collector(self.output, self.config)
            self.assertEqual(probe.call_count, 2)
            self.assertEqual(inspect.call_count, 1 if owned else 0)
            run.assert_not_called()
            sleep.assert_not_called()

    def test_owned_startup_foreign_invalid_and_old_sources_remain_immediate_errors(self):
        identity, snapshot = self.container_fixture()
        for bad, message in (({**snapshot, "project": "foreign"}, "another project or console"),
                             ({**snapshot, "observer": {}}, "lacks page-observation capability")):
            with self.subTest(message=message), patch.object(entry.urllib.request, "urlopen", side_effect=[
                    entry.urllib.error.URLError(ConnectionRefusedError()), io.BytesIO(json.dumps(bad).encode())]) as opened, \
                 patch.object(entry.stack, "run", side_effect=["", "", identity["id"]]), \
                 patch.object(entry, "container_identity", return_value=identity) as inspect, \
                 patch.object(entry.time, "sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, message):
                    entry.collector(self.output, self.config)
            self.assertEqual(opened.call_count, 2)
            self.assertEqual(inspect.call_count, 1)
            sleep.assert_not_called()

    def test_owned_reset_with_changed_native_identity_is_refused(self):
        identity, _ = self.container_fixture()
        reset = RuntimeError("readable collector snapshot")
        reset.__cause__ = ConnectionResetError("starting")
        with patch.object(entry, "probe", side_effect=[None, reset]), \
             patch.object(entry.stack, "run", side_effect=["", "", identity["id"]]), \
             patch.object(entry, "container_identity", side_effect=[identity, {**identity, "configuration_sha256": "changed"}]), \
             patch.object(entry.time, "sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, "identity changed during startup"):
                entry.collector(self.output, self.config)
        sleep.assert_not_called()

    def test_owned_nonreset_read_failure_is_not_retried(self):
        identity, _ = self.container_fixture()
        for failure in (TimeoutError("unreachable"), io.BytesIO(b"invalid JSON")):
            with self.subTest(failure=type(failure).__name__), patch.object(entry.urllib.request, "urlopen", side_effect=[
                    entry.urllib.error.URLError(ConnectionRefusedError()), failure]) as opened, \
                 patch.object(entry.stack, "run", side_effect=["", "", identity["id"]]), \
                 patch.object(entry, "container_identity", return_value=identity) as inspect, \
                 patch.object(entry.time, "sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, "readable collector snapshot"):
                    entry.collector(self.output, self.config)
            self.assertEqual(opened.call_count, 2)
            self.assertEqual(inspect.call_count, 1)
            sleep.assert_not_called()

    def test_owned_reset_does_not_extend_original_deadline(self):
        identity, _ = self.container_fixture()
        reset = RuntimeError("readable collector snapshot")
        reset.__cause__ = ConnectionResetError("starting")
        with patch.object(entry, "probe", side_effect=[None, reset]), \
             patch.object(entry.stack, "run", side_effect=["", "", identity["id"]]), \
             patch.object(entry, "container_identity", return_value=identity), \
             patch.object(entry.time, "monotonic", side_effect=[0, 0, 0, 21, 21]), \
             patch.object(entry.time, "sleep"):
            with self.assertRaisesRegex(TimeoutError, "No job was admitted"):
                entry.collector(self.output, self.config)
        self.assertEqual(json.loads(self.receipt.read_text())["state"], "collector-starting")

    def test_partial_receipt_is_not_adopted_after_interrupted_startup(self):
        identity, snapshot = self.container_fixture()
        original = {**self.config, "identity": identity, "state": "collector-starting"}
        self.receipt.write_text(json.dumps(original))
        with patch.object(entry, "probe", return_value=snapshot), \
             patch.object(entry, "container_identity", return_value=identity), patch.object(entry.stack, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "HTTP instance differs"):
                entry.collector(self.output, self.config)
        self.assertEqual(json.loads(self.receipt.read_text()), original)
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
