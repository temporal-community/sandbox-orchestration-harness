"""Check one admission, exact observer identity and bounded native readiness."""

from contextlib import ExitStack
from email.message import Message
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch
import urllib.error
import uuid

import stack


class LauncherTests(unittest.TestCase):
    """Use synthetic native records without launching Docker or a desktop."""

    def setUp(self):
        self.identity = str(uuid.uuid4())
        self.session = "agent-kit-" + self.identity + "-native"
        self.launch_id = str(uuid.uuid4())

    def observation(self, **fields):
        return {"session_id": self.session, "launch_id": self.launch_id, "ready": True,
                "run_id": "child-run", "mode": "stream-attached", **fields}

    def response(self, value):
        return io.BytesIO(json.dumps(value).encode())

    def record(self, kind="output", message=None, **fields):
        return (json.dumps({"offset": 0, "record": {
            "workflow_id": self.session, "run_id": "child-run", "kind": kind,
            "message_json": json.dumps(message or {"type": "system", "subtype": "init"}),
            **fields}}) + "\n").encode()

    def test_delayed_native_workflow_waits_for_output_init(self):
        unavailable = urllib.error.HTTPError("http://local", 503, "starting", Message(), None)
        stream = io.BytesIO(self.record("input", {"message": "prompt"}) +
                            self.record(message={"type": "system", "subtype": "status"}) + self.record())
        with patch.object(stack.urllib.request, "urlopen", side_effect=[unavailable, stream]) as opening, \
                patch.object(stack.time, "sleep"):
            run_id = stack.native_ready("http://127.0.0.1:12345", self.session, "child-run")
        self.assertEqual(run_id, "child-run")
        self.assertEqual(opening.call_count, 2)
        self.assertIn(self.session + "?from_offset=0", opening.call_args.args[0])
        self.assertTrue(stream.closed)

    def test_http_failures_other_than_503_are_not_retried(self):
        for code in (401, 404, 500):
            with self.subTest(code=code):
                error = urllib.error.HTTPError("http://local", code, "failed", Message(), None)
                with patch.object(stack.urllib.request, "urlopen", side_effect=error) as opening:
                    with self.assertRaises(urllib.error.HTTPError):
                        stack.native_ready("http://127.0.0.1:12345", self.session)
                self.assertEqual(opening.call_count, 1)

    def test_socket_timeouts_stop_at_readiness_budget(self):
        with patch.object(stack.time, "monotonic", side_effect=[0, 0, 0, 60, 60]), \
                patch.object(stack.urllib.request, "urlopen", side_effect=TimeoutError("no native output")) as opening:
            with self.assertRaisesRegex(TimeoutError, "initialization"):
                stack.native_ready("http://127.0.0.1:12345", self.session)
        self.assertEqual(opening.call_count, 1)

    def test_wrong_workflow_or_run_is_rejected(self):
        for fields in ({"workflow_id": "another-child"}, {"run_id": "another-run"}):
            with self.subTest(fields=fields), \
                    patch.object(stack.urllib.request, "urlopen", return_value=io.BytesIO(self.record(**fields))):
                with self.assertRaisesRegex(RuntimeError, "another"):
                    stack.native_ready("http://127.0.0.1:12345", self.session, "child-run")

    def test_source_end_does_not_establish_readiness(self):
        for raw in (b"", b'{"state":"source-ended"}\n', self.record()[:-1]):
            with self.subTest(raw=raw), patch.object(stack.urllib.request, "urlopen", return_value=io.BytesIO(raw)):
                with self.assertRaises(RuntimeError):
                    stack.native_ready("http://127.0.0.1:12345", self.session)

    def test_browser_opener_success_without_page_reaches_deadline(self):
        opener = MagicMock()
        opener.poll.return_value = 0
        with patch.object(stack.time, "monotonic", side_effect=[0, 0, 0, 60, 60]), \
                patch.object(stack.urllib.request, "urlopen", return_value=self.response(self.observation(ready=False, run_id=None, mode=None))):
            with self.assertRaisesRegex(TimeoutError, "stock browser page.*BROWSER.*same --session"):
                stack.browser_ready("http://127.0.0.1:12345", self.session, self.launch_id, "child-run", opener)

    def test_browser_observation_rejects_wrong_session_nonce_run_or_mode(self):
        for fields in ({"session_id": "another-child"}, {"launch_id": str(uuid.uuid4())},
                       {"run_id": "another-run"}, {"mode": "page-loaded"}):
            opener = MagicMock()
            opener.poll.return_value = None
            with self.subTest(fields=fields), \
                    patch.object(stack.urllib.request, "urlopen", return_value=self.response(self.observation(**fields))):
                with self.assertRaises(RuntimeError):
                    stack.browser_ready("http://127.0.0.1:12345", self.session, self.launch_id, "child-run", opener)

    def test_browser_closed_page_is_explicit_and_run_bound(self):
        opener = MagicMock()
        opener.poll.return_value = 0
        with patch.object(stack.urllib.request, "urlopen", return_value=self.response(self.observation(mode="closed-page-observed"))):
            value = stack.browser_ready("http://127.0.0.1:12345", self.session, self.launch_id, "child-run", opener)
        self.assertEqual(value["mode"], "closed-page-observed")

    def test_browser_poll_retries_unobserved_page_then_accepts_exact_attach(self):
        opener = MagicMock()
        opener.poll.return_value = None
        responses = [self.response(self.observation(ready=False, mode=None, run_id=None)),
                     self.response(self.observation())]
        with patch.object(stack.urllib.request, "urlopen", side_effect=responses) as opening, \
                patch.object(stack.time, "sleep"):
            value = stack.browser_ready("http://127.0.0.1:12345", self.session, self.launch_id, "child-run", opener)
        self.assertEqual(value, self.observation())
        self.assertEqual(opening.call_count, 2)
        self.assertIn("launch_id=" + self.launch_id, opening.call_args.args[0])

    def launch(self, *, reconnect=False, browser_success=True, browser_ack=True):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        output = Path(temporary.name)
        (output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PORT": "12345"}))
        browser = MagicMock()
        browser.poll.return_value = 0 if browser_success else 7
        admission = {"job_id": self.identity, "workflow_id": self.session, "agent_run_id": "child-run", "agent_workflow_type": "showcase"}
        with ExitStack() as contexts:
            contexts.enter_context(patch.object(stack, "terminal_preflight", return_value=(["/viewer/python", "-m", "claude_terminal"], {"PYTHONPATH": "/support"}, browser)))
            contexts.enter_context(patch.object(stack.uuid, "uuid4", side_effect=[uuid.UUID(self.launch_id)] if reconnect else [uuid.UUID(self.identity), uuid.UUID(self.launch_id)]))
            api = contexts.enter_context(patch.object(stack, "request", side_effect=[{"status": "ready"}, admission]))
            running = contexts.enter_context(patch.object(stack, "run", return_value="services ready"))
            ready = contexts.enter_context(patch.object(stack, "native_ready", return_value="child-run"))
            opening = contexts.enter_context(patch.object(stack.subprocess, "Popen", return_value=browser))
            contexts.enter_context(patch.object(stack.urllib.request, "urlopen", return_value=self.response(self.observation() if browser_ack else self.observation(ready=False, run_id=None, mode=None))))
            if not browser_ack:
                contexts.enter_context(patch.object(stack.time, "monotonic", side_effect=[0, 0, 0, 60, 60]))
            execute = contexts.enter_context(patch.object(stack.os, "execve"))
            if browser_success and browser_ack:
                stack.demo(output, "complex", self.session if reconnect else None)
            else:
                failure = "browser opener exited 7.*--session" if not browser_success else "stock browser page.*--session"
                with self.assertRaisesRegex(RuntimeError, failure):
                    stack.demo(output, "orders", self.session if reconnect else None)
            arguments = opening.call_args
            self.assertEqual(arguments.kwargs["stdout"].name, str(output / "observers" / (self.identity + "-browser-" + self.launch_id + ".log")))
            self.assertEqual(arguments.kwargs["stderr"], stack.subprocess.STDOUT)
            self.assertEqual(arguments.kwargs["stdin"], stack.subprocess.DEVNULL)
            self.assertTrue(arguments.kwargs["start_new_session"])
            self.assertEqual(arguments.args[0], [stack.sys.executable, "-m", "webbrowser", "-n",
                                               "http://127.0.0.1:12345/?s=" + self.session + "&demo_launch=" + self.launch_id])
        receipt = json.loads((output / "observers" / (self.identity + "-launcher.json")).read_text())
        return output, receipt, browser, api, running, ready, execute

    def test_browser_and_terminal_share_one_exact_admission(self):
        output, receipt, browser, api, running, ready, execute = self.launch()
        api.assert_any_call(output, "/api/sessions", data={"agent_workflow_type": "complex", "session_id": self.identity})
        self.assertEqual(api.call_count, 2)
        browser.open.assert_not_called()
        ready.assert_called_once_with("http://127.0.0.1:12345", self.session, "child-run")
        command = execute.call_args.args[1]
        self.assertEqual(command[command.index("--session") + 1], self.session)
        self.assertEqual(command[command.index("--capture") + 1], receipt["capture"])
        self.assertEqual(receipt["state"], "views-ready")
        self.assertEqual(receipt["browser_observation"], self.observation())
        self.assertEqual(receipt["native_run_id"], "child-run")
        self.assertEqual(receipt["admission"]["job_id"], self.identity)
        self.assertIn("--wait", running.call_args.args[0])
        self.assertFalse(Path(receipt["capture"]).exists(), "readiness must not advance capture offsets")

    def test_reconnect_looks_up_existing_job_without_post(self):
        output, receipt, _, api, _, _, _ = self.launch(reconnect=True)
        api.assert_any_call(output, "/api/sessions/" + self.session)
        self.assertTrue(all(not call.kwargs for call in api.call_args_list))
        self.assertEqual(receipt["capture"], str(output / "observers" / (self.identity + ".jsonl")))
        self.assertEqual(receipt["fixture"], "showcase")
        self.assertEqual(receipt["launch_id"], self.launch_id)

    def test_browser_open_failure_retains_reconnect_identity(self):
        _, receipt, _, _, _, ready, execute = self.launch(browser_success=False)
        ready.assert_called_once()
        execute.assert_not_called()
        self.assertEqual(receipt["state"], "launcher-failed")
        self.assertEqual(receipt["session"], self.session)

    def test_missing_browser_ack_never_executes_viewer_or_readmits_reconnect(self):
        _, receipt, _, api, _, _, execute = self.launch(reconnect=True, browser_ack=False)
        execute.assert_not_called()
        self.assertEqual(receipt["state"], "launcher-failed")
        self.assertEqual(receipt["native_run_id"], "child-run")
        self.assertIn("browser opener log", receipt["error"])
        self.assertTrue(all(not call.kwargs for call in api.call_args_list))

    def test_noninteractive_preflight_fails_before_admission(self):
        with patch.object(stack.sys.stdin, "isatty", return_value=False), patch.object(stack, "request") as api:
            with self.assertRaisesRegex(RuntimeError, "interactive Linux terminal"):
                stack.demo(Path("/unused"), "orders")
        api.assert_not_called()

    def test_renderer_and_browser_preflight_failures_are_actionable(self):
        with ExitStack() as contexts:
            contexts.enter_context(patch.object(stack.sys.stdin, "isatty", return_value=True))
            contexts.enter_context(patch.object(stack.sys.stdout, "isatty", return_value=True))
            contexts.enter_context(patch.dict(os.environ, {"DISPLAY": ":synthetic"}))
            contexts.enter_context(patch.object(stack.os, "get_terminal_size", return_value=os.terminal_size((80, 24))))
            contexts.enter_context(patch.object(Path, "is_file", return_value=True))
            contexts.enter_context(patch.object(stack.os, "access", return_value=True))
            checking = contexts.enter_context(patch.object(stack.subprocess, "run", return_value=SimpleNamespace(returncode=1, stderr="missing Rich")))
            with self.assertRaisesRegex(RuntimeError, "preflight failed.*missing Rich"):
                stack.terminal_preflight()
            checking.return_value = SimpleNamespace(returncode=0, stderr="")
            with patch.object(stack.webbrowser, "get", side_effect=stack.webbrowser.Error("missing opener")):
                with self.assertRaisesRegex(RuntimeError, "BROWSER"):
                    stack.terminal_preflight()


if __name__ == "__main__":
    unittest.main()
