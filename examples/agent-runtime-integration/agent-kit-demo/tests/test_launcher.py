"""Check one admission, exact observer identity and bounded native readiness."""

from contextlib import ExitStack, contextmanager
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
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

    @contextmanager
    def endpoint(self, body: bytes, *, progressing=False):
        """Serve actual HTTP bytes, optionally keeping a partial body active."""
        stop = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                if not progressing:
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    if progressing:
                        self.wfile.write(body[:1])
                        self.wfile.flush()
                        while not stop.wait(0.01):
                            self.wfile.write(b" ")
                            self.wfile.flush()
                    else:
                        self.wfile.write(body)
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, format: str, *args) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            stop.set()
            server.shutdown()
            server.server_close()
            worker.join(timeout=1)
            self.assertFalse(worker.is_alive())

    def wait_for(self, kind: str, base: str, timeout: float):
        """Call either real readiness boundary with the same exact identities."""
        if kind == "native":
            return stack.native_ready(base, self.session, "child-run", timeout=timeout)
        opener = MagicMock()
        opener.poll.return_value = 0
        return stack.browser_ready(base, self.session, self.launch_id, "child-run", opener, timeout=timeout)

    def test_wrapped_socket_timeout_retries_then_real_response_succeeds(self):
        connect = socket.create_connection
        for kind, body in (("native", self.record()), ("browser", json.dumps(self.observation()).encode())):
            attempts = []

            def connecting(*args, **kwargs):
                attempts.append(True)
                if len(attempts) == 1:
                    raise socket.timeout("connection timed out")
                return connect(*args, **kwargs)

            with self.subTest(kind=kind), self.endpoint(body) as base, \
                    patch.object(socket, "create_connection", side_effect=connecting), \
                    patch.object(stack.time, "sleep"):
                value = self.wait_for(kind, base, 1)
            self.assertEqual(len(attempts), 2)
            self.assertEqual(value, "child-run" if kind == "native" else self.observation())
            self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0, 0))
            self.assertEqual(signal.getsignal(signal.SIGALRM), signal.SIG_DFL)

    def test_real_urllib_timeout_exhaustion_preserves_refusal(self):
        sleep = time.sleep
        for kind in ("native", "browser"):
            with self.subTest(kind=kind), \
                    patch.object(socket, "create_connection", side_effect=socket.timeout("no connection")) as connecting, \
                    patch.object(stack.time, "sleep", side_effect=lambda seconds: sleep(min(seconds, 0.005))):
                started = time.monotonic()
                with self.assertRaisesRegex(TimeoutError, "within 60 seconds.*--session"):
                    self.wait_for(kind, "http://127.0.0.1:1", 0.08)
                self.assertGreater(connecting.call_count, 1)
                self.assertLess(time.monotonic() - started, 0.6)
            refusal = ConnectionRefusedError("refused")
            with patch.object(socket, "create_connection", side_effect=refusal) as connecting:
                with self.assertRaises(urllib.error.URLError) as caught:
                    self.wait_for(kind, "http://127.0.0.1:1", 1)
                self.assertIs(caught.exception.reason, refusal)
                self.assertEqual(connecting.call_count, 1)
            self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0, 0))

    def test_progressing_native_and_browser_bodies_obey_total_deadline(self):
        previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
        for kind, body in (("native", self.record()), ("browser", json.dumps(self.observation()).encode())):
            with self.subTest(kind=kind), self.endpoint(body, progressing=True) as base:
                started = time.monotonic()
                with self.assertRaisesRegex(TimeoutError, "within 60 seconds.*--session"):
                    self.wait_for(kind, base, 0.12)
                self.assertLess(time.monotonic() - started, 0.6)
            self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0, 0))
            self.assertEqual(signal.getsignal(signal.SIGALRM), signal.SIG_DFL)
            self.assertEqual(signal.pthread_sigmask(signal.SIG_BLOCK, set()), previous_mask)

    def test_deadline_rejects_late_success_even_if_timer_delivery_is_delayed(self):
        for kind, body in (("native", self.record()), ("browser", json.dumps(self.observation()).encode())):
            times = [0, 0, 0, 0, 2, 2, 2] if kind == "native" else [0, 0, 0, 2, 2, 2]
            with self.subTest(kind=kind), \
                    patch.object(stack.signal, "setitimer"), \
                    patch.object(stack.time, "monotonic", side_effect=times), \
                    patch.object(stack.urllib.request, "urlopen", return_value=io.BytesIO(body)):
                with self.assertRaisesRegex(TimeoutError, "within 60 seconds"):
                    self.wait_for(kind, "http://127.0.0.1:1", 1)

    def test_foreign_alarm_state_is_preserved_without_network_access(self):
        handler = lambda _number, _frame: None
        for state in ("handler", "active", "blocked-pending"):
            old_handler = signal.getsignal(signal.SIGALRM)
            old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
            try:
                if state == "handler":
                    signal.signal(signal.SIGALRM, handler)
                elif state == "active":
                    signal.setitimer(signal.ITIMER_REAL, 10)
                else:
                    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                    signal.raise_signal(signal.SIGALRM)
                before_handler = signal.getsignal(signal.SIGALRM)
                before_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
                with self.subTest(state=state), patch.object(stack.urllib.request, "urlopen") as opening:
                    with self.assertRaisesRegex(RuntimeError, "unowned, unblocked SIGALRM"):
                        self.wait_for("native", "http://127.0.0.1:1", 1)
                    opening.assert_not_called()
                    self.assertEqual(signal.getsignal(signal.SIGALRM), before_handler)
                    self.assertEqual(signal.pthread_sigmask(signal.SIG_BLOCK, set()), before_mask)
                    if state == "active":
                        self.assertGreater(signal.getitimer(signal.ITIMER_REAL)[0], 9)
                    if state == "blocked-pending":
                        self.assertIn(signal.SIGALRM, signal.sigpending())
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
                if signal.SIGALRM in signal.sigpending():
                    signal.sigwait({signal.SIGALRM})
                signal.signal(signal.SIGALRM, old_handler)
                signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)

    def test_deadline_restores_state_after_substantive_error_and_rejects_worker_thread(self):
        with patch.object(stack.urllib.request, "urlopen", side_effect=ValueError("bad response")):
            with self.assertRaisesRegex(ValueError, "bad response"):
                self.wait_for("browser", "http://127.0.0.1:1", 1)
        self.assertEqual(signal.getsignal(signal.SIGALRM), signal.SIG_DFL)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0, 0))
        errors = []

        def from_thread():
            try:
                self.wait_for("native", "http://127.0.0.1:1", 1)
            except RuntimeError as error:
                errors.append(str(error))

        worker = threading.Thread(target=from_thread)
        worker.start()
        worker.join(timeout=1)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, ["readiness requires the main thread of the Linux launcher"])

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
            contexts.enter_context(patch.object(stack, "terminal_ready"))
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
        ready.assert_called_once_with("http://127.0.0.1:12345", self.session, "child-run", source="capture-v1")
        command = execute.call_args.args[1]
        self.assertEqual(command[command.index("--session") + 1], self.session)
        self.assertEqual(command[command.index("--capture") + 1], "/receipts/" + Path(receipt["capture"]).name)
        self.assertEqual(command[command.index("--url") + 1], "http://127.0.0.1:8002")
        self.assertNotIn("--compose-console", command)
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
        self.assertEqual(receipt["capture"], "/receipts/" + self.identity + "-" + self.launch_id + ".jsonl")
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

    def test_packaged_preflight_does_not_require_host_renderer_or_start_execution(self):
        with ExitStack() as contexts:
            contexts.enter_context(patch.object(stack.sys.stdin, "isatty", return_value=True))
            contexts.enter_context(patch.object(stack.sys.stdout, "isatty", return_value=True))
            contexts.enter_context(patch.dict(os.environ, {"DISPLAY": ":synthetic"}))
            contexts.enter_context(patch.object(stack.os, "get_terminal_size", return_value=os.terminal_size((80, 24))))
            contexts.enter_context(patch.object(stack.shutil, "which", return_value="/usr/bin/docker"))
            checking = contexts.enter_context(patch.object(stack.subprocess, "run", return_value=SimpleNamespace(returncode=0, stderr="")))
            contexts.enter_context(patch.object(stack.webbrowser, "get", return_value=SimpleNamespace(name="chromium")))
            host_files = contexts.enter_context(patch.object(Path, "is_file", side_effect=AssertionError("host renderer access")))
            output = Path("/prepared")
            contexts.enter_context(patch.object(stack, "terminal_image", return_value="sha256:terminal"))
            services = contexts.enter_context(patch.object(stack, "terminal_identity", side_effect=AssertionError("container startup")))
            command, _, _ = stack.terminal_preflight(output)
        self.assertEqual(command, ["/usr/bin/docker", *stack.compose(output)[1:], "exec", "terminal", "python", "-m", "claude_terminal"])
        checking.assert_not_called()
        services.assert_not_called()
        host_files.assert_not_called()

    def test_container_readiness_checks_actual_service_before_admission(self):
        output = Path("/prepared")
        events = []
        with patch.object(stack, "terminal_identity", side_effect=lambda value: events.append("api-ready")), \
                patch.object(stack.subprocess, "run", side_effect=lambda *a, **k: (
                    events.append("curses") or SimpleNamespace(returncode=0, stderr=""))) as checking:
            stack.terminal_ready(output, {"TERM": "xterm-256color"})
        self.assertEqual(events, ["api-ready", "curses"])
        self.assertIn("-T", checking.call_args.args[0])
        self.assertEqual(checking.call_args.kwargs["env"], {"TERM": "xterm-256color"})
        with patch.object(stack, "terminal_identity"), patch.object(stack.subprocess, "run",
                return_value=SimpleNamespace(returncode=1, stderr="no curses")):
            with self.assertRaisesRegex(RuntimeError, "preflight failed.*no curses"):
                stack.terminal_ready(output, {})

    def test_terminal_identity_requires_prepared_image_and_service(self):
        with tempfile.TemporaryDirectory() as raw:
            output = Path(raw)
            (output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PROJECT": "owned"}))
            (output / "build-identity.json").write_text(json.dumps({"terminal_image": "sha256:terminal"}))
            identity = "a" * 64
            info = {"Id": identity, "Image": "sha256:terminal", "State": {"Running": True},
                "Config": {"Labels": {"com.docker.compose.project": "owned", "com.docker.compose.service": "terminal",
                                       "com.docker.compose.config-hash": "config"}}}

            def execute(args):
                if "inspect" in args:
                    return json.dumps([info])
                if "ps" in args:
                    return identity
                return ""

            with patch.object(stack, "run", side_effect=execute):
                self.assertEqual(stack.terminal_identity(output), info)
                info["Image"] = "sha256:foreign"
                with self.assertRaisesRegex(RuntimeError, "identity differs"):
                    stack.terminal_identity(output)

    def test_capture_readiness_checks_source_before_skipping_status(self):
        status = {"source": "capture-v1", "workflow_id": self.session, "run_id": "child-run",
                  "state": "capture-status", "capture_state": "open"}
        record = json.loads(self.record())
        body = json.dumps(status).encode() + b"\n" + json.dumps({**status, **record, "state": "record"}).encode() + b"\n"
        with patch.object(stack.urllib.request, "urlopen", return_value=io.BytesIO(body)) as opening:
            self.assertEqual(stack.native_ready("http://127.0.0.1:1", self.session, "child-run", source="capture-v1"), "child-run")
        self.assertIn("source=capture-v1", opening.call_args.args[0])
        for change in ({"source": "legacy"}, {"run_id": "wrong-run"}, {"workflow_id": "wrong-session"}):
            with self.subTest(change=change), patch.object(stack.urllib.request, "urlopen",
                    return_value=io.BytesIO((json.dumps({**status, **change}) + "\n").encode())):
                with self.assertRaisesRegex(RuntimeError, "source or execution identity differs"):
                    stack.native_ready("http://127.0.0.1:1", self.session, "child-run", source="capture-v1")

    def test_down_drains_before_stopping_exact_passive_terminal_and_all_profiles(self):
        with tempfile.TemporaryDirectory() as raw:
            output = Path(raw)
            (output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PROJECT": "owned"}))
            (output / "build-identity.json").write_text(json.dumps({"terminal_image": "sha256:terminal"}))
            identity = "a" * 64
            container = {"Id": identity, "Image": "sha256:terminal", "Config": {"Labels": {
                "com.docker.compose.project": "owned", "com.docker.compose.service": "terminal"}}}
            events = []

            def command(args, **kwargs):
                events.append(args)
                if "inspect" in args:
                    return json.dumps([container])
                if "label=com.docker.compose.service=terminal" in args:
                    return identity
                return ""

            with patch.object(stack, "request", side_effect=lambda *a, **k: events.append("drain") or {
                    "settled": [{"job_id": self.identity}]}), patch.object(stack, "run", side_effect=command):
                stack.down(output)
            self.assertEqual(events[0], "drain")
            stopped = events.index([*stack.DOCKER, "stop", identity])
            teardown = events.index([*stack.compose(output), "--profile", "observers", "down"])
            publisher_stop = events.index([*stack.compose(output), "stop", "python-worker"])
            self.assertLess(publisher_stop, stopped)
            self.assertLess(stopped, teardown)
            self.assertTrue(any("name=^/agent-kit-job-" + self.identity + "$" in event for event in events))

    def test_down_accepts_concurrent_autoremoval_only_after_proven_absence(self):
        for failed_operation in ("stop", "rm"):
            for disappears in (True, False):
                with self.subTest(operation=failed_operation, disappears=disappears), tempfile.TemporaryDirectory() as raw:
                    output = Path(raw)
                    (output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PROJECT": "owned"}))
                    (output / "build-identity.json").write_text(json.dumps({"terminal_image": "sha256:terminal"}))
                    identity = "a" * 64
                    container = {"Id": identity, "Image": "sha256:terminal", "Config": {"Labels": {
                        "com.docker.compose.project": "owned", "com.docker.compose.service": "terminal"}}}
                    calls = []
                    failed = False

                    def command(args, **kwargs):
                        nonlocal failed
                        calls.append(args)
                        if "inspect" in args:
                            return json.dumps([container])
                        if "label=com.docker.compose.service=terminal" in args:
                            return identity
                        if failed_operation in args and identity in args:
                            failed = True
                            raise stack.subprocess.CalledProcessError(1, args, stderr="No such container")
                        if "id=" + identity in args:
                            return "" if failed and disappears else identity
                        return ""

                    with patch.object(stack, "request", return_value={"settled": []}), \
                            patch.object(stack, "run", side_effect=command):
                        if disappears:
                            stack.down(output)
                        else:
                            with self.assertRaises(stack.subprocess.CalledProcessError):
                                stack.down(output)
                    self.assertEqual(any("down" in args for args in calls), disappears)

    def test_down_refuses_foreign_terminal_before_any_container_stop(self):
        with tempfile.TemporaryDirectory() as raw:
            output = Path(raw)
            (output / "deployment.json").write_text(json.dumps({"AGENT_KIT_PROJECT": "owned"}))
            (output / "build-identity.json").write_text(json.dumps({"terminal_image": "sha256:terminal"}))
            for change in ({"Image": "sha256:wrong"}, {"Config": {"Labels": {
                    "com.docker.compose.project": "foreign", "com.docker.compose.service": "terminal"}}}):
                container = {"Id": "a" * 64, "Image": "sha256:terminal", "Config": {"Labels": {
                    "com.docker.compose.project": "owned", "com.docker.compose.service": "terminal"}}, **change}
                calls = []

                def command(args, **kwargs):
                    calls.append(args)
                    if "inspect" in args:
                        return json.dumps([container])
                    return "a" * 64 if "label=com.docker.compose.service=terminal" in args else ""

                with self.subTest(change=change), patch.object(stack, "request", return_value={"settled": []}), \
                        patch.object(stack, "run", side_effect=command):
                    with self.assertRaisesRegex(RuntimeError, "ownership differs"):
                        stack.down(output)
                self.assertFalse(any("stop" in args or "down" in args for args in calls))


if __name__ == "__main__":
    unittest.main()
