"""Check scripted tool selection without replacing actual native tool execution."""

import importlib.util
import json
import http.client
import socket
import struct
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("terminal_fixture_model", Path(__file__).with_name("model.py"))
assert SPEC is not None and SPEC.loader is not None
MODEL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODEL)


@contextmanager
def model_server(**options):
    """Serve the actual fixture on a local ephemeral port and join on exit."""
    class QuietHandler(MODEL.Handler):
        def log_message(self, *_args):
            pass

    server = MODEL.ModelHTTPServer(("127.0.0.1", 0), QuietHandler, **options)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(3)


def http_request(server, path, body=None):
    """Return the actual HTTP status and bytes with a bounded socket timeout."""
    connection = http.client.HTTPConnection(*server.server_address, timeout=4)
    try:
        connection.request("GET" if body is None else "POST", path,
                           body=None if body is None else json.dumps(body),
                           headers={"Authorization": "secret-header-sentinel"})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def observations(server):
    status, data = http_request(server, "/demo/model-observations")
    if status != 200:
        raise AssertionError((status, data))
    return json.loads(data)


def await_snapshot(server, predicate):
    """Poll facts without introducing timing assumptions about HTTP threads."""
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        snapshot = observations(server)
        if predicate(snapshot):
            return snapshot
        threading.Event().wait(0.005)
    raise AssertionError(snapshot)


class ModelObservationTests(unittest.TestCase):
    """Exercise lifecycle metadata through real local HTTP requests."""

    body = {"model": "synthetic", "messages": [{"role": "user", "content": "SHOWCASE_CHILD secret-prompt-sentinel"}]}

    def test_snapshot_clock_serializes_with_concurrent_lifecycle_facts(self):
        observer_spec = importlib.util.spec_from_file_location(
            "model_snapshot_observer_tests", Path(__file__).resolve().parents[1] / "architecture/tests/test_observer.py")
        assert observer_spec is not None and observer_spec.loader is not None
        observer_tests = importlib.util.module_from_spec(observer_spec)
        sys.modules[observer_spec.name] = observer_tests
        observer_spec.loader.exec_module(observer_tests)

        for event in ("send", "end"):
            with self.subTest(event=event):
                registry = MODEL.ModelObservations()
                registry.hostname = "a" * 12
                with patch.object(MODEL.time, "time", return_value=90):
                    token = registry.begin("messages", ("172.20.0.9", 1234), "msg_response")
                with patch.object(MODEL.time, "time", return_value=91):
                    registry.update(token, "headers")
                with patch.object(MODEL.time, "time", return_value=99):
                    registry.update(token, "send")
                snapshot_waiting, updated = threading.Event(), threading.Event()
                lock = registry.lock
                results, errors = [], []

                class ScheduledLock:
                    """Schedule a lifecycle write before snapshot lock acquisition."""

                    def __enter__(self):
                        if threading.current_thread().name == "model-snapshot":
                            snapshot_waiting.set()
                            if not updated.wait(3):
                                raise AssertionError("lifecycle write did not finish")
                        return lock.__enter__()

                    def __exit__(self, *args):
                        return lock.__exit__(*args)

                registry.lock = ScheduledLock()

                def snapshot():
                    try:
                        results.append(json.loads(registry.snapshot()))
                    except BaseException as error:
                        errors.append(error)

                def update():
                    try:
                        if not snapshot_waiting.wait(3):
                            raise AssertionError("snapshot did not reach lock acquisition")
                        if event == "end":
                            registry.end(token, "complete")
                        else:
                            registry.update(token, event)
                    except BaseException as error:
                        errors.append(error)
                    finally:
                        updated.set()

                def clock():
                    if threading.current_thread().name == "model-snapshot":
                        return 100.002 if updated.is_set() else 100
                    return 100.001

                with patch.object(MODEL.time, "time", side_effect=clock):
                    threads = [threading.Thread(target=snapshot, name="model-snapshot"),
                               threading.Thread(target=update, name="model-update")]
                    for thread in threads:
                        thread.start()
                    for thread in threads:
                        thread.join(4)
                        self.assertFalse(thread.is_alive())
                if errors:
                    raise errors[0]
                batch = results[0]
                self.assertEqual(batch["observed_at"], 100.002)
                self.assertLessEqual(max(batch["requests"][0][key] for key in
                                         ("started_at", "response_started_at", "last_send_at", "ended_at")), batch["observed_at"])
                observer, _, _ = observer_tests.ObserverTests().model_fixture()
                with patch.object(observer_tests.module.time, "time", return_value=100.003):
                    observer.accept_model_observations(batch, "a" * 64)
                    projection = (Path(__file__).resolve().parents[1] / "architecture/src/projection.js").as_uri()
                    script = (f"import {{project}} from {json.dumps(projection)};"
                              "let data='';for await(const chunk of process.stdin)data+=chunk;"
                              "console.log(JSON.stringify(project(JSON.parse(data),{now:100.003}).edges"
                              ".filter(edge=>edge.ariaLabel.startsWith('model HTTP')).map(edge=>edge.ariaLabel)));")
                    output = subprocess.check_output(["node", "--input-type=module", "-e", script],
                                                     input=json.dumps(observer.snapshot()), text=True)
                self.assertEqual(sorted(json.loads(output)), [] if event == "end" else
                                 ["model HTTP request accepted", "model HTTP response send"])

    def test_concurrent_delayed_streams_and_token_count_keep_actual_ids(self):
        before_headers, during_body = threading.Event(), threading.Event()
        release_headers, release_body = threading.Event(), threading.Event()

        def delay(seconds):
            if seconds == 0.01:
                before_headers.set()
                if not release_headers.wait(3):
                    raise RuntimeError("test header gate timed out")
            elif seconds == 0.02:
                during_body.set()
                if not release_body.wait(3):
                    raise RuntimeError("test body gate timed out")

        with model_server() as server, patch.dict(MODEL.os.environ, {"SYNTHETIC_DELAY_SECONDS": "0.01", "SHOWCASE_PHASE_SECONDS": "0.02"}), patch.object(MODEL.time, "sleep", side_effect=delay):
            results = []
            threads = [threading.Thread(target=lambda: results.append(http_request(server, "/v1/messages", self.body))) for _ in range(2)]
            try:
                for thread in threads:
                    thread.start()
                self.assertTrue(before_headers.wait(2))
                initial = await_snapshot(server, lambda s: len(s["requests"]) == 2)
                self.assertEqual(len({r["request_id"] for r in initial["requests"]}), 2)
                self.assertEqual(len({r["peer_port"] for r in initial["requests"]}), 2)
                self.assertTrue(all(r["response_started_at"] == r["send_generation"] == 0 for r in initial["requests"]))
                release_headers.set()
                self.assertTrue(during_body.wait(2))
                active = await_snapshot(server, lambda s: all(r["send_generation"] >= 2 for r in s["requests"]))
                self.assertTrue(all(r["outcome"] == "open" and r["ended_at"] == 0 and r["last_send_at"] >= r["response_started_at"] > 0 for r in active["requests"]))
                self.assertEqual(http_request(server, "/v1/messages/count_tokens", {"secret": "secret-body-sentinel"}), (200, b'{"input_tokens":1}'))
            finally:
                release_headers.set()
                release_body.set()
                for thread in threads:
                    thread.join(4)
            final = await_snapshot(server, lambda s: len(s["requests"]) == 3 and all(r["ended_at"] > 0 for r in s["requests"]))
            self.assertTrue(final["complete"])
            self.assertEqual(final["source"], "synthetic-model-http-v1")
            self.assertEqual(final["hostname"], socket.gethostname())
            self.assertTrue(all(r["peer_host"] == "127.0.0.1" and r["outcome"] == "complete" for r in final["requests"]))
            messages = {r["response_id"]: r for r in final["requests"] if r["endpoint"] == "messages"}
            self.assertEqual(len(messages), 2)
            for status, raw in results:
                events = [json.loads(line[6:]) for line in raw.decode().splitlines() if line.startswith("data: ")]
                response_id = events[0]["message"]["id"]
                row = messages[response_id]
                self.assertEqual(status, 200)
                self.assertEqual(row["send_generation"], len(events))
                self.assertEqual(raw, MODEL.stream(MODEL.showcase_answer(self.body["messages"], [])[1], "synthetic", tool_only=True, response_id=response_id))
            token = next(r for r in final["requests"] if r["endpoint"] == "count_tokens")
            self.assertIsNone(token["response_id"])
            self.assertEqual(token["send_generation"], 1)
            encoded = json.dumps(final)
            for secret in ("secret-prompt-sentinel", "secret-header-sentinel", "secret-body-sentinel", "Nested Agent", "input_tokens"):
                self.assertNotIn(secret, encoded)
            self.assertEqual(observations(server)["requests"], final["requests"])

    def test_capture_failure_disabled_and_invalid_requests_preserve_response(self):
        for options in ({"observe": False}, {}):
            with self.subTest(options=options), model_server(**options) as server:
                registry = server.observation_registry
                context = patch.object(registry, "begin", side_effect=RuntimeError("secret-failure")) if registry else patch.object(server, "observation_failed", False)
                with context:
                    self.assertEqual(http_request(server, "/v1/messages/count_tokens", {}), (200, b'{"input_tokens":1}'))
                self.assertEqual(http_request(server, "/demo/model-observations")[0], 503)
        with model_server() as server:
            self.assertEqual(http_request(server, "/unknown", {})[0], 422)
            self.assertEqual(http_request(server, "/v1/messages", [])[0], 422)
            self.assertEqual(observations(server)["requests"], [])
            ended = threading.Event()
            end = server.observation_registry.end

            def finish_observation(*args):
                """Expose actual handler cleanup independently of client body completion."""
                try:
                    return end(*args)
                finally:
                    ended.set()

            with patch.object(server.observation_registry, "end", side_effect=finish_observation), patch.object(server.observation_registry, "update", side_effect=RuntimeError("secret-failure")):
                self.assertEqual(http_request(server, "/v1/messages/count_tokens", {}), (200, b'{"input_tokens":1}'))
                self.assertTrue(ended.wait(2), "handler did not finish observation cleanup")
            self.assertEqual(server.observation_registry.active, {})
            self.assertEqual(http_request(server, "/demo/model-observations")[0], 503)

    def test_active_overflow_is_incomplete_until_untracked_requests_finish(self):
        release = threading.Event()
        with model_server(max_active=1, max_completed=1) as server, patch.dict(MODEL.os.environ, {"SYNTHETIC_DELAY_SECONDS": "0.01", "SHOWCASE_PHASE_SECONDS": "0"}), patch.object(MODEL.time, "sleep", side_effect=lambda _: release.wait(3)):
            results = []
            threads = [threading.Thread(target=lambda: results.append(http_request(server, "/v1/messages", self.body))) for _ in range(2)]
            try:
                for thread in threads:
                    thread.start()
                snapshot = await_snapshot(server, lambda s: not s["complete"])
                self.assertEqual(len(snapshot["requests"]), 1)
            finally:
                release.set()
                for thread in threads:
                    thread.join(4)
            final = await_snapshot(server, lambda s: s["complete"] and all(r["ended_at"] for r in s["requests"]))
            self.assertEqual(len(final["requests"]), 1)
            self.assertEqual([r[0] for r in results], [200, 200])
            for _ in range(3):
                self.assertEqual(http_request(server, "/v1/messages/count_tokens", {})[0], 200)
            retained = await_snapshot(server, lambda s: s["complete"] and all(r["ended_at"] for r in s["requests"]))
            self.assertEqual(len(retained["requests"]), 1)

    def test_disconnect_closes_metadata_after_successful_partial_send(self):
        paused, release = threading.Event(), threading.Event()

        def delay(seconds):
            if seconds:
                paused.set()
                release.wait(3)

        with model_server() as server, patch.dict(MODEL.os.environ, {"SYNTHETIC_DELAY_SECONDS": "0", "SHOWCASE_PHASE_SECONDS": "0.02"}), patch.object(MODEL.time, "sleep", side_effect=delay):
            client = socket.create_connection(server.server_address, timeout=3)
            payload = json.dumps(self.body).encode()
            try:
                client.sendall(b"POST /v1/messages HTTP/1.0\r\nContent-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
                self.assertTrue(paused.wait(2))
                self.assertIn(b"HTTP/1.0 200", client.recv(4096))
                active = observations(server)["requests"][0]
                self.assertGreater(active["send_generation"], 1)
                client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            finally:
                client.close()
                release.set()
            final = await_snapshot(server, lambda s: s["requests"][0]["ended_at"] > 0)["requests"][0]
            self.assertEqual(final["outcome"], "disconnected")

    def test_hard_caps_wire_bound_and_instance_identity(self):
        for options in ({"max_active": 65}, {"max_active": 0}, {"max_completed": 129}, {"max_completed": -1}, {"max_active": True}):
            with self.assertRaises(ValueError):
                MODEL.ModelObservations(**options)
        registry = MODEL.ModelObservations()
        for _ in range(128):
            registry.end(registry.begin("messages", ("127.0.0.1", 65535), "msg_" + "a" * 32), "complete")
        for _ in range(64):
            registry.begin("messages", ("127.0.0.1", 65535), "msg_" + "b" * 32)
        data = registry.snapshot()
        self.assertLess(len(data), 64 * 1024)
        self.assertEqual(len(registry.active), 64)
        self.assertEqual(len(registry.completed), 128)
        self.assertEqual(sum(r["outcome"] == "open" for r in json.loads(data)["requests"]), 64)
        self.assertNotEqual(registry.instance_id, MODEL.ModelObservations().instance_id)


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
