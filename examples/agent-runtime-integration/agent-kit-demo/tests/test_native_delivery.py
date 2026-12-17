"""Check the public versioned HTTP replay boundary and terminal proof."""

import asyncio
import base64
from dataclasses import asdict, replace
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
import unittest

from temporalio.client import WorkflowExecutionStatus
from temporalio.api.common.v1 import Payload
from temporalio.contrib.workflow_streams import PublishInput
from temporalio.converter import DataConverter

from native_capture import CaptureService, CaptureStore, capture_path
from native_observer import NativeRecord
from test_browser_readiness import BrowserReadinessTests
import console

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
from claude_terminal.transcript import Transcript


class NativeProxyTests(unittest.TestCase):
    """Check exact admission and proxying without direct archive file access."""

    setUp = BrowserReadinessTests.setUp

    def test_exact_admission_and_rejected_requests(self):
        route = "/demo/native-admission/" + self.child
        self.assertEqual(self.client.get(route, params={"run_id": "child-run"}).json(),
                         {"job_id": self.identity, "workflow_id": self.child, "run_id": "child-run"})
        self.assertEqual(self.client.get(route, params={"run_id": "wrong"}).status_code, 409)
        self.description.run_id = "wrong"
        self.assertEqual(self.client.get(route, params={"run_id": "child-run"}).status_code, 409)
        self.assertEqual(self.client.get("/demo/native/" + self.child).status_code, 409)
        self.assertEqual(self.client.get("/demo/native/unknown").status_code, 404)
        self.assertEqual(self.client.get("/demo/native/" + self.child, params={"source": "wrong"}).status_code, 400)
        self.assertEqual(self.client.get("/demo/native-subscriptions").json()["subscriptions"], [])

    def test_proxy_preserves_lines_and_exact_cursor(self):
        lines = ['{"source":"capture-v1","offset":17,"record":{"message_json":"hello"}}',
                 '{"state":"source-ended","next_offset":18}']
        response = Mock()
        async def content():
            for line in lines:
                yield line
        response.aiter_lines = content
        stream = AsyncMock()
        stream.__aenter__.return_value = response
        transport = Mock()
        transport.stream.return_value = stream
        context = AsyncMock()
        context.__aenter__.return_value = transport
        with patch("console.httpx.AsyncClient", return_value=context):
            result = self.client.get("/demo/native/" + self.child, params={"source": "capture-v1", "from_offset": 17})
        self.assertEqual(result.text, "\n".join(lines) + "\n")
        self.assertEqual(transport.stream.call_args.kwargs["params"],
                         {"source": "capture-v1", "run_id": "child-run", "from_offset": 17})
        self.assertIn("http://terminal:8002/demo/native/", transport.stream.call_args.args[1])
        stream.__aexit__.assert_awaited_once()

    def test_unavailable_proxy_is_incomplete(self):
        with patch("console.httpx.AsyncClient", side_effect=OSError("receiver unavailable")):
            result = self.client.get("/demo/native/" + self.child, params={"source": "capture-v1"})
        self.assertEqual(json.loads(result.text)["state"], "incomplete")

    def test_legacy_global_cursor_requires_remote_gap_free_mirror_proof(self):
        def source(count):
            stream = Mock()
            async def records(*args, **kwargs):
                for index in range(count):
                    yield SimpleNamespace(offset=17 + index * 2,
                        data=NativeRecord("output", self.child, "child-run", "connection", index + 1, "null", '{"type":"future"}'))
            stream.subscribe.side_effect = records
            return stream
        for mirror, gap, count, expected in (("caught-up", False, 2, "source-ended"),
                ("undeliverable", False, 187, "incomplete"), ("pending", False, 0, "incomplete"),
                ("disabled", False, 0, "incomplete"), ("caught-up", True, 0, "incomplete")):
            stream = source(count)
            status = {"capture_state": "sealed", "gap": gap, "mirror_state": mirror}
            with self.subTest(mirror=mirror, gap=gap), patch("console.WorkflowStreamClient", return_value=stream), patch("console.terminal_capture_status", AsyncMock(return_value=status)):
                response = self.client.get("/demo/native/" + self.child, params={"from_offset": 17})
            rows = [json.loads(line) for line in response.text.splitlines()]
            self.assertEqual(rows[-1]["state"], expected)
            self.assertEqual(len([row for row in rows if "record" in row]), count)
            if count:
                self.assertEqual(rows[0]["offset"], 17)
            stream.subscribe.assert_called_once_with("native_claude_records_v1", from_offset=17, result_type=NativeRecord)


class NativeSubscriptionLifecycleTests(unittest.IsolatedAsyncioTestCase):
    """Exercise outer sends and cleanup without creating another receive loop."""

    def scope(self, headers=()):
        return {"type": "http", "method": "GET", "path": "/demo/native/workflow",
                "headers": list(headers), "client": ("172.20.0.9", 1234)}

    async def test_record_byte_boundaries_follow_outer_sends_and_ignore_status(self):
        registry = console.NativeSubscriptions()
        delivery = console.NativeDelivery("job", "workflow", "run", "capture-v1")
        sent = []

        async def app(scope, receive, send):
            scope["native_delivery"] = delivery
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"application/x-ndjson")]})
            self.assertEqual(len(registry.active), 1)
            status = delivery.frame('{"state":"capture-status"}\n').encode()
            native = delivery.frame('{"record":{"text":"é"}}\n', native=True).encode()
            await send({"type": "http.response.body", "body": status + native[:-1], "more_body": True})
            self.assertEqual(delivery.generation, 0)
            await send({"type": "http.response.body", "body": native[-1:], "more_body": True})
            self.assertEqual(delivery.generation, 1)
            await send({"type": "http.response.body", "body": delivery.frame('{"state":"capture-status"}\n').encode(), "more_body": True})
            self.assertEqual(delivery.generation, 1)
            self.assertEqual(registry.snapshot()["subscriptions"][0]["peer_host"], "172.20.0.9")
            self.assertEqual((await receive())["type"], "http.disconnect")
            self.assertEqual(registry.snapshot()["subscriptions"], [])
            await send({"type": "http.response.body", "body": delivery.frame('{}\n', native=True).encode(), "more_body": False})
            self.assertEqual(delivery.generation, 1)

        async def receive():
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                self.assertFalse(registry.active)
            sent.append(message)

        await console.NativeSubscriptionMiddleware(app, registry)(self.scope(), receive, send)
        self.assertEqual(b"".join(message.get("body", b"") for message in sent),
                         '{"state":"capture-status"}\n{"record":{"text":"é"}}\n{"state":"capture-status"}\n{}\n'.encode())

    async def test_final_exit_error_and_cancellation_close_only_their_request(self):
        for failure in (None, OSError("send failed"), asyncio.CancelledError()):
            registry = console.NativeSubscriptions()
            delivery = console.NativeDelivery("job", "workflow", "run", "capture-v1")

            async def app(scope, receive, send):
                scope["native_delivery"] = delivery
                await send({"type": "http.response.start", "status": 200,
                            "headers": [(b"content-type", b"application/x-ndjson")]})
                await send({"type": "http.response.body", "body": delivery.frame('{}\n', native=True).encode(), "more_body": True})

            async def send(message):
                if failure is not None and message["type"] == "http.response.body":
                    raise failure

            async def receive():
                raise AssertionError("observer must not create another receive loop")

            call = console.NativeSubscriptionMiddleware(app, registry)(self.scope(), receive, send)
            if failure is None:
                await call
                self.assertEqual(delivery.generation, 1)
            else:
                with self.assertRaises(type(failure)):
                    await call
                self.assertEqual(delivery.generation, 0)
            self.assertFalse(registry.active)

    async def test_two_subscribers_and_optional_observation_failure_preserve_delivery(self):
        registry = console.NativeSubscriptions()
        opened = [asyncio.Event(), asyncio.Event()]
        close = [asyncio.Event(), asyncio.Event()]

        async def app(scope, receive, send):
            index = scope["index"]
            scope["native_delivery"] = console.NativeDelivery("job", "workflow", "run", "capture-v1")
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"application/x-ndjson")]})
            opened[index].set()
            await close[index].wait()
            await send({"type": "http.response.body", "body": b"", "more_body": False})

        async def send(message):
            pass

        async def receive():
            return {"type": "http.disconnect"}

        middleware = console.NativeSubscriptionMiddleware(app, registry)
        tasks = [asyncio.create_task(middleware({**self.scope(), "index": index}, receive, send)) for index in (0, 1)]
        await asyncio.gather(*(event.wait() for event in opened))
        ids = set(registry.active)
        self.assertEqual(len(ids), 2)
        close[0].set(); await tasks[0]
        self.assertEqual(len(registry.active), 1)
        self.assertTrue(set(registry.active) < ids)
        close[1].set(); await tasks[1]
        self.assertFalse(registry.active)
        with patch.object(registry, "opened", side_effect=RuntimeError("optional observation unavailable")):
            await middleware({**self.scope(), "index": 0}, receive, send)

    def test_registry_and_request_bounds_degrade_metadata_not_native_bytes(self):
        registry = console.NativeSubscriptions()
        deliveries = [console.NativeDelivery("job", "workflow", "run", "capture-v1") for _ in range(129)]
        self.assertTrue(all(registry.opened(row) for row in deliveries[:128]))
        self.assertFalse(registry.opened(deliveries[-1]))
        self.assertFalse(registry.snapshot()["complete"])
        registry.closed(deliveries[-1].identity, True)
        self.assertTrue(registry.snapshot()["complete"])
        row = deliveries[0]
        self.assertEqual([row.frame('é\n', native=True) for _ in range(129)], ['é\n'] * 129)
        self.assertFalse(row.activity_available)
        self.assertFalse(row.ends)
        row.delivered(row.produced_bytes)
        self.assertEqual(row.generation, 0)
        self.assertFalse(registry.snapshot()["complete"])
        registry.closed(row.identity, False)
        self.assertTrue(registry.snapshot()["complete"])


class RequiredMirrorDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_required_retry_publications_replay_as_one_legacy_observation(self):
        """A retried required Signal retains one observation in the HTTP outbox."""
        with tempfile.TemporaryDirectory() as directory:
            service = CaptureService(Path(directory) / "capture", "required")
            handle = Mock()
            handle.id = "workflow"
            handle.describe = AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.RUNNING))
            publications: list[PublishInput] = []

            async def signal(name, batch):
                publications.append(batch)

            handle.signal = AsyncMock(side_effect=signal)
            client = Mock()
            client.get_workflow_handle.return_value = handle
            client.data_converter = DataConverter.default
            message = {"type": "assistant", "message": {"id": "message-1",
                       "content": [{"type": "text", "text": "same text"}]}}
            original = NativeRecord("output", "workflow", "run", "connection", 1,
                                    "null", json.dumps(message))
            service.client = client
            await service.capture(original)
            await service.publish(original)
            self.assertEqual(len(publications), 2)
            self.assertEqual(len({batch.publisher_id for batch in publications}), 2)
            self.assertEqual(len(service.store.entries), 1)
            self.assertEqual(service.store.entries[0]["record"], asdict(original))
            self.assertEqual(service.store.entries[0]["mirror_state"], "accepted")
            self.assertEqual(service.store.status("workflow", "run")["mirror_state"], "caught-up")

            rows = []
            for offset, batch in zip((17, 19), publications):
                self.assertEqual(len(batch.items), 1)
                # PublishEntry documents base64(Payload.SerializeToString()).
                # Decode the real SDK-produced wire bytes, without substituting a record.
                payload = Payload.FromString(base64.b64decode(batch.items[0].data))
                decoded = DataConverter.default.payload_converter.from_payloads([payload], [NativeRecord])[0]
                self.assertEqual(decoded, original)
                rows.append({"offset": offset, "record": asdict(decoded)})
            live = Transcript()
            for row in rows:
                live.accept(row)
            self.assertEqual(list(live.records), [17, 19])
            self.assertEqual(len(live.blocks), 1)
            self.assertEqual(json.loads(live.protocol_json()), rows)

            saved = Path(directory) / "legacy.jsonl"
            saved.write_bytes(b"".join((json.dumps(row) + "\n").encode() for row in rows))
            replay = Transcript()
            with saved.open("rb") as stream:
                for line in stream:
                    replay.accept(json.loads(line))
            self.assertEqual(replay.records, live.records)
            self.assertEqual(max(replay.records) + 1, 20)
            message["message"]["id"] = "message-2"
            distinct = replace(original, sequence=2, message_json=json.dumps(message))
            replay.accept({"offset": 23, "record": asdict(distinct)})
            self.assertEqual(list(replay.records), [17, 19, 23])
            self.assertEqual(len(replay.blocks), 2)
            self.assertEqual(max(replay.records) + 1, 24)
            with self.assertRaisesRegex(ValueError, "conflicting native observation replay"):
                replay.accept({"offset": 25, "record": asdict(replace(original, message_json='{"type":"future"}'))})
            with self.assertRaisesRegex(ValueError, "native observation sequence is incomplete"):
                replay.accept({"offset": 26, "record": asdict(replace(distinct, sequence=4))})
            self.assertEqual(list(replay.records), [17, 19, 23])
