"""Check stock HTTP stream observations through actual ASGI message boundaries."""

import asyncio
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse

import console
from workflow_stream_observation import (
    ADMISSION_SCOPE, SOURCE, StreamResponse, WorkflowStreamObservationMiddleware,
    WorkflowStreamObservations,
)


def scope(**changes):
    return {"type": "http", "method": "GET", "path": "/api/attach",
            "headers": [], ADMISSION_SCOPE: {"job_id": "job", "workflow_id": "workflow", "run_id": "run"},
            **changes}


def start(status=200, content_type=b"text/event-stream; charset=utf-8"):
    return {"type": "http.response.start", "status": status,
            "headers": [(b"content-type", content_type)]}


def body(value=b"", more=True):
    return {"type": "http.response.body", "body": value, "more_body": more}


async def receive():
    return {"type": "http.disconnect"}


class StreamObservationTests(unittest.IsolatedAsyncioTestCase):
    """Membership follows HTTP delivery and cannot alter the underlying stream."""

    async def test_start_and_body_are_observed_only_after_successful_outer_send(self):
        registry = WorkflowStreamObservations()
        sent = []

        async def send(message):
            rows = registry.snapshot()["subscriptions"]
            if message["type"] == "http.response.start":
                self.assertEqual(rows, [])
            else:
                self.assertEqual(rows[0]["body_generation"], len(sent) - 1)
            sent.append(message)

        async def app(request, incoming, outgoing):
            await outgoing(start())
            row = registry.snapshot()["subscriptions"][0]
            self.assertTrue(row["response_open"])
            self.assertGreater(row["opened_at"], 0)
            self.assertEqual((row["body_generation"], row["last_body_at"]), (0, 0))
            await outgoing(body(b"data: opaque payload\n\n"))
            row = registry.snapshot()["subscriptions"][0]
            self.assertEqual(row["body_generation"], 1)
            self.assertGreaterEqual(row["last_body_at"], row["opened_at"])
            await outgoing(body(b"another arbitrary chunk"))
            self.assertEqual(registry.snapshot()["subscriptions"][0]["body_generation"], 2)

        await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)
        self.assertEqual(registry.snapshot()["subscriptions"], [])

    async def test_empty_body_does_not_count_and_final_body_closes_immediately(self):
        registry = WorkflowStreamObservations()

        async def app(request, incoming, outgoing):
            await outgoing(start())
            await outgoing(body())
            self.assertEqual(registry.snapshot()["subscriptions"][0]["body_generation"], 0)
            self.assertEqual(registry.snapshot()["subscriptions"][0]["last_body_at"], 0)
            await outgoing(body(b"last", more=False))
            self.assertEqual(registry.snapshot()["subscriptions"], [])

        async def send(message):
            pass

        await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)

    async def test_failed_outer_start_or_body_preserves_error_and_cleanup(self):
        for failing_type in ("http.response.start", "http.response.body"):
            with self.subTest(failing_type=failing_type):
                registry = WorkflowStreamObservations()
                failure = OSError("outer send failed")

                async def send(message):
                    if message["type"] == failing_type:
                        if failing_type.endswith("body"):
                            self.assertEqual(registry.snapshot()["subscriptions"][0]["body_generation"], 0)
                        raise failure

                async def app(request, incoming, outgoing):
                    await outgoing(start())
                    await outgoing(body(b"not successfully sent"))

                with self.assertRaises(OSError) as raised:
                    await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)
                self.assertIs(raised.exception, failure)
                self.assertEqual(registry.snapshot()["subscriptions"], [])
                self.assertTrue(registry.snapshot()["complete"])

    async def test_disconnect_closes_before_app_returns_and_does_not_reopen(self):
        registry = WorkflowStreamObservations()

        async def send(message):
            pass

        async def app(request, incoming, outgoing):
            await outgoing(start())
            self.assertEqual((await incoming())["type"], "http.disconnect")
            self.assertEqual(registry.snapshot()["subscriptions"], [])
            await outgoing(body(b"late body"))
            self.assertEqual(registry.snapshot()["subscriptions"], [])

        await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)

    async def test_cancellation_and_app_or_receive_errors_propagate_after_cleanup(self):
        for reason in ("cancel", "app", "receive"):
            with self.subTest(reason=reason):
                registry = WorkflowStreamObservations()
                ready = asyncio.Event()
                failure = RuntimeError("underlying failure")

                async def send(message):
                    pass

                async def incoming():
                    raise failure

                async def app(request, recv, outgoing):
                    await outgoing(start())
                    ready.set()
                    if reason == "cancel":
                        await asyncio.Event().wait()
                    elif reason == "app":
                        raise failure
                    else:
                        await recv()

                task = asyncio.create_task(WorkflowStreamObservationMiddleware(app, registry)(scope(), incoming, send))
                await ready.wait()
                if reason == "cancel":
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                else:
                    with self.assertRaises(RuntimeError) as raised:
                        await task
                    self.assertIs(raised.exception, failure)
                self.assertEqual(registry.snapshot()["subscriptions"], [])

    async def test_optional_bookkeeping_failures_do_not_change_delivery(self):
        for operation in ("opened", "delivered", "closed"):
            with self.subTest(operation=operation):
                registry = WorkflowStreamObservations()
                messages = [start(), body(b"stock bytes"), body(more=False)]
                sent = []

                async def send(message):
                    sent.append(message)

                async def app(request, incoming, outgoing):
                    for message in messages:
                        await outgoing(message)

                with patch.object(registry, operation, side_effect=ValueError("optional failure")):
                    await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)
                self.assertEqual(sent, messages)
                with self.assertRaisesRegex(RuntimeError, "unavailable"):
                    registry.snapshot()

    async def test_unadmitted_bad_responses_and_other_routes_are_ignored(self):
        cases = [(scope(**{ADMISSION_SCOPE: None}), start()),
                 (scope(**{ADMISSION_SCOPE: {"job_id": "job", "workflow_id": "workflow", "run_id": ""}}), start()),
                 (scope(**{ADMISSION_SCOPE: {"job_id": "job", "workflow_id": "x" * 257, "run_id": "run"}}), start()),
                 (scope(**{ADMISSION_SCOPE: {"job_id": "job", "workflow_id": "é" * 129, "run_id": "run"}}), start()),
                 (scope(), start(503)), (scope(), start(content_type=b"application/json")),
                 (scope(), start(content_type=b"text/event-stream-invalid")),
                 (scope(method="POST"), start()), (scope(path="/demo/native/workflow"), start()),
                 (scope(path="/api/attach/"), start())]
        for request, response in cases:
            with self.subTest(request=request, response=response):
                registry = WorkflowStreamObservations()

                async def send(message):
                    pass

                async def app(request, incoming, outgoing):
                    await outgoing(response)
                    await outgoing(body(b"opaque"))
                    self.assertEqual(registry.snapshot()["subscriptions"], [])

                await WorkflowStreamObservationMiddleware(app, registry)(request, receive, send)

    async def test_generation_bound_preserves_stock_delivery_and_marks_unavailable(self):
        registry = WorkflowStreamObservations()
        messages = [start(), body(b"stock bytes"), body(more=False)]
        sent = []

        async def send(message):
            sent.append(message)

        async def app(request, incoming, outgoing):
            await outgoing(messages[0])
            row = next(iter(registry.active.values()))
            row.body_generation = 2**53 - 1
            await outgoing(messages[1])
            self.assertEqual(row.body_generation, 2**53 - 1)
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                registry.snapshot()
            await outgoing(messages[2])

        await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)
        self.assertEqual(sent, messages)
        self.assertEqual(registry.active, {})

    async def test_overflow_is_incomplete_until_excess_response_exits(self):
        registry = WorkflowStreamObservations()
        release = asyncio.Event()
        overflow_open = asyncio.Event()
        for number in range(128):
            row = StreamResponse(str(number), "job", "workflow", "run", 1)
            self.assertTrue(registry.opened(row))

        async def app(request, incoming, outgoing):
            await outgoing(start())
            overflow_open.set()
            await release.wait()

        async def send(message):
            pass

        task = asyncio.create_task(WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send))
        await overflow_open.wait()
        value = registry.snapshot()
        self.assertEqual(len(value["subscriptions"]), 128)
        self.assertFalse(value["complete"])
        release.set()
        await task
        self.assertTrue(registry.snapshot()["complete"])
        self.assertEqual(registry.overflow, 0)

    async def test_snapshot_contains_only_bounded_identity_and_body_metadata(self):
        registry = WorkflowStreamObservations()
        other = WorkflowStreamObservations()
        self.assertNotEqual(registry.instance_id, other.instance_id)
        uuid.UUID(registry.instance_id)
        self.assertLessEqual(len(registry.hostname), 253)

        async def send(message):
            pass

        async def app(request, incoming, outgoing):
            await outgoing(start())
            await outgoing(body(b"data: SECRET_PAYLOAD\n\n"))
            value = registry.snapshot()
            self.assertEqual(value["source"], SOURCE)
            self.assertEqual(set(value), {"source", "instance_id", "hostname", "observed_at", "complete", "subscriptions"})
            row = value["subscriptions"][0]
            self.assertEqual(set(row), {"subscription_id", "job_id", "workflow_id", "run_id", "response_open",
                                        "opened_at", "body_generation", "last_body_at"})
            self.assertNotIn("SECRET_PAYLOAD", json.dumps(value))
            self.assertNotIn("SECRET_PAYLOAD", repr(vars(next(iter(registry.active.values())))))

        await WorkflowStreamObservationMiddleware(app, registry)(scope(), receive, send)


class ConsoleStreamObservationTests(unittest.IsolatedAsyncioTestCase):
    """The actual admission middleware supplies the persisted relationship."""

    async def test_stock_route_admission_and_metadata_endpoint(self):
        for known_run in (True, False):
            with self.subTest(known_run=known_run), tempfile.TemporaryDirectory() as raw:
                root = Path(raw)
                identity = str(uuid.uuid4())
                child = "agent-kit-" + identity + "-native"
                path = root / "jobs" / identity
                path.mkdir(parents=True)
                (path / "admission.json").write_text("{}")
                (path / "consumer.json").write_text("{}")
                state = SimpleNamespace(job_id=identity, owner_workflow_id="agent-kit-" + identity,
                    owner_run_id="owner-run", agent_workflow_id=child, agent_run_id="admitted-run" if known_run else None)
                upstream = FastAPI()
                upstream.state.temporal = MagicMock()
                release, sent_body = asyncio.Event(), asyncio.Event()
                captured = []

                @upstream.get("/api/attach")
                async def attach(request: Request):
                    captured.append(request.scope.get(ADMISSION_SCOPE))

                    async def records():
                        yield b"data: SECRET_PAYLOAD\n\n"
                        await release.wait()

                    return StreamingResponse(records(), media_type="text/event-stream")

                with patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}), \
                        patch.object(console, "settings", return_value=("local", root)), \
                        patch.object(console, "create_agent_kit_app", return_value=upstream), \
                        patch.object(console.jobs, "read_state", return_value=state):
                    application = console.create_app()
                    request = scope(query_string=("session_id=" + child).encode(),
                        http_version="1.1", scheme="http", server=("test", 80), client=("127.0.0.1", 1234),
                        asgi={"version": "3.0", "spec_version": "2.4"})
                    request.pop(ADMISSION_SCOPE)

                    async def incoming():
                        await asyncio.Event().wait()

                    async def send(message):
                        if message["type"] == "http.response.body" and message.get("body"):
                            sent_body.set()

                    task = asyncio.create_task(application(request, incoming, send))
                    try:
                        await asyncio.wait_for(sent_body.wait(), 2)
                        endpoint = next(route.endpoint for route in application.routes
                            if getattr(route, "path", None) == "/demo/workflow-stream-observations")
                        response = await endpoint()
                        self.assertEqual(response.headers["cache-control"], "no-store")
                        rows = json.loads(response.body)["subscriptions"]
                        if known_run:
                            self.assertEqual(captured, [{"job_id": identity, "workflow_id": child, "run_id": "admitted-run"}])
                            self.assertEqual(len(rows), 1)
                            self.assertEqual((rows[0]["job_id"], rows[0]["workflow_id"], rows[0]["run_id"]),
                                             (identity, child, "admitted-run"))
                            self.assertEqual(rows[0]["body_generation"], 1)
                        else:
                            self.assertEqual(captured, [None])
                            self.assertEqual(rows, [])
                        upstream.state.temporal.get_workflow_handle.assert_not_called()
                        application.state.workflow_stream_observations.available = False
                        with self.assertRaises(HTTPException) as raised:
                            await endpoint()
                        self.assertEqual(raised.exception.status_code, 503)
                    finally:
                        release.set()
                        await task
                    self.assertEqual(application.state.workflow_stream_observations.active, {})


if __name__ == "__main__":
    unittest.main()
