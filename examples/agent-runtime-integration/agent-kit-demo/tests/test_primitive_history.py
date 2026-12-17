"""Check payload-free history metadata and the admitted exact-run HTTP boundary."""

import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

from fastapi import FastAPI, HTTPException
from temporalio.api.history.v1 import HistoryEvent

import console
import primitive_history as history
from app import ConsumerState, save


def event(event_id, kind, **attributes):
    return HistoryEvent(event_id=event_id, event_time={"seconds": 100}, **{kind: attributes})


def signal(event_id):
    return event(event_id, "workflow_execution_signaled_event_attributes", signal_name="native-completion",
                 input={"payloads": [{"data": b"private-payload"}]})


class Pages:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.current_page = None
        self.next_page_token = None

    async def fetch_next_page(self):
        self.current_page, more = next(self.pages)
        self.next_page_token = b"more" if more else None


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    async def batch(self, pages, after=0):
        client = MagicMock()
        client.get_workflow_handle.return_value.fetch_history_events.return_value = Pages(pages)
        batch = await history.history_batch(client, "workflow", "exact-run", after)
        client.get_workflow_handle.assert_called_once_with("workflow", run_id="exact-run")
        self.assertEqual(client.get_workflow_handle.return_value.fetch_history_events.call_args.kwargs["page_size"], 256)
        return batch

    async def test_metadata_preserves_activity_association_signal_and_update_without_payload(self):
        scheduled = event(1, "activity_task_scheduled_event_attributes", activity_id="activity",
            activity_type={"name": "claude-agent-sdk-read"}, task_queue={"name": "private-queue"},
            input={"payloads": [{"data": b"private-payload"}]})
        completed = event(2, "activity_task_completed_event_attributes", scheduled_event_id=1,
                          result={"payloads": [{"data": b"private-result"}]})
        update = event(4, "workflow_execution_update_accepted_event_attributes", accepted_request={
            "meta": {"update_id": "update-id"}, "input": {"name": "send_agent_message",
                "args": {"payloads": [{"data": b"private-update"}]}}})
        batch = await self.batch([([scheduled, completed], True), ([signal(3), update], False)], after=1)
        self.assertTrue(batch.caught_up)
        self.assertEqual(batch.next_event_id, 4)
        self.assertEqual([fact.primitive for fact in batch.events], ["Activity", "Signal", "Update"])
        self.assertEqual((batch.events[0].name, batch.events[0].activity_id, batch.events[0].task_queue),
                         ("claude-agent-sdk-read", "activity", "private-queue"))
        self.assertEqual(batch.events[2].update_id, "update-id")
        self.assertNotIn("private-payload", json.dumps(batch.json()))
        self.assertNotIn("private-result", json.dumps(batch.json()))
        self.assertNotIn("private-update", json.dumps(batch.json()))
        self.assertEqual(batch.query_observation, "unavailable-history-does-not-record-queries")

    async def test_fact_batch_cursor_reconnect_and_empty_history_are_explicit(self):
        rows = [signal(index) for index in range(1, 130)]
        first = await self.batch([(rows, False)])
        self.assertFalse(first.caught_up)
        self.assertEqual((first.reason, first.next_event_id, len(first.events)), ("fact-batch-limit", 128, 128))
        second = await self.batch([(rows, False)], after=first.next_event_id)
        self.assertTrue(second.caught_up)
        self.assertEqual([fact.event_id for fact in second.events], [129])
        empty = await self.batch([([], False)])
        self.assertFalse(empty.caught_up)
        self.assertEqual(empty.reason, "empty-history-unavailable")

    async def test_partial_scan_missing_association_gaps_and_future_cursor(self):
        unrelated = event(1, "timer_started_event_attributes")
        with patch.object(history, "MAX_PAGES", 1):
            partial = await self.batch([([unrelated], True)])
        self.assertFalse(partial.caught_up)
        self.assertEqual(partial.reason, "history-scan-limit")
        unknown = await self.batch([([event(1, "activity_task_completed_event_attributes", scheduled_event_id=99)], False)])
        self.assertEqual((unknown.events[0].association, unknown.events[0].name), ("unknown", ""))
        gap = await self.batch([([signal(2)], False)])
        self.assertFalse(gap.caught_up)
        self.assertEqual(gap.reason, "history-event-ID-gap")
        ahead = await self.batch([([signal(1)], False)], after=9)
        self.assertFalse(ahead.caught_up)
        self.assertEqual(ahead.reason, "cursor-ahead-of-history")

    async def test_valid_history_page_can_exceed_requested_page_size(self):
        rows = [event(index, "timer_started_event_attributes") for index in range(1, 735)]
        rows.append(signal(735))
        batch = await self.batch([(rows, False)], after=700)
        self.assertTrue(batch.caught_up)
        self.assertEqual(batch.next_event_id, 735)
        self.assertEqual([fact.event_id for fact in batch.events], [735])
        self.assertNotIn("private-payload", json.dumps(batch.json()))

    async def test_event_budget_limits_processing_inside_one_large_page(self):
        rows = [event(index, "timer_started_event_attributes") for index in range(1, 7)]
        with patch.object(history, "MAX_EVENTS", 4):
            batch = await self.batch([(rows, False)])
        self.assertFalse(batch.caught_up)
        self.assertEqual((batch.reason, batch.next_event_id, batch.events), ("history-scan-limit", 4, ()))

    async def test_workflow_tasks_keep_normal_sticky_queue_and_public_result_identity(self):
        rows = [
            event(1, "workflow_execution_started_event_attributes", task_queue={"name": "agent-kit-go"}),
            event(2, "workflow_task_scheduled_event_attributes", task_queue={"name": "agent-kit-go"}),
            event(3, "workflow_task_started_event_attributes", scheduled_event_id=2, identity="worker"),
            event(4, "workflow_task_completed_event_attributes", scheduled_event_id=2, started_event_id=3, identity="worker"),
            event(5, "workflow_task_scheduled_event_attributes", task_queue={"name": "sticky-worker", "kind": 2}),
            event(6, "workflow_task_started_event_attributes", scheduled_event_id=5, identity="worker"),
            event(7, "workflow_task_failed_event_attributes", scheduled_event_id=5, started_event_id=6, identity="worker"),
            event(8, "workflow_task_timed_out_event_attributes", scheduled_event_id=5, started_event_id=6),
        ]
        batch = await self.batch([(rows, False)], after=2)
        self.assertEqual([fact.phase for fact in batch.events], ["started", "completed", "scheduled", "started", "failed", "timed-out"])
        self.assertTrue(all(fact.task_queue == "agent-kit-go" for fact in batch.events))
        self.assertEqual(batch.events[2].scheduled_task_queue, "sticky-worker")
        self.assertEqual((batch.events[1].started_event_id, batch.events[1].worker_identity), (3, "worker"))
        self.assertEqual(batch.events[-1].worker_identity, "")
        unknown = history.project_event(event(9, "workflow_task_started_event_attributes", scheduled_event_id=99), {})
        self.assertEqual((unknown.association, unknown.task_queue), ("unknown", ""))
        explicit = history.project_event(event(10, "workflow_task_scheduled_event_attributes",
            task_queue={"name": "sticky", "kind": 2, "normal_name": "agent-kit-python"}), {})
        self.assertEqual(explicit.task_queue, "agent-kit-python")
        with self.assertRaisesRegex(ValueError, "observation bound"):
            history.project_event(event(11, "workflow_task_started_event_attributes", identity="x"*257), {})

    async def test_timeout_and_invalid_cursor_do_not_fabricate_success(self):
        client = MagicMock()
        iterator = client.get_workflow_handle.return_value.fetch_history_events.return_value
        iterator.fetch_next_page = AsyncMock(side_effect=TimeoutError("synthetic timeout"))
        with self.assertRaises(TimeoutError):
            await history.history_batch(client, "workflow", "run", 0)
        for run, cursor in (("", 0), ("run", -1), ("run", True)):
            with self.assertRaisesRegex(ValueError, "exact run and nonnegative"):
                await history.history_batch(client, "workflow", run, cursor)


class PrimitiveRouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_admission_binding_before_and_after_history_read(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            upstream = FastAPI()
            upstream.state.temporal = MagicMock()
            with patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}), patch.object(console, "settings", return_value=("local", root)), \
                    patch.object(console, "create_agent_kit_app", return_value=upstream):
                application = console.create_app()
            identity = str(uuid.uuid4())
            child = "agent-kit-" + identity + "-native"
            path = root / "jobs" / identity
            path.mkdir()
            (path / "admission.json").write_text('{}')
            state = ConsumerState(consumer_id="consumer", job_id=identity, owner_workflow_id="agent-kit-" + identity,
                owner_run_id="owner-run", agent_workflow_id=child, agent_run_id="child-run")
            save(path / "consumer.json", state)
            route = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/demo/primitives/{session_id}")
            batch = history.HistoryBatch(child, "child-run", 0, 1, True, "", ())
            with patch.object(console, "history_batch", AsyncMock(return_value=batch)) as read:
                value = await route(child, role="agent", after_event_id=0)
            read.assert_awaited_once_with(upstream.state.temporal, child, "child-run", 0)
            self.assertEqual((value["role"], value["job_id"]), ("agent", identity))
            with patch.object(console, "history_batch", AsyncMock(return_value=batch)) as read:
                await route(child, role="owner", after_event_id=0)
            read.assert_awaited_once_with(upstream.state.temporal, state.owner_workflow_id, "owner-run", 0)
            with self.assertRaises(HTTPException) as unknown:
                await route("foreign", role="agent", after_event_id=0)
            self.assertEqual(unknown.exception.status_code, 404)
            with self.assertRaises(HTTPException) as invalid:
                await route(child, role="arbitrary", after_event_id=0)
            self.assertEqual(invalid.exception.status_code, 422)
            async def changed(*args):
                state.agent_run_id = "replacement-run"
                save(path / "consumer.json", state)
                return batch
            with patch.object(console, "history_batch", side_effect=changed):
                with self.assertRaises(HTTPException) as stale:
                    await route(child, role="agent", after_event_id=0)
            self.assertEqual(stale.exception.status_code, 409)
            with patch.object(console, "history_batch", AsyncMock(side_effect=TimeoutError("outage"))):
                with self.assertRaises(HTTPException) as unavailable:
                    await route(child, role="agent", after_event_id=0)
            self.assertEqual(unavailable.exception.status_code, 503)
            upstream.state.temporal.start_workflow.assert_not_called()
