"""Check exact owner closure observation without periodic status reads."""

import asyncio
import json
from unittest.mock import AsyncMock
import unittest

from temporalio.client import WorkflowExecutionStatus

import console
from test_browser_readiness import BrowserReadinessTests


class AdmissionEventsTests(unittest.TestCase):
    """Exercise the shipped SSE iterator with the real admission fixture."""

    setUp = BrowserReadinessTests.setUp

    def test_exact_owner_result_wakes_feed_and_disconnect_joins_watchers(self):
        async def exercise():
            upstream = console.create_agent_kit_app.return_value
            handle = upstream.state.temporal.get_workflow_handle.return_value
            completed = asyncio.Event()
            async def result(**kwargs):
                await completed.wait()
            handle.result = AsyncMock(side_effect=result)
            endpoint = next(route.endpoint for route in self.client.app.routes
                            if getattr(route, "path", None) == "/demo/admissions/events")
            response = await endpoint()
            iterator = response.body_iterator
            initial = await anext(iterator)
            self.assertIn('"closed": false', initial)
            self.assertEqual(handle.describe.await_count, 1)
            waiting = asyncio.create_task(anext(iterator))
            await asyncio.sleep(0)
            self.assertEqual(handle.describe.await_count, 1)
            self.description.status = WorkflowExecutionStatus.COMPLETED
            completed.set()
            final = await asyncio.wait_for(waiting, 2)
            value = json.loads(final.split("data: ", 1)[1])
            self.assertTrue(value["sessions"][0]["closed"])
            handle.result.assert_awaited_once_with(follow_runs=False)
            self.assertEqual(handle.describe.await_count, 2)
            await iterator.aclose()
            handle.cancel.assert_not_called()
        asyncio.run(exercise())
