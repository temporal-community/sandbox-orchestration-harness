"""Check the HTTP boundary before a native Workflow Stream can be attached."""

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute
from temporalio.service import RPCError, RPCStatusCode

import console


class NativeReadinessTests(unittest.IsolatedAsyncioTestCase):
    """Keep child startup retryable while preserving unrelated failures."""

    async def invoke(self, error=None, run_id: str | None = "child-run"):
        """Call the real route with an admitted job and controlled Temporal response."""
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            identity = str(uuid.uuid4())
            child = "agent-kit-" + identity + "-native"
            folder = output / "jobs" / identity
            folder.mkdir(parents=True)
            (folder / "admission.json").write_text(json.dumps({"fixture": "orders", "created_at": 0}))
            (folder / "consumer.json").write_text("{}")
            state = SimpleNamespace(job_id=identity, owner_workflow_id="agent-kit-" + identity,
                                    owner_run_id="owner-run", agent_workflow_id=child, agent_run_id="")
            handle = Mock()
            handle.describe = AsyncMock(side_effect=error, return_value=SimpleNamespace(run_id=run_id))
            upstream = FastAPI()
            upstream.state.temporal = Mock()
            upstream.state.temporal.get_workflow_handle.return_value = handle
            with patch.dict("os.environ", {"AGENT_KIT_OUTPUT": temporary}), \
                 patch("console.settings", return_value=(None, output / "payloads")), \
                 patch("console.local_payload_storage"), \
                 patch("console.create_agent_kit_app", return_value=upstream), \
                 patch("console.jobs.read_state", return_value=state), \
                 patch("console.WorkflowStreamClient") as stream:
                app = console.create_app()
                route = next(route for route in app.routes if isinstance(route, APIRoute)
                             and route.path == "/demo/native/{session_id}")
                request = Request({"type": "http", "method": "GET", "path": "/demo/native/" + child,
                                   "headers": [], "client": ("127.0.0.1", 1234)})
                result = await route.endpoint(child, request=request, from_offset=0)
                stream.assert_called_once_with(handle, client=upstream.state.temporal)
                return result

    async def test_child_not_created_returns_retryable_503(self):
        with self.assertRaises(HTTPException) as caught:
            await self.invoke(RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b""))
        self.assertEqual(caught.exception.status_code, 503)
        self.assertEqual(caught.exception.headers, {"Retry-After": "1"})
        self.assertIn("retry this admitted session", caught.exception.detail)

    async def test_unrelated_rpc_failure_is_not_disguised_as_startup(self):
        failure = RPCError("permission denied", RPCStatusCode.PERMISSION_DENIED, b"")
        with self.assertRaises(RPCError) as caught:
            await self.invoke(failure)
        self.assertIs(caught.exception, failure)

    async def test_existing_child_uses_actual_described_run(self):
        self.assertIsInstance(await self.invoke(), StreamingResponse)

    async def test_unresolved_run_remains_unavailable(self):
        with self.assertRaises(HTTPException) as caught:
            await self.invoke(run_id=None)
        self.assertEqual(caught.exception.status_code, 503)


if __name__ == "__main__":
    unittest.main()
