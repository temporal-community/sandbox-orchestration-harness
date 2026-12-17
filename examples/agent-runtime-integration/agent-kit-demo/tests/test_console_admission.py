"""Check recovery and explicit refusal for incomplete durable admissions."""

import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

from fastapi import FastAPI, HTTPException, Request
from temporalio.client import WorkflowExecutionStatus

import console
from app import read_state


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    """A lost consumer file cannot remove admitted owner intent from drain."""

    async def test_native_response_rechecks_admission_after_describe(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            identity = str(uuid.uuid4())
            child = "agent-kit-" + identity + "-native"
            path = root / "jobs" / identity
            path.mkdir(parents=True)
            (path / "admission.json").write_text('{}')
            (path / "consumer.json").write_text('{}')
            state = SimpleNamespace(job_id=identity, owner_workflow_id="agent-kit-" + identity,
                owner_run_id="owner-run", agent_workflow_id=child, agent_run_id="child-run")
            changed = SimpleNamespace(**{**vars(state), "agent_run_id": "replacement-run"})
            upstream = FastAPI()
            upstream.state.temporal = MagicMock()
            upstream.state.temporal.get_workflow_handle.return_value.describe = AsyncMock(
                return_value=SimpleNamespace(run_id="child-run"))
            with patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}), patch.object(console, "settings", return_value=("local", root)), \
                    patch.object(console, "create_agent_kit_app", return_value=upstream), \
                    patch.object(console.jobs, "read_state", side_effect=[state, changed]):
                application = console.create_app()
                endpoint = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/demo/native/{session_id}")
                request = Request({"type": "http", "method": "GET", "path": "/demo/native/" + child, "headers": []})
                with self.assertRaises(HTTPException) as raised:
                    await endpoint(child, request, 0, "capture-v1")
                self.assertEqual((raised.exception.status_code, raised.exception.detail),
                                 (409, "admitted native identity changed during observation"))
                self.assertNotIn("native_delivery", request.scope)
                self.assertFalse(application.state.native_subscriptions.active)
                upstream.state.temporal.start_workflow.assert_not_called()

    async def test_missing_consumer_recovers_exact_owner(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            upstream = FastAPI()
            upstream.state.temporal = MagicMock()
            handle = upstream.state.temporal.get_workflow_handle.return_value
            handle.describe = AsyncMock(return_value=SimpleNamespace(run_id="owner-run", status=WorkflowExecutionStatus.RUNNING))
            with patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}), patch.object(console, "settings", return_value=("local", root)), \
                    patch.object(console, "create_agent_kit_app", return_value=upstream):
                application = console.create_app()
                identity = str(uuid.uuid4())
                path = root / "jobs" / identity
                path.mkdir()
                (path / "admission.json").write_text(json.dumps({"fixture": "orders", "created_at": 1}))
                listing = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/api/sessions" and "GET" in route.methods)
                value = await listing()
                self.assertEqual(value["sessions"][0]["job_id"], identity)
                state = read_state(path / "consumer.json")
                self.assertEqual((state.owner_workflow_id, state.owner_run_id), ("agent-kit-" + identity, "owner-run"))
                upstream.state.temporal.start_workflow.assert_not_called()

    async def test_persistent_state_failure_refuses_drain(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            upstream = FastAPI()
            upstream.state.temporal = MagicMock()
            upstream.state.temporal.get_workflow_handle.return_value.describe = AsyncMock(return_value=SimpleNamespace(run_id="owner-run"))
            with patch.dict(os.environ, {"AGENT_KIT_OUTPUT": raw}), patch.object(console, "settings", return_value=("local", root)), \
                    patch.object(console, "create_agent_kit_app", return_value=upstream):
                application = console.create_app()
                identity = str(uuid.uuid4())
                path = root / "jobs" / identity
                path.mkdir()
                (path / "admission.json").write_text(json.dumps({"fixture": "orders", "created_at": 1}))
                drain = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/demo/drain")
                with patch("app.save", side_effect=OSError("persistent synthetic write failure")):
                    with self.assertRaises(HTTPException) as raised:
                        await drain()
                self.assertEqual(raised.exception.status_code, 503)
                self.assertEqual(raised.exception.detail["unresolved"][0]["admission"], identity)
                self.assertIn("persistent synthetic write failure", raised.exception.detail["unresolved"][0]["error"])
                self.assertTrue((root / "draining").exists())


if __name__ == "__main__":
    unittest.main()
