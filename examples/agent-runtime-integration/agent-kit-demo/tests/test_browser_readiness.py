"""Check fresh stock browser observation independently from opener dispatch."""

from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.testclient import TestClient
from temporalio.client import WorkflowExecutionStatus

import console


class BrowserReadinessTests(unittest.TestCase):
    """Bind successful stock JavaScript requests to a fresh launch and exact run."""

    def setUp(self):
        self.contexts = ExitStack()
        self.addCleanup(self.contexts.close)
        temporary = self.contexts.enter_context(tempfile.TemporaryDirectory())
        self.output = Path(temporary)
        self.identity = str(uuid.uuid4())
        self.child = "agent-kit-" + self.identity + "-native"
        self.token = str(uuid.uuid4())
        self.page = "/?s=" + self.child + "&demo_launch=" + self.token
        self.referrer = "http://testserver" + self.page
        folder = self.output / "jobs" / self.identity
        folder.mkdir(parents=True)
        (folder / "admission.json").write_text(json.dumps({"fixture": "orders", "created_at": 0}))
        (folder / "consumer.json").write_text("{}")
        state = SimpleNamespace(job_id=self.identity, owner_workflow_id="agent-kit-" + self.identity,
                                owner_run_id="owner-run", agent_workflow_id=self.child, agent_run_id="child-run")
        self.description = SimpleNamespace(run_id="child-run", status=WorkflowExecutionStatus.RUNNING)
        handle = Mock()
        handle.describe = AsyncMock(return_value=self.description)
        upstream = FastAPI()
        upstream.state.temporal = Mock()
        upstream.state.temporal.get_workflow_handle.return_value = handle

        @upstream.get("/")
        async def page():
            return HTMLResponse("<html><body>Stock assets placeholder</body></html>")

        @upstream.get("/api/attach")
        async def attach(fail: bool = False):
            if fail:
                return JSONResponse({"detail": "stream unavailable"}, status_code=500)
            return StreamingResponse(iter(["data: {}\n\n"]), media_type="text/event-stream")

        for context in (patch.dict("os.environ", {"AGENT_KIT_OUTPUT": temporary}),
                        patch("console.settings", return_value=(None, self.output / "payloads")),
                        patch("console.local_payload_storage"),
                        patch("console.create_agent_kit_app", return_value=upstream),
                        patch("console.jobs.read_state", return_value=state)):
            self.contexts.enter_context(context)
        self.client = self.contexts.enter_context(TestClient(console.create_app()))

    def ready(self, token=None):
        """Read only the observation route for this admitted child."""
        return self.client.get("/demo/browser-ready/" + self.child,
                               params={"launch_id": token or self.token}).json()

    def test_page_and_running_status_are_not_stream_attachment(self):
        self.assertFalse(self.ready()["ready"])
        response = self.client.get(self.page)
        self.assertEqual(response.headers["referrer-policy"], "same-origin")
        self.client.get("/api/workflow-status/" + self.child, headers={"referer": self.referrer})
        self.assertFalse(self.ready()["ready"])

    def test_successful_stock_sse_binds_fresh_launch_and_actual_run(self):
        self.client.get(self.page)
        response = self.client.get("/api/attach", params={"session_id": self.child},
                                   headers={"referer": self.referrer})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.ready(), {"session_id": self.child, "launch_id": self.token,
                                       "ready": True, "run_id": "child-run", "mode": "stream-attached"})
        self.assertFalse(self.ready(str(uuid.uuid4()))["ready"])

    def test_foreign_origin_nonce_and_child_do_not_acknowledge(self):
        self.client.get(self.page)
        referrers = (self.referrer.replace("testserver", "elsewhere"),
                     self.referrer.replace(self.token, str(uuid.uuid4())),
                     self.referrer.replace(self.child, "another-child"), "")
        for referrer in referrers:
            with self.subTest(referrer=referrer):
                self.client.get("/api/attach", params={"session_id": self.child},
                                headers={"referer": referrer})
                self.assertFalse(self.ready()["ready"])

    def test_failed_sse_and_missing_run_do_not_acknowledge(self):
        self.client.get(self.page)
        response = self.client.get("/api/attach", params={"session_id": self.child, "fail": "true"},
                                   headers={"referer": self.referrer})
        self.assertEqual(response.status_code, 500)
        self.assertFalse(self.ready()["ready"])
        self.description.run_id = None
        self.client.get("/api/attach", params={"session_id": self.child}, headers={"referer": self.referrer})
        self.assertFalse(self.ready()["ready"])

    def test_closed_page_is_labeled_separately_and_does_not_downgrade_stream(self):
        self.description.status = WorkflowExecutionStatus.COMPLETED
        self.client.get(self.page)
        self.client.get("/api/workflow-status/" + self.child, headers={"referer": self.referrer})
        self.assertEqual(self.ready()["mode"], "closed-page-observed")
        self.client.get("/api/attach", params={"session_id": self.child}, headers={"referer": self.referrer})
        self.client.get("/api/workflow-status/" + self.child, headers={"referer": self.referrer})
        self.assertEqual(self.ready()["mode"], "stream-attached")

    def test_unknown_admission_and_invalid_launch_are_rejected(self):
        self.assertEqual(self.client.get("/?s=unknown&demo_launch=" + self.token).status_code, 400)
        self.assertEqual(self.client.get("/?s=" + self.child + "&demo_launch=invalid").status_code, 400)
        self.assertEqual(self.client.get("/demo/browser-ready/unknown", params={"launch_id": self.token}).status_code, 404)
        self.assertEqual(self.client.get("/demo/browser-ready/" + self.child,
                                         params={"launch_id": "invalid"}).status_code, 422)

    def test_expired_browser_observation_is_not_ready(self):
        self.client.get(self.page)
        self.client.get("/api/attach", params={"session_id": self.child}, headers={"referer": self.referrer})
        self.assertTrue(self.ready()["ready"])
        with patch("console.time", SimpleNamespace(monotonic=lambda: time.monotonic() + 181)):
            self.assertFalse(self.ready()["ready"])


if __name__ == "__main__":
    unittest.main()
