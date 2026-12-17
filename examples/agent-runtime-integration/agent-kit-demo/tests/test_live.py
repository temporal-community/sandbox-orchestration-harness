"""Exercise actual local Temporal, Docker, native skills and supported event consumers."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import time
import unittest
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import FastAPI
from temporalio.client import WorkflowFailureError, WorkflowExecutionStatus
from temporalio.worker import Replayer, Worker
from temporalio.contrib.pydantic import PydanticPayloadConverter
from temporal_agent_kit.agent_client import AgentClient

from app import attach, read_state, save
from connector import Binding, control
from native_workflow import PortableSkillAgent
from runtime import connect
from support import prepared
import console

ROOT = Path(__file__).resolve().parents[1]


def docker(*args: str) -> str:
    """Run a bounded fixture command against the selected local socket."""
    return subprocess.check_output(["docker", "--host", "unix:///var/run/docker.sock", *args], text=True, stderr=subprocess.STDOUT, timeout=30).strip()


@unittest.skipUnless(os.environ.get("AGENT_KIT_LIVE") == "1", "run tests/qualify.py for real native checks")
class LiveTests(unittest.IsolatedAsyncioTestCase):
    """Let the real Go owner manage every native job container."""

    async def asyncSetUp(self) -> None:
        """Allocate only synthetic fixture services and retain all job evidence."""
        self.root = Path(os.environ["AGENT_KIT_PROOF"]) / uuid.uuid4().hex
        self.root.mkdir()
        self.runtime = json.loads((ROOT / ".build/runtime.json").read_text())
        self.network = "agent-kit-test-" + uuid.uuid4().hex[:12]
        docker("network", "create", "--internal", self.network)
        self.model = docker("run", "-d", "--read-only", "--network", self.network, "--network-alias", "model",
                            "--memory", "128m", "--pids-limit", "32", "--mount", f"type=bind,src={ROOT / 'tests'},dst=/fixtures,readonly",
                            "--entrypoint", "/opt/native-demo/venv/bin/python", self.runtime["image"], "/fixtures/model.py")
        self.client = await connect()
        self.assertIs(self.client.data_converter.payload_converter_class, PydanticPayloadConverter)
        self.assertIsNotNone(self.client.data_converter.external_storage)
        self.handle = None
        self.container = ""
        self.state_path = self.root / "consumer.json"
        self.job = None

    async def asyncTearDown(self) -> None:
        """Retain fixture logs and contain only this test's exact resources."""
        if self.handle:
            description = await self.handle.describe()
            if description.status == WorkflowExecutionStatus.RUNNING:
                await self.handle.cancel()
                try:
                    await asyncio.wait_for(self.handle.result(), 150)
                except (WorkflowFailureError, TimeoutError):
                    pass
        (self.root / "model.log").write_text(docker("logs", self.model))
        if self.container and docker("ps", "-aq", "--filter", "id=" + self.container):
            docker("rm", "-f", self.container)
            self.fail("owner left native compute; fixture containment was required")
        docker("rm", "-f", self.model)
        docker("network", "rm", self.network)

    async def launch(self, fixture: str = "orders", **changes) -> None:
        """Use the documented prepare and start interfaces with a real typed submission."""
        self.job = prepared(self.root, fixture, **changes)
        process = await asyncio.create_subprocess_exec(sys.executable, str(ROOT / "app.py"), "start",
            "--prepared", str(Path(self.job["job_root"]) / "run.json"), "--state", str(self.state_path),
            "--image", self.runtime["image"], "--package", self.runtime["package"], "--network", self.network,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(process.communicate(), 90)
        (self.root / "start.log").write_bytes(stdout + stderr)
        self.assertEqual(process.returncode, 0, stderr.decode()[-6000:])
        self.state = read_state(self.state_path)
        self.handle = self.client.get_workflow_handle(self.state.owner_workflow_id, run_id=self.state.owner_run_id)

    async def active(self) -> Binding:
        """Wait for the actual native helper and return its exact admitted binding."""
        async with asyncio.timeout(60):
            while True:
                self.container = docker("ps", "-aq", "--no-trunc", "--filter", "label=native-demo.job=" + self.state.job_id)
                if self.container:
                    try:
                        value = json.loads(docker("exec", self.container, "cat", "/run/runtime-identity.json"))
                        binding = Binding.decode(json.dumps(value))
                        if (Path(self.job["job_root"]) / "workspace/project/.attempts").exists():
                            return binding
                    except (subprocess.CalledProcessError, ValueError):
                        pass
                await asyncio.sleep(0.1)

    async def completed(self, *, success: bool = True, require_stop: bool = True, require_deletion: bool = True) -> dict:
        """Require actual owner outcome, stopped observations and owned deletion."""
        if success:
            result = await asyncio.wait_for(self.handle.result(), 180)
            self.assertEqual(result["job_id"], self.state.job_id)
            self.assertEqual(result["job_package_sha256"], self.job["job_package"])
            self.assertEqual(result["input_sha256"], self.job["input_sha256"])
            self.assertTrue(result["session_id"])
            self.assertTrue(result["artifacts"])
        else:
            with self.assertRaises(WorkflowFailureError):
                await asyncio.wait_for(self.handle.result(), 180)
            result = {}
        present = bool(docker("ps", "-aq", "--filter", "label=native-demo.job=" + self.state.job_id))
        self.assertEqual(present, not require_deletion)
        history = await self.handle.fetch_history()
        (self.root / "owner-history.json").write_text(history.to_json())
        stop_requests = set()
        for event in history.events:
            if event.HasField("activity_task_scheduled_event_attributes"):
                for payload in event.activity_task_scheduled_event_attributes.input.payloads:
                    value = json.loads(payload.data)
                    command = value.get("Command", "") if isinstance(value, dict) else ""
                    if "/opt/native-demo/bin/control.py " in command:
                        request = json.loads(base64.b64decode(command.split()[-1]))
                        if request["op"] == "stop-and-observe":
                            stop_requests.add(event.event_id)
        stopped = []
        refused_stops = []
        for event in history.events:
            if event.HasField("activity_task_completed_event_attributes"):
                completed = event.activity_task_completed_event_attributes
                if completed.scheduled_event_id in stop_requests:
                    for payload in completed.result.payloads:
                        command_result = json.loads(payload.data)
                        if command_result["exit_code"] != 0:
                            refused_stops.append(command_result["stderr"])
                            continue
                        reply = json.loads(command_result["stdout"])
                        if reply.get("job_id") == self.state.job_id and reply.get("processes") == []:
                            stopped.append(reply)
        if require_stop:
            self.assertTrue(stopped, "owner lacks an actual stopped-process acknowledgement")
        else:
            self.assertFalse(stopped, "failed-stop fixture unexpectedly acknowledged native stop")
            self.assertTrue(any("synthetic stop refusal" in error for error in refused_stops))
        (self.root / "result.json").write_text(json.dumps(result, indent=2))
        return result

    def native_sessions(self) -> list[str]:
        """Read retained session names as their native owner inside this runtime."""
        code = "from pathlib import Path; import json; print(json.dumps(sorted(str(p) for p in Path('/workspace/home/.claude').rglob('*.jsonl'))))"
        return json.loads(docker("exec", "--user", "1000:1000", self.container, "/opt/native-demo/venv/bin/python", "-c", code))

    async def test_two_skills_live_receipts_and_consumer_reconnect(self) -> None:
        """Read native text/model/tool events while the supervising caller sees a running job."""
        for fixture in ("orders", "lines"):
            with self.subTest(fixture=fixture):
                if self.handle:
                    self.root = self.root / "second"
                    self.root.mkdir()
                    self.state_path = self.root / "consumer.json"
                await self.launch(fixture)
                binding = await self.active()
                before = await control(binding, "status")
                await attach(self.state_path, stop_after=8)
                saved = read_state(self.state_path)
                self.assertGreater(saved.root_resume_offset, 0)
                self.assertEqual(saved.consumer_id, self.state.consumer_id)
                self.assertEqual((await self.handle.describe()).status, WorkflowExecutionStatus.RUNNING)
                after = await control(binding, "status")
                self.assertEqual(before["launch_id"], after["launch_id"])
                receipts = [json.loads(line) for line in self.state_path.with_suffix(".events.jsonl").read_text().splitlines()]
                self.assertTrue(any(row["event"]["event"]["type"] == "reply_delta" for row in receipts))
                (self.root / "supervisor-read.json").write_text(json.dumps({"read_at": time.time(), "owner_status": "RUNNING",
                    "job_id": self.state.job_id, "consumer_id": saved.consumer_id, "root_cursor": saved.root_resume_offset,
                    "observed_receipts": receipts}, indent=2))
                consumer = await asyncio.create_subprocess_exec(sys.executable, str(ROOT / "app.py"), "attach", "--state", str(self.state_path),
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                async with asyncio.timeout(20):
                    while read_state(self.state_path).root_resume_offset <= saved.root_resume_offset:
                        await asyncio.sleep(0.05)
                resumed = await control(binding, "status")
                self.assertEqual(resumed["launch_id"], before["launch_id"])
                stdout, stderr = await asyncio.wait_for(consumer.communicate(), 180)
                (self.root / "reattach.log").write_bytes(stdout + stderr)
                self.assertEqual(consumer.returncode, 0, stderr.decode()[-4000:])
                result = await self.completed()
                rows = [json.loads(line) for line in self.state_path.with_suffix(".events.jsonl").read_text().splitlines()]
                kinds = {row["event"]["event"]["type"] for row in rows}
                self.assertTrue({"reply_delta", "model_interaction_started", "model_interaction_ended", "tool_requested"} <= kinds, kinds)
                self.assertTrue(any(row["event"]["message_id"] == saved.message_id and row["event"]["turn_id"] == saved.turn_id for row in rows))
                self.assertTrue(all(row["job_id"] == result["job_id"] for row in rows))
                artifact = Path(self.job["job_root"]) / "workspace/project" / self.job["request"]["artifacts"][0]
                output = json.loads(artifact.read_text())
                self.assertEqual(output["job_id"], result["job_id"])
                self.assertIn("total" if fixture == "orders" else "nonempty_lines", output)
                native_history = await self.client.get_workflow_handle(self.state.agent_workflow_id).fetch_history()
                (self.root / "agent-history.json").write_text(native_history.to_json())
                await Replayer(workflows=[PortableSkillAgent], data_converter=self.client.data_converter,
                               plugins=self.client.config()["plugins"]).replay_workflow(native_history)

    async def test_consumer_failure_and_no_progress_leave_job_running(self) -> None:
        """Separate a failed destination and a silent stream from job execution."""
        await self.launch(timeout_seconds=120)
        binding = await self.active()
        before = await control(binding, "status")
        self.state_path.with_suffix(".events.jsonl").mkdir()
        with self.assertRaises(IsADirectoryError):
            await attach(self.state_path)
        self.assertEqual(read_state(self.state_path).consumer_state, "failed-consumer")
        self.state_path.with_suffix(".events.jsonl").rmdir()
        with self.assertRaises(TimeoutError):
            await attach(self.state_path, no_progress_seconds=0.5)
        self.assertEqual(read_state(self.state_path).consumer_state, "no-progress")
        self.assertGreater(read_state(self.state_path).root_resume_offset, 0)
        self.assertEqual((await self.handle.describe()).status, WorkflowExecutionStatus.RUNNING)
        after = await control(binding, "status")
        self.assertEqual(before["launch_id"], after["launch_id"])
        await attach(self.state_path)
        await self.completed()

    async def test_cancellation_stops_native_and_deletes_owned_compute(self) -> None:
        """Cancel an actual helper with compute cleanup owned by Go."""
        await self.launch()
        await self.active()
        await self.handle.cancel()
        await self.completed(success=False)

    async def test_missing_artifact_refuses_success(self) -> None:
        """Successful native text cannot substitute for a declared artifact."""
        await self.launch(artifacts=["missing.json"])
        await self.active()
        await self.completed(success=False)

    async def test_partial_admission_is_recovered_before_drain(self) -> None:
        """A real owner remains visible and reaches cleanup after its first state write fails."""
        upstream = FastAPI()
        upstream.state.temporal = self.client
        writer = MagicMock()
        writer.wait_closed = AsyncMock()
        environment = {"AGENT_KIT_OUTPUT": str(self.root), "NATIVE_DEMO_IMAGE": self.runtime["image"],
                       "NATIVE_DEMO_PACKAGE": self.runtime["package"], "AGENT_KIT_NETWORK": self.network}
        identity = str(uuid.uuid4())
        with patch.dict(os.environ, environment), patch.object(console, "settings", return_value=("local", self.root)), \
                patch.object(console, "create_agent_kit_app", return_value=upstream), \
                patch.object(console.asyncio, "open_connection", AsyncMock(return_value=(None, writer))):
            application = console.create_app()
            create = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/api/sessions" and "POST" in route.methods)
            listing = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/api/sessions" and "GET" in route.methods)
            drain = next(route.endpoint for route in application.routes if getattr(route, "path", None) == "/demo/drain")
            with patch("app.save", side_effect=OSError("synthetic consumer persistence failure")):
                with self.assertRaisesRegex(OSError, "consumer persistence failure"):
                    await create(console.CreateSession(agent_workflow_type="orders", session_id=uuid.UUID(identity)))
            self.handle = self.client.get_workflow_handle("agent-kit-" + identity)
            self.state_path = self.root / "jobs" / identity / "consumer.json"
            self.assertFalse(self.state_path.exists())
            async with asyncio.timeout(30):
                while not self.container:
                    self.container = docker("ps", "-aq", "--filter", "label=native-demo.job=" + identity)
                    await asyncio.sleep(0.1)
            rows = await listing()
            self.assertEqual([row["job_id"] for row in rows["sessions"]], [identity])
            self.assertTrue(self.state_path.exists())
            result = await drain()
            self.assertEqual([row["job_id"] for row in result["settled"]], [identity])
            self.assertNotEqual(result["settled"][0]["owner_status"], "RUNNING")
            self.assertNotIn("result", result["settled"][0])
            self.assertFalse(docker("ps", "-aq", "--filter", "id=" + self.container))
            (self.root / "partial-admission-drain.json").write_text(json.dumps(result, indent=2))
            (self.root / "owner-history.json").write_text((await self.handle.fetch_history()).to_json())

    async def test_owned_deletion_failure_prevents_owner_success(self) -> None:
        """Refuse actual owned rm after native completion and keep the owner unsuccessful."""
        await self.launch()
        await self.active()
        marker = Path(os.environ["AGENT_KIT_DELETE_REFUSAL"])
        marker.write_text(json.dumps({"container": self.container}))
        try:
            await self.completed(success=False, require_deletion=False)
            history = (self.root / "owner-history.json").read_text()
            self.assertIn("synthetic owned deletion refusal", history)
            self.assertIn("compute deletion is unproved", history)
            artifact = Path(self.job["job_root"]) / "workspace/project/result.json"
            self.assertEqual(json.loads(artifact.read_text())["job_id"], self.state.job_id)
            refused = [json.loads(line) for line in marker.with_suffix(".jsonl").read_text().splitlines()]
            self.assertTrue(any(row["refused"][-1] == self.container and row["exit_status"] == 73 for row in refused))
            (self.root / "deletion-refusal.json").write_text(json.dumps(refused, indent=2))
        finally:
            marker.unlink(missing_ok=True)
            if docker("ps", "-aq", "--filter", "id=" + self.container):
                docker("rm", "-f", self.container)
            (self.root / "fixture-containment.json").write_text(json.dumps({"container": self.container,
                "absent_after_fixture_cleanup": not bool(docker("ps", "-aq", "--filter", "id=" + self.container))}))

    async def test_actual_payload_storage_and_inline_control_boundary(self) -> None:
        """Round-trip an actual offload claim with the configured Python converter."""
        payloads = await self.client.data_converter.encode(["synthetic" * 200000])
        self.assertLess(len(payloads[0].data), 10000)
        self.assertEqual(await self.client.data_converter.decode(payloads), ["synthetic" * 200000])
        claims = list(Path(os.environ["AGENT_KIT_PAYLOAD_DIR"]).glob("*.bin"))
        self.assertTrue(claims)
        payload = await self.client.data_converter.encode([{"binding": {"job_id": "synthetic"}, "request": {}}])
        self.assertEqual(payload[0].metadata["encoding"], b"json/plain")

    async def test_failed_native_stop_cannot_be_hidden_by_deletion(self) -> None:
        """An actual guard refusal keeps the owner failed even if deletion succeeds."""
        context = self.root / "failed-stop-image"
        context.mkdir()
        for name in ("Dockerfile", "requirements-native.txt", "job.py"):
            shutil.copyfile(ROOT / name, context / name)
        shutil.copytree(ROOT / "guest", context / "guest")
        support = context / "runtime-support"
        shutil.copytree(ROOT.parent / "support/native_runtime_support", support / "native_runtime_support",
                        ignore=shutil.ignore_patterns("__pycache__"))
        guard = support / "native_runtime_support/guard.py"
        original = guard.read_text()
        changed = original.replace('result = owner.stop(request.get("expected_launch_id"))', 'raise RuntimeError("synthetic stop refusal")')
        self.assertNotEqual(original, changed)
        guard.write_text(changed)
        tag = "agent-kit-stop-refusal:" + uuid.uuid4().hex[:12]
        process = await asyncio.create_subprocess_exec("docker", "--host", "unix:///var/run/docker.sock", "build", "--build-context", "runtime_support=" + str(support), "-q", "-t", tag, str(context),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(process.communicate(), 120)
        self.assertEqual(process.returncode, 0, stderr.decode())
        self.runtime["image"] = docker("image", "inspect", tag, "--format", "{{.Id}}")
        self.runtime["package"] = docker("run", "--rm", "--network", "none", "--entrypoint", "sha256sum", self.runtime["image"], "/opt/native-demo/package.json").split()[0]
        await self.launch()
        await self.active()
        await self.completed(success=False, require_stop=False)

    async def test_interrupted_turn_repeats_with_retained_session_and_safe_effect(self) -> None:
        """Lose native communication after a completed turn and repeat a bounded safe helper."""
        await self.launch(prompts=["SUM_ORDERS", "REPEAT_EFFECT"])
        binding = await self.active()
        attempts = Path(self.job["job_root"]) / "workspace/project/.attempts"
        async with asyncio.timeout(90):
            while int(attempts.read_text()) < 2:
                await asyncio.sleep(0.1)
        sessions = self.native_sessions()
        self.assertTrue(sessions, "a completed native session was not retained")
        before = await control(binding, "status")
        docker("exec", self.container, "/opt/native-demo/venv/bin/python", "-c",
               "import os,signal,sys; os.kill(int(sys.argv[1]), signal.SIGKILL)", str(min(before["processes"])))
        result = await self.completed()
        self.assertGreaterEqual(int(attempts.read_text()), 3)
        self.assertEqual((attempts.parent / ".effect").read_text(), "1")
        self.assertTrue(any(result["session_id"] in str(path) for path in sessions))
        (self.root / "repetition.json").write_text(json.dumps({"attempts": int(attempts.read_text()), "effect": 1,
            "session_id": result["session_id"], "retained_session_files": [Path(p).name for p in sessions]}))

    async def test_z_worker_loss_repeats_on_retained_compute(self) -> None:
        """Restart the outside Worker during a turn and retain the same job/session files."""
        await self.launch(prompts=["SUM_ORDERS", "REPEAT_EFFECT"])
        binding = await self.active()
        attempts = Path(self.job["job_root"]) / "workspace/project/.attempts"
        async with asyncio.timeout(60):
            while int(attempts.read_text()) < 2:
                await asyncio.sleep(0.1)
        before = await control(binding, "status")
        sessions = self.native_sessions()
        os.kill(int(os.environ["AGENT_KIT_WORKER_PID"]), signal.SIGINT)
        async with Worker(self.client, task_queue="agent-kit-python", workflows=[PortableSkillAgent]):
            result = await self.completed()
        self.assertGreaterEqual(int(attempts.read_text()), 3)
        self.assertEqual((attempts.parent / ".effect").read_text(), "1")
        self.assertTrue(any(result["session_id"] in str(path) for path in sessions))
        (self.root / "worker-repetition.json").write_text(json.dumps({"job_id": binding.job_id,
            "container_id": binding.container_id, "original_launch_id": before["launch_id"],
            "attempts": int(attempts.read_text()), "session_id": result["session_id"], "effect": 1}))
