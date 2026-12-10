"""Qualify the real owner, native tools and failure cleanup on local services."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

from temporalio.client import Client, WorkflowFailureError
from claude_agent_sdk import CLIConnectionError, ProcessError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from connector import Binding, HarnessConnector, METADATA, PYTHON, control
from temporalio.claude_agent_sdk import ConnectActivityInput

ROOT = Path(__file__).resolve().parents[1]
DOCKER = ["docker", "--host", "unix:///var/run/docker.sock"]


def docker(*args: str, timeout: int = 30) -> str:
    """Run a bounded local fixture command and preserve its failure diagnostic."""
    result = subprocess.run([*DOCKER, *args], capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(result.stderr[-4000:])
    return result.stdout.strip()


@unittest.skipUnless(os.environ.get("NATIVE_DEMO_LIVE") == "1", "set NATIVE_DEMO_LIVE=1 with an exclusive Python queue and local Go Worker")
class LiveTests(unittest.IsolatedAsyncioTestCase):
    """Own each fixture while the actual Go Workflow alone owns its job container."""

    @classmethod
    def setUpClass(cls) -> None:
        """Build deliberate isolated package variants without changing source."""
        cls.image = os.environ["NATIVE_DEMO_IMAGE"]
        cls.package = os.environ["NATIVE_DEMO_PACKAGE"]
        cls.base_tag = "native-skill-fixture:base-" + uuid.uuid4().hex[:12]
        docker("tag", cls.image, cls.base_tag)
        cls.temporary = tempfile.TemporaryDirectory(prefix="native-skill-fixtures-")
        cls.variants = {}
        for name in ("slow-helper", "failed-helper", "failed-stop", "stale-result", "wrong-plugin", "fabricated-model"):
            target = Path(cls.temporary.name) / name
            shutil.copytree(ROOT, target, ignore=shutil.ignore_patterns(".venv", ".build", "__pycache__"))
            support = target / "runtime-support"
            shutil.copytree(ROOT.parent / "support/native_runtime_support", support / "native_runtime_support",
                            ignore=shutil.ignore_patterns("__pycache__"))
            if name in ("slow-helper", "failed-helper"):
                path = target / "plugin/skills/order-summary/scripts/summarize.py"
                prefix = "import time\ntime.sleep(120)" if name == "slow-helper" else "raise RuntimeError('deliberate helper failure')"
                path.write_text(path.read_text().replace("from __future__ import annotations", "from __future__ import annotations\n\n" + prefix))
            elif name == "failed-stop":
                path = support / "native_runtime_support/guard.py"
                original = path.read_text()
                mutated = original.replace('result = owner.stop(request.get("expected_launch_id"))', 'raise RuntimeError("deliberate stop acknowledgement failure")')
                if original == mutated:
                    raise AssertionError("failed-stop fixture did not reach the current guard branch")
                path.write_text(mutated)
            elif name == "stale-result":
                path = target / "plugin/skills/order-summary/scripts/summarize.py"
                path.write_text(path.read_text().replace('"job_id": job_id', '"job_id": "stale-job"'))
            elif name == "wrong-plugin":
                path = target / "plugin/.claude-plugin/plugin.json"
                value = json.loads(path.read_text())
                value["name"] = "mismatched-plugin"
                path.write_text(json.dumps(value))
            else:
                path = target / "model.py"
                original = path.read_text()
                mutated = original.replace("return json.dumps(result, sort_keys=True)", 'return json.dumps({**result, "total": 999}, sort_keys=True)')
                if original == mutated:
                    raise AssertionError("fabricated-model fixture did not reach result forwarding")
                path.write_text(mutated)
            tag = "native-skill-fixture:" + name + "-" + uuid.uuid4().hex[:10]
            docker("build", "--build-context", "runtime_support=" + str(support), "-q", "-t", tag, str(target), timeout=180)
            image = docker("image", "inspect", tag, "--format", "{{.Id}}")
            package = docker("run", "--rm", "--network", "none", "--entrypoint", "sha256sum", image, "/opt/native-demo/package.json").split()[0]
            cls.variants[name] = (image, package)

    @classmethod
    def tearDownClass(cls) -> None:
        """Remove disposable build contexts; image caches remain reusable."""
        cls.temporary.cleanup()
        docker("image", "rm", cls.base_tag)

    async def asyncSetUp(self) -> None:
        """Start an exclusive Python Worker and one isolated model fixture."""
        address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:17295")
        if not address.startswith(("127.0.0.1:", "localhost:")):
            raise ValueError("live checks require local Temporal")
        self.client = await Client.connect(address)
        self.network = "native-skill-test-" + uuid.uuid4().hex[:12]
        docker("network", "create", "--internal", self.network)
        try:
            self.model = docker("run", "-d", "--read-only", "--network", self.network, "--network-alias", "model",
                                "--memory", "128m", "--pids-limit", "32", "--entrypoint", PYTHON,
                                self.image, "/opt/native-demo/model.py")
        except Exception:
            docker("network", "rm", self.network)
            raise
        self.worker_log = tempfile.TemporaryFile(mode="w+b")
        self.worker = subprocess.Popen([sys.executable, str(ROOT / "run_worker.py")], cwd=ROOT,
                                       env={**os.environ, "TEMPORAL_ADDRESS": address},
                                       stdout=self.worker_log, stderr=subprocess.STDOUT)
        self.handle = None
        self.container = ""
        self.job = ""

    async def asyncTearDown(self) -> None:
        """Contain only this test's exact fixtures after retaining owner assertions."""
        if self.handle:
            try:
                await self.handle.cancel()
                await asyncio.wait_for(self.handle.result(), timeout=100)
            except (WorkflowFailureError, TimeoutError):
                pass
        if self.worker.poll() is None:
            self.worker.terminate()
            try:
                await asyncio.to_thread(self.worker.wait, 20)
            except subprocess.TimeoutExpired:
                self.worker.kill()
                await asyncio.to_thread(self.worker.wait, 5)
        self.worker_log.seek(0)
        output = self.worker_log.read().decode(errors="replace")
        self.worker_log.close()
        if "Traceback" in output:
            print(output[-6000:])
        if self.container:
            present = docker("container", "ls", "-aq", "--filter", "id=" + self.container)
            if present:
                docker("rm", "-f", self.container)
        docker("rm", "-f", self.model)
        docker("network", "rm", self.network)

    async def start(self, variant: str | None = None):
        """Submit actual cross-language input and retain the exact owned resource."""
        if self.container:
            self.assertEqual(docker("container", "ls", "-aq", "--filter", "id=" + self.container), "")
        self.container = ""
        image, package = self.variants[variant] if variant else (self.image, self.package)
        self.job = str(uuid.uuid4())
        config = {"image": image, "package": package, "network": self.network, "job": self.job,
                  "bootstrap": "none", "lifecycle": "fresh", "branchable": "false"}
        self.handle = await self.client.start_workflow("NativeSkillDemo", {"config": config, "input": (ROOT / "orders-a.json").read_text()},
                                                       id="native-skill-test-" + self.job, task_queue="native-skill-go")
        until = time.monotonic() + 30
        while not self.container:
            self.container = docker("container", "ls", "-q", "--no-trunc", "--filter", "label=native-demo.job=" + self.job)
            if time.monotonic() >= until:
                self.fail("the owned runtime did not become running")
            await asyncio.sleep(0.1)
        return self.handle

    async def binding(self) -> Binding:
        """Read the provider's actual identity without deriving private SDK state."""
        until = time.monotonic() + 20
        while True:
            try:
                return Binding.decode(docker("exec", self.container, "cat", "/run/runtime-identity.json"))
            except RuntimeError:
                if time.monotonic() >= until:
                    raise
                await asyncio.sleep(0.1)

    async def active_helper(self) -> None:
        """Wait for an actual running packaged helper before injecting failure."""
        until = time.monotonic() + 40
        while True:
            # The probe command contains its own search string; inspect UID 1000 only.
            script = "import pathlib;print(any(b'summarize.py' in (p/'cmdline').read_bytes() for p in pathlib.Path('/proc').iterdir() if p.name.isdecimal() and p.stat().st_uid==1000))"
            if docker("exec", self.container, PYTHON, "-c", script) == "True":
                return
            if time.monotonic() >= until:
                self.fail("the actual native helper did not become active")
            await asyncio.sleep(0.1)

    async def require_owner_cleanup(self, *, process_ack: bool = True, live_before: bool = False) -> None:
        """Distinguish a stopped-process acknowledgement from exact compute absence."""
        self.assertEqual(docker("container", "ls", "-aq", "--filter", "id=" + self.container), "")
        history = await self.handle.fetch_history()
        observations = []
        before = []
        stop_commands = set()
        status_commands = set()
        for event in history.events:
            if event.HasField("activity_task_scheduled_event_attributes"):
                attributes = event.activity_task_scheduled_event_attributes
                if attributes.activity_type.name == "SendSandboxExecuteCommand":
                    command = json.loads(attributes.input.payloads[0].data)["Command"]
                    if "/opt/native-demo/bin/control.py " in command:
                        request = json.loads(base64.b64decode(command.split()[-1]))
                        if request["op"] == "stop-and-observe":
                            stop_commands.add(event.event_id)
                        elif request["op"] == "status":
                            status_commands.add(event.event_id)
            if event.HasField("activity_task_completed_event_attributes"):
                scheduled = event.activity_task_completed_event_attributes.scheduled_event_id
                if scheduled not in stop_commands | status_commands:
                    continue
                for payload in event.activity_task_completed_event_attributes.result.payloads:
                    try:
                        value = json.loads(payload.data)
                        observed = json.loads(value["stdout"])
                    except (ValueError, TypeError, KeyError):
                        continue
                    if isinstance(observed, dict) and observed.get("container_id") == self.container and "processes" in observed:
                        (observations if scheduled in stop_commands else before).append(observed)
        if live_before:
            self.assertTrue(any(o.get("launch_id") and o["processes"] for o in before), "owner did not observe a stranded native process before stop")
        if process_ack:
            self.assertTrue(any(o.get("launch_id") and o["processes"] == [] for o in observations), "owner did not receive a matching stopped native observation")
        else:
            self.assertFalse(any(o.get("launch_id") and o["processes"] == [] for o in observations), "failed-stop fixture unexpectedly acknowledged stop")

    async def test_active_helper_cancellation(self) -> None:
        """Cancel an actual helper and require both independent cleanup duties."""
        handle = await self.start("slow-helper")
        await self.active_helper()
        await handle.cancel()
        with self.assertRaises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=100)
        await self.require_owner_cleanup()

    async def test_failed_helper_and_stale_result_refuse(self) -> None:
        """Reject actual helper failure and an output attributed to another job."""
        for variant in ("failed-helper", "stale-result", "wrong-plugin"):
            with self.subTest(variant=variant):
                handle = await self.start(variant)
                with self.assertRaises(WorkflowFailureError):
                    await asyncio.wait_for(handle.result(), timeout=100)
                await self.require_owner_cleanup()

    async def test_fabricated_native_output_disagrees_with_actual_file(self) -> None:
        """The real Go owner rejects model text that changes the helper total."""
        docker("rm", "-f", self.model)
        self.model = docker("run", "-d", "--read-only", "--network", self.network, "--network-alias", "model",
                            "--memory", "128m", "--pids-limit", "32", "--entrypoint", PYTHON,
                            self.variants["fabricated-model"][0], "/opt/native-demo/model.py")
        handle = await self.start()
        with self.assertRaises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=100)
        await self.require_owner_cleanup()

    async def test_failed_stop_despite_successful_deletion_refuses(self) -> None:
        """Transport close suppression cannot substitute for the parent's guard proof."""
        handle = await self.start("failed-stop")
        with self.assertRaisesRegex(WorkflowFailureError, "Workflow execution failed"):
            await asyncio.wait_for(handle.result(), timeout=100)
        await self.require_owner_cleanup(process_ack=False)

    async def test_binding_conflict_and_lost_launch_reply_refuse(self) -> None:
        """A live launch and a conflicting binding cannot create a second consumer."""
        handle = await self.start("slow-helper")
        await self.active_helper()
        binding = await self.binding()
        before = await control(binding, "status")
        env = {METADATA: json.dumps(asdict(binding)), "CLAUDE_CODE_ENTRYPOINT": "sdk-py",
               "CLAUDE_AGENT_SDK_VERSION": "0.2.168", "CLAUDE_CODE_SDK_READS_SESSION_STATE": "1"}
        process = await HarnessConnector().connect(ConnectActivityInput(["--version"], env, cwd="/workspace"))
        try:
            with self.assertRaises(ProcessError):
                async with asyncio.timeout(20):
                    while await process.read():
                        pass
        finally:
            with self.assertRaisesRegex(CLIConnectionError, "native stop identity differs"):
                await process.close()
        wrong = {**env, METADATA: json.dumps({**asdict(binding), "package_sha256": "0" * 64})}
        with self.assertRaisesRegex(CLIConnectionError, "ownership labels differ"):
            await HarnessConnector().connect(ConnectActivityInput(["--version"], wrong, cwd="/workspace"))
        for _ in range(2):
            after = await control(binding, "status")
            self.assertEqual(before["launch_id"], after["launch_id"])
            self.assertTrue(after["processes"])
        await handle.cancel()
        with self.assertRaises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=100)
        await self.require_owner_cleanup()

    async def test_graceful_worker_loss(self) -> None:
        """Use the surviving Go owner when the Python poller exits gracefully."""
        await self.worker_loss(abrupt=False)

    def connect_replies(self) -> list[dict]:
        """Read complete reply observations for this test's exact child Workflow."""
        lines = os.pread(self.worker_log.fileno(), 1024 * 1024, 0).splitlines(keepends=True)
        records = [json.loads(line) for line in lines if line.startswith(b'{"connect_reply"') and line.endswith(b"\n")]
        return [record for record in records if record["workflow_id"] == self.handle.id + "-native"]

    async def test_lost_connect_reply_preserves_the_exact_native_launch(self) -> None:
        """Retry an actual retained connect result without starting a second CLI."""
        self.worker.send_signal(signal.SIGINT)
        await asyncio.to_thread(self.worker.wait, 20)
        self.worker = subprocess.Popen([sys.executable, str(ROOT / "tests/fixture_worker.py")], cwd=ROOT,
                                       env=os.environ.copy(), stdout=self.worker_log, stderr=subprocess.STDOUT)
        handle = await self.start()
        report = await asyncio.wait_for(handle.result(), timeout=120)
        self.assertEqual(report["total"], 14)
        await self.require_owner_cleanup()
        child = await self.client.get_workflow_handle(handle.id + "-native").describe()
        records = self.connect_replies()
        by_activity = {}
        for record in records:
            self.assertEqual(record["workflow_run_id"], child.run_id)
            self.assertEqual(record["handle"], child.run_id + "/" + record["activity_id"])
            by_activity.setdefault(record["handle"], []).append(record)
        self.assertEqual(len(by_activity), 2)
        for records in by_activity.values():
            self.assertEqual({r["connect_reply"] for r in records}, {1, 2})
            self.assertEqual(len({r["handle"] for r in records}), 1)
            self.assertEqual(len({r["launch_id"] for r in records}), 1)

    async def test_launch_cancellation_before_connect_reply(self) -> None:
        """Cancel a launched native process before the first connect reply is accepted."""
        self.worker.send_signal(signal.SIGINT)
        await asyncio.to_thread(self.worker.wait, 20)
        self.worker = subprocess.Popen([sys.executable, str(ROOT / "tests/fixture_worker.py")], cwd=ROOT,
                                       env=os.environ.copy(), stdout=self.worker_log, stderr=subprocess.STDOUT)
        handle = await self.start()
        async with asyncio.timeout(40):
            while not any(record["connect_reply"] == 1 for record in self.connect_replies()):
                await asyncio.sleep(0.02)
        await handle.cancel()
        with self.assertRaises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=100)
        await self.require_owner_cleanup()

    async def test_abrupt_worker_loss_and_stranded_launcher(self) -> None:
        """Do not infer remote exit when the Python Worker is killed."""
        await self.worker_loss(abrupt=True)

    async def worker_loss(self, *, abrupt: bool) -> None:
        """Allow the actual 450 second owner timer to contain absent child pollers."""
        handle = await self.start("slow-helper")
        await self.active_helper()
        launcher = None
        try:
            if abrupt:
                # Freeze the owned client so Worker death cannot relay ordinary stdin EOF.
                for process in Path("/proc").iterdir():
                    if not process.name.isdecimal():
                        continue
                    try:
                        arguments = (process / "cmdline").read_bytes().split(b"\0")[:-1]
                        parent = next(line.split()[1] for line in (process / "status").read_text().splitlines() if line.startswith("PPid:"))
                    except (FileNotFoundError, ProcessLookupError, PermissionError):
                        continue
                    expected = [os.fsencode(arg) for arg in [*DOCKER, "exec", "-i", self.container, PYTHON, "/opt/native-demo/bin/control.py"]]
                    if parent == str(self.worker.pid) and [Path(os.fsdecode(arguments[0])).name.encode(), *arguments[1:len(expected)]] == expected:
                        self.assertIsNone(launcher, "multiple native launch clients belong to the Worker")
                        launcher = os.pidfd_open(int(process.name))
                        signal.pidfd_send_signal(launcher, signal.SIGSTOP)
                self.assertIsNotNone(launcher, "the exact owned native launch client is absent")
                self.worker.kill()
            else:
                self.worker.send_signal(signal.SIGINT)
            await asyncio.to_thread(self.worker.wait, 30)
            with self.assertRaises(WorkflowFailureError):
                await asyncio.wait_for(handle.result(), timeout=570)
            await self.require_owner_cleanup(live_before=abrupt)
        finally:
            if launcher is not None:
                try:
                    signal.pidfd_send_signal(launcher, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                os.close(launcher)
        child = self.client.get_workflow_handle(handle.id + "-native")
        description = await child.describe()
        self.assertIsNotNone(description.status)
        print(f"Python child status after owner containment: {description.status}; no terminal child guarantee")


if __name__ == "__main__":
    unittest.main()
