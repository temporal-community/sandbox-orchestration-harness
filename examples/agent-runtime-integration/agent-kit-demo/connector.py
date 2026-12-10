"""Attach the public native transport to compute owned by the Go Workflow."""

from __future__ import annotations

import asyncio
import base64
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass
import json
import re
import shutil
import uuid

from claude_agent_sdk import CLIConnectionError, Transport
from temporalio.claude_agent_sdk import (
    ConnectActivityInput,
    Connector,
    Output,
    SubprocessConnector,
)

METADATA = "NATIVE_DEMO_BINDING"
DOCKER = ("docker", "--host", "unix:///var/run/docker.sock")
PYTHON = "/opt/native-demo/venv/bin/python"


@dataclass(frozen=True)
class Binding:
    """Identify the exact resource and immutable package admitted by its owner."""

    container_id: str
    job_id: str
    queue: str
    configuration_digest: str
    image_id: str
    package_sha256: str
    job_package_sha256: str
    input_sha256: str

    @classmethod
    def decode(cls, raw: str) -> Binding:
        """Refuse unknown fields, invalid IDs and non-string external values."""
        value = json.loads(raw)
        if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
            raise CLIConnectionError("runtime binding has the wrong fields")
        if not all(isinstance(item, str) and item for item in value.values()):
            raise CLIConnectionError("runtime binding values must be nonempty strings")
        result = cls(**value)
        for item in (result.container_id, result.configuration_digest, result.package_sha256, result.job_package_sha256, result.input_sha256):
            if re.fullmatch(r"[a-f0-9]{64}", item) is None:
                raise CLIConnectionError("runtime binding contains an invalid digest")
        if str(uuid.UUID(result.job_id)) != result.job_id or re.fullmatch(r"sha256:[a-f0-9]{64}", result.image_id) is None:
            raise CLIConnectionError("runtime binding contains an invalid job or image")
        return result


async def docker(*args: str) -> bytes:
    """Run a bounded command against the local Docker socket."""
    process = await asyncio.create_subprocess_exec(
        *DOCKER, *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if process.returncode:
        raise CLIConnectionError(f"local Docker command failed: {stderr.decode(errors='replace')[:2048]}")
    if len(stdout) > 1024 * 1024:
        raise CLIConnectionError("local Docker response exceeds 1 MiB")
    return stdout


def encoded(operation: str, **fields: object) -> str:
    """Encode fixed control data without shell interpolation."""
    return base64.b64encode(json.dumps({"op": operation, **fields}).encode()).decode()


async def control(binding: Binding, operation: str, *, expected_launch_id: str | None = None) -> dict:
    """Require a matching guard observation from the exact admitted container."""
    fields = {} if expected_launch_id is None else {"expected_launch_id": expected_launch_id}
    value = json.loads(await docker("exec", binding.container_id, PYTHON,
                                   "/opt/native-demo/bin/control.py", encoded(operation, **fields)))
    if any(value.get(key) != item for key, item in asdict(binding).items()):
        raise CLIConnectionError("guard observation differs from the admitted binding")
    return value


async def admit(binding: Binding) -> None:
    """Check Docker ownership, runtime identity and package before attachment."""
    states = json.loads(await docker("inspect", binding.container_id))
    if not isinstance(states, list) or len(states) != 1:
        raise CLIConnectionError("expected one exact local resource")
    state = states[0]
    labels = state["Config"]["Labels"]
    expected = {"native-demo.job": binding.job_id, "native-demo.queue": binding.queue,
                "native-demo.config": binding.configuration_digest, "native-demo.package": binding.package_sha256}
    if state["Id"] != binding.container_id or state["Image"] != binding.image_id or not state["State"]["Running"]:
        raise CLIConnectionError("Docker identity or state differs")
    if any(labels.get(key) != item for key, item in expected.items()):
        raise CLIConnectionError("Docker ownership labels differ")
    await control(binding, "status")
    admitted = json.loads(await docker("exec", binding.container_id, PYTHON,
                                      "/opt/native-demo/bin/admit.py", binding.package_sha256))
    if admitted.get("package_sha256") != binding.package_sha256:
        raise CLIConnectionError("guest package admission differs")
    await docker("exec", binding.container_id, PYTHON, "/opt/native-demo/bin/job.py",
                 "--admit", "/job", "--expected", binding.job_package_sha256)


class HarnessTransport(Transport):
    """Delegate native protocol operations and independently confirm remote stop."""

    def __init__(self, delegate: Transport, binding: Binding, launch_id: str) -> None:
        """Retain one admitted launch while the SDK owns local process synchronization."""
        self.delegate, self.binding, self.launch_id = delegate, binding, launch_id

    async def connect(self) -> None:
        """Delegate native transport initialization to its SDK owner."""
        await self.delegate.connect()

    def is_ready(self) -> bool:
        """Report the delegated transport's current connection state."""
        return self.delegate.is_ready()

    async def write(self, data: str) -> None:
        """Use the SDK's serialized write and closed-input checks."""
        await self.delegate.write(data)

    async def end_input(self) -> None:
        """Delegate retry/concurrent-safe input closure to the SDK."""
        await self.delegate.end_input()

    async def read_messages(self) -> AsyncIterator[Output]:
        """Yield the SDK's native parsed output without another output pump."""
        async for message in self.delegate.read_messages():
            yield message

    async def close(self) -> None:
        """Close communication and require the remote process stop acknowledgement."""
        try:
            await self.delegate.close()
        finally:
            observed = await control(self.binding, "stop-and-observe", expected_launch_id=self.launch_id)
            if observed.get("launch_id") != self.launch_id or observed.get("processes") != []:
                raise CLIConnectionError("native process stop is unproved")


class HarnessConnector(Connector):
    """Attach to an existing owned runtime through public SubprocessConnector."""

    async def connect(self, request: ConnectActivityInput) -> Transport:
        """Validate and strip nonsecret history metadata before native launch."""
        binding = Binding.decode(request.env.get(METADATA, "null"))
        expected_env = {METADATA, "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_AGENT_SDK_VERSION",
                        "CLAUDE_CODE_SDK_READS_SESSION_STATE"}
        if set(request.env) != expected_env or request.env["CLAUDE_CODE_ENTRYPOINT"] != "sdk-py" or request.env["CLAUDE_AGENT_SDK_VERSION"] != "0.2.168" or request.env["CLAUDE_CODE_SDK_READS_SESSION_STATE"] != "1":
            raise CLIConnectionError("native environment differs from the fixed local contract")
        if request.user is not None or request.cwd != "/workspace/project" or request.cli_path is not None:
            raise CLIConnectionError("native user, cwd or executable differs")
        await admit(binding)
        launch_id = str(uuid.uuid4())
        executable = shutil.which("docker")
        if executable is None:
            raise CLIConnectionError("local Docker executable is missing")
        delegate = await SubprocessConnector().connect(ConnectActivityInput(
            cli_path=executable,
            args=[*DOCKER[1:], "exec", "-i", binding.container_id, PYTHON,
                  "/opt/native-demo/bin/control.py",
                  encoded("launch", binding=asdict(binding), launch_id=launch_id, args=request.args)],
            env={}, max_buffer_size=request.max_buffer_size,
        ))
        return HarnessTransport(delegate, binding, launch_id)
