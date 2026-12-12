"""Attach the public native transport to compute owned by the Go Workflow."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import shutil
import uuid

from claude_agent_sdk import CLIConnectionError, Transport
from temporalio.claude_agent_sdk import (
    ConnectActivityInput,
    Connector,
    Output,
    SubprocessConnector,
)

from native_runtime_support.contracts import JobBinding as RuntimeBinding, ControlOperation, Launch, Status, Stop, GuardObservation
from native_runtime_support import docker as runtime
from native_runtime_support.claude_transcript import record_message
from native_runtime_support.docker import METADATA, DOCKER, PYTHON, encoded


@dataclass(frozen=True)
class Binding(RuntimeBinding):
    """Map shared binding refusal to this native SDK's connection error."""

    @classmethod
    def decode(cls, raw: str) -> Binding:
        """Decode the shared external identity before native attachment."""
        try:
            return super().decode(raw)
        except (ValueError, TypeError) as error:
            raise CLIConnectionError(str(error)) from error


async def control(binding: Binding, operation: ControlOperation, *, expected_launch_id: str | None = None) -> GuardObservation:
    """Use shared exact-resource controls with the native SDK error contract."""
    try:
        if operation == "status":
            request = Status()
        elif operation == "stop-and-observe":
            request = Stop(expected_launch_id)
        else:
            raise CLIConnectionError("unsupported attachment control operation")
        return await runtime.control(binding, request)
    except RuntimeError as error:
        raise CLIConnectionError(str(error)) from error


async def admit(binding: Binding) -> None:
    """Admit the shared native package and this application's caller job."""
    try:
        await runtime.admit(binding)
        await runtime.docker("exec", binding.container_id, PYTHON, "/opt/native-demo/bin/job.py",
                             "--admit", "/job", "--expected", binding.job_package_sha256)
    except RuntimeError as error:
        raise CLIConnectionError(str(error)) from error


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
        """Retain native output before Agent Kit mapping, then yield it unchanged."""
        directory = Path(os.environ.get("AGENT_KIT_OUTPUT", "/tmp/agent-kit-native-output")) / "jobs" / self.binding.job_id / "native"
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        raw_path = directory / f"{self.launch_id}.jsonl"
        text_path = directory / f"{self.launch_id}.txt"
        with raw_path.open("a", encoding="utf-8") as raw, text_path.open("a", encoding="utf-8") as transcript:
            raw_path.chmod(0o600)
            text_path.chmod(0o600)
            async for message in self.delegate.read_messages():
                record_message(message, raw, transcript)
                yield message

    async def close(self) -> None:
        """Close communication and require the remote process stop acknowledgement."""
        try:
            await self.delegate.close()
        finally:
            observed = await control(self.binding, "stop-and-observe", expected_launch_id=self.launch_id)
            try:
                runtime.stopped(self.binding, self.launch_id, observed)
            except RuntimeError as error:
                raise CLIConnectionError(str(error)) from error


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
                  encoded(Launch(binding, launch_id, request.args))],
            env={}, max_buffer_size=request.max_buffer_size,
        ))
        return HarnessTransport(delegate, binding, launch_id)
