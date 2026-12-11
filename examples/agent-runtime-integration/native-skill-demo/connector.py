"""Attach the public native transport to compute owned by the Go Workflow."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
import json
import shutil
import uuid

from claude_agent_sdk import CLIConnectionError
from temporalio.claude_agent_sdk import (
    ClaudeCodeProcess,
    ConnectActivityInput,
    Connector,
    Output,
    SubprocessConnector,
)

from native_runtime_support.contracts import Binding as RuntimeBinding, ControlOperation, Launch, Status, Stop, GuardObservation
from native_runtime_support import docker as runtime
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
    """Admit the shared native package."""
    try:
        await runtime.admit(binding)
    except RuntimeError as error:
        raise CLIConnectionError(str(error)) from error


class HarnessClaudeProcess(ClaudeCodeProcess):
    """Delegate native protocol operations and independently confirm remote stop."""

    def __init__(self, delegate: ClaudeCodeProcess, binding: Binding, launch_id: str) -> None:
        """Retain one admitted launch and serialize its input lifetime operations."""
        self.delegate, self.binding, self.launch_id = delegate, binding, launch_id
        self._close_lock = asyncio.Lock()

    async def write(self, data: str) -> None:
        """Use native transport input serialization and closed-input checks."""
        await self.delegate.write(data)

    async def end_input(self) -> None:
        """Use the native transport's input lifetime checks."""
        await self.delegate.end_input()

    async def read(self) -> list[Output]:
        """Use the existing transport's native output parsing and error mapping."""
        return await self.delegate.read()

    async def close(self) -> None:
        """Close communication and require the remote process stop acknowledgement."""
        async with self._close_lock:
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

    async def connect(self, request: ConnectActivityInput) -> ClaudeCodeProcess:
        """Validate and strip nonsecret history metadata before native launch."""
        binding = Binding.decode(request.env.get(METADATA, "null"))
        expected_env = {METADATA, "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_AGENT_SDK_VERSION",
                        "CLAUDE_CODE_SDK_READS_SESSION_STATE"}
        if set(request.env) != expected_env or request.env["CLAUDE_CODE_ENTRYPOINT"] != "sdk-py" or request.env["CLAUDE_AGENT_SDK_VERSION"] != "0.2.168" or request.env["CLAUDE_CODE_SDK_READS_SESSION_STATE"] != "1":
            raise CLIConnectionError("native environment differs from the fixed local contract")
        if request.user is not None or request.cwd != "/workspace" or request.cli_path is not None:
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
        return HarnessClaudeProcess(delegate, binding, launch_id)
