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
import logging
from temporalio import activity
from native_observer import NativeRecord
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from native_capture import CaptureService

from claude_agent_sdk import CLIConnectionError, Transport
from temporalio.claude_agent_sdk import (
    ConnectActivityInput,
    Connector,
    Output,
    SubprocessConnector,
)

from native_runtime_support.contracts import JobBinding as RuntimeBinding, ControlOperation, Launch, Status, Stop, GuardObservation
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
    """Admit the shared native package and this application's caller job."""
    try:
        await runtime.admit(binding)
        await runtime.docker("exec", binding.container_id, PYTHON, "/opt/native-demo/bin/job.py",
                             "--admit", "/job", "--expected", binding.job_package_sha256)
    except RuntimeError as error:
        raise CLIConnectionError(str(error)) from error


class HarnessTransport(Transport):
    """Delegate native protocol operations and independently confirm remote stop."""

    def __init__(self, delegate: Transport, binding: Binding, launch_id: str, capture_service: CaptureService | None = None) -> None:
        """Retain one admitted launch while the SDK owns local process synchronization."""
        self.delegate, self.binding, self.launch_id = delegate, binding, launch_id
        self.capture_service = capture_service
        self.input_sequence = 0
        self.results = 0
        self.read_ended = False
        self.identity = None

    async def connect(self) -> None:
        """Delegate native transport initialization to its SDK owner."""
        await self.delegate.connect()

    def is_ready(self) -> bool:
        """Report the delegated transport's current connection state."""
        return self.delegate.is_ready()

    async def write(self, data: str) -> None:
        """Use the SDK's serialized write and closed-input checks."""
        await self.delegate.write(data)
        service = self.capture_service
        if service is not None and service.policy != "disabled":
            try:
                info = activity.info()
                if info.workflow_id is None or info.workflow_run_id is None:
                    raise ValueError("native input capture requires an exact Workflow run")
                self.identity = (info.workflow_id, info.workflow_run_id)
                # The SDK writes newline-delimited JSON, including control traffic.
                for line in data.splitlines():
                    value = json.loads(line)
                    if value.get("type") == "user":
                        self.input_sequence += 1
                        await service.capture(NativeRecord("input", *self.identity,
                            self.launch_id + ":input", self.input_sequence, "null", line))
            except Exception:
                if service.policy == "required":
                    raise
                if self.identity:
                    service.degraded(*self.identity)
                logging.getLogger(__name__).exception("optional native input capture failed")

    async def end_input(self) -> None:
        """Delegate retry/concurrent-safe input closure to the SDK."""
        await self.delegate.end_input()

    async def read_messages(self) -> AsyncIterator[Output]:
        """Yield original output without archive or renderer I/O."""
        async for message in self.delegate.read_messages():
            if message.get("type") == "result" and not message.get("is_error", False):
                self.results += 1
            yield message
        self.read_ended = True

    async def close(self) -> None:
        """Close communication and require the remote process stop acknowledgement."""
        closed = False
        try:
            await self.delegate.close()
            closed = True
        finally:
            observed = await control(self.binding, "stop-and-observe", expected_launch_id=self.launch_id)
            try:
                runtime.stopped(self.binding, self.launch_id, observed)
            except RuntimeError as error:
                raise CLIConnectionError(str(error)) from error
            if self.capture_service is not None and self.identity:
                await self.capture_service.finish(*self.identity,
                    closed and self.read_ended and self.input_sequence > 0 and self.results == self.input_sequence)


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
        return HarnessTransport(delegate, binding, launch_id, self.capture_service)
    def __init__(self, capture_service: CaptureService | None = None) -> None:
        self.capture_service = capture_service
