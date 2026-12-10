"""Attach and observe exact local Docker resources without taking compute ownership."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
import json

from .contracts import Binding, ControlRequest, Identity, Launch, Status, Stop, ProcessStop, GuardObservation

METADATA = "NATIVE_DEMO_BINDING"
DOCKER = ("docker", "--host", "unix:///var/run/docker.sock")
PYTHON = "/opt/native-demo/venv/bin/python"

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
        raise RuntimeError(f"local Docker command failed: {stderr.decode(errors='replace')[:2048]}")
    if len(stdout) > 1024 * 1024:
        raise RuntimeError("local Docker response exceeds 1 MiB")
    return stdout


def encoded(request: ControlRequest) -> str:
    """Encode one supported typed control request as shell-safe data."""
    if isinstance(request, Identity):
        value = {"op": "identity", "binding": asdict(request.binding)}
    elif isinstance(request, Launch):
        value = {"op": "launch", "binding": asdict(request.binding),
                 "launch_id": request.launch_id, "args": request.args}
    elif isinstance(request, Status):
        value = {"op": "status"}
    elif isinstance(request, Stop):
        value = {"op": "stop-and-observe"}
        if request.expected_launch_id is not None:
            value["expected_launch_id"] = request.expected_launch_id
    else:
        raise ValueError("unsupported local control operation")
    return base64.b64encode(json.dumps(value).encode()).decode()


async def control(binding: Binding, request: Status | Stop) -> GuardObservation:
    """Require a matching guard observation from the exact admitted container."""
    value = json.loads(await docker("exec", binding.container_id, PYTHON,
                                   "/opt/native-demo/bin/control.py", encoded(request)))
    if not isinstance(value, dict) or any(value.get(key) != item for key, item in asdict(binding).items()):
        raise RuntimeError("guard observation differs from the admitted binding")
    if not isinstance(value.get("launch_id"), str) or not isinstance(value.get("processes"), list) or not all(type(pid) is int for pid in value["processes"]) or (value.get("exit_code") is not None and type(value["exit_code"]) is not int):
        raise RuntimeError("invalid native process observation")
    return GuardObservation(launch_id=value["launch_id"], processes=value["processes"], exit_code=value.get("exit_code"))


async def admit(binding: Binding) -> None:
    """Check Docker ownership, runtime identity and package before attachment."""
    states = json.loads(await docker("inspect", binding.container_id))
    if not isinstance(states, list) or len(states) != 1:
        raise RuntimeError("expected one exact local resource")
    state = states[0]
    labels = state["Config"]["Labels"]
    expected = {"native-demo.job": binding.job_id, "native-demo.queue": binding.queue,
                "native-demo.config": binding.configuration_digest, "native-demo.package": binding.package_sha256}
    if state["Id"] != binding.container_id or state["Image"] != binding.image_id or not state["State"]["Running"]:
        raise RuntimeError("Docker identity or state differs")
    if any(labels.get(key) != item for key, item in expected.items()):
        raise RuntimeError("Docker ownership labels differ")
    await control(binding, Status())
    admitted = json.loads(await docker("exec", binding.container_id, PYTHON,
                                      "/opt/native-demo/bin/admit.py", binding.package_sha256))
    if admitted.get("package_sha256") != binding.package_sha256:
        raise RuntimeError("guest package admission differs")



def stopped(binding: Binding, launch_id: str, observed: GuardObservation) -> ProcessStop:
    """Require the current native launch to have no remaining processes."""
    if observed.get("launch_id") != launch_id or observed.get("processes") != []:
        raise RuntimeError("native process stop is unproved")
    return ProcessStop(binding, launch_id)
