"""Submit a portable job and consume its local event stream outside compute."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import time
import uuid

from pydantic import BaseModel, ConfigDict, Field
from temporalio.client import WorkflowExecutionStatus
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporal_agent_kit.agent_client import AgentClient
from temporal_agent_kit.agent_protocol import AgentEvent

from runtime import connect


class ConsumerState(BaseModel):
    """Persist one application's identity and the supported root-stream resume cursor."""

    model_config = ConfigDict(extra="forbid")
    consumer_id: str
    job_id: str
    owner_workflow_id: str
    owner_run_id: str
    agent_workflow_id: str
    agent_run_id: str = ""
    root_resume_offset: int = Field(default=0, ge=0)
    consumer_state: str = "detached"
    job_state: str = "unknown"
    error: str = ""
    message_id: str = ""
    turn_id: str = ""


def save(path: Path, state: ConsumerState) -> None:
    """Atomically replace a private cursor file after its event receipt is durable."""
    temporary = path.with_suffix(".pending")
    with temporary.open("w", encoding="utf-8") as target:
        os.chmod(temporary, 0o600)
        target.write(state.model_dump_json(indent=2) + "\n")
        target.flush()
        os.fsync(target.fileno())
    temporary.replace(path)


def read_state(path: Path) -> ConsumerState:
    """Refuse malformed persisted consumer state before attachment."""
    return ConsumerState.model_validate_json(path.read_bytes())


def append_receipt(path: Path, value: dict) -> None:
    """Flush a local JSON line before advancing the resumable cursor."""
    with path.open("a", encoding="utf-8") as target:
        os.chmod(path, 0o600)
        target.write(json.dumps(value, sort_keys=True) + "\n")
        target.flush()
        os.fsync(target.fileno())


async def inspect(state: ConsumerState) -> dict:
    """Read the actual owner outcome separately from attachment or agent idleness."""
    client = await connect()
    owner = client.get_workflow_handle(state.owner_workflow_id, run_id=state.owner_run_id)
    description = await owner.describe()
    outcome: dict = {"owner_status": description.status.name if description.status else "UNKNOWN", "job_id": state.job_id,
                     "consumer_state": state.consumer_state, "consumer_error": state.error}
    if description.status == WorkflowExecutionStatus.COMPLETED:
        outcome["result"] = await owner.result()
    elif description.status != WorkflowExecutionStatus.RUNNING:
        try:
            await owner.result()
        except Exception as error:
            outcome["job_error"] = str(error)
    try:
        outcome["agent_status"] = asdict(await AgentClient(client, state.agent_workflow_id).get_status())
    except Exception as error:
        outcome["agent_status_error"] = str(error)
    return outcome


async def submit(path: Path) -> None:
    """Submit once through AgentClient using an admission key stable across retries."""
    state = read_state(path)
    client = await connect()
    agent_client = AgentClient(client, state.agent_workflow_id)
    async with asyncio.timeout(60):
        while True:
            try:
                description = await client.get_workflow_handle(state.agent_workflow_id).describe()
                await agent_client.get_status()
                break
            except Exception:
                await asyncio.sleep(0.2)
    if state.agent_run_id and state.agent_run_id != description.run_id:
        raise ValueError("agent execution identity changed")
    state.agent_run_id = description.run_id
    save(path, state)
    accepted = await agent_client.submit_message("execute", {"job_id": state.job_id}, update_id="execute-" + state.job_id)
    state.message_id, state.turn_id = accepted.message_id, accepted.turn_id
    save(path, state)


async def start(prepared: Path, path: Path, image: str, package: str, network: str, *, admission_id: str | None = None) -> None:
    """Start the Go owner, persist identity, then admit the typed operation."""
    if path.exists():
        raise ValueError("consumer state already exists; use submit, attach or inspect")
    raw = prepared.read_bytes()
    if len(raw) > 256 * 1024:
        raise ValueError("prepared metadata exceeds the cross-language bound")
    value = json.loads(raw)
    job_id = str(uuid.UUID(admission_id)) if admission_id else str(uuid.uuid4())
    config = {"image": image, "package": package, "network": network, "job": job_id,
              "bootstrap": "none", "lifecycle": "fresh", "branchable": "false",
              "job_root": value["job_root"], "job_package": value["job_package"],
              "input_sha256": value["input_sha256"], "support_mounts": json.dumps(value["support_mounts"])}
    client = await connect()
    owner_id = "agent-kit-" + job_id
    owner = await client.start_workflow("RunSkill", {"config": config, "request": value["request"]},
                                        id=owner_id, task_queue="agent-kit-go",
                                        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                                        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE)
    state = ConsumerState(consumer_id=str(uuid.uuid4()), job_id=job_id,
                          owner_workflow_id=owner.id, owner_run_id=owner.first_execution_run_id or "",
                          agent_workflow_id=owner_id + "-native")
    save(path, state)
    await submit(path)
    print(json.dumps({"state": str(path), "job_id": job_id, "workflow_id": owner.id}), flush=True)


async def attach(path: Path, *, no_progress_seconds: float = 60, stop_after: int | None = None) -> None:
    """Tail supported events, preserving root cursor and separate consumer/job state."""
    if not math.isfinite(no_progress_seconds) or no_progress_seconds <= 0:
        raise ValueError("no-progress seconds must be positive and finite")
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = read_state(path)
        state.consumer_state, state.error = "attached", ""
        save(path, state)
        count = 0
        stream = None
        try:
            async with asyncio.timeout(no_progress_seconds):
                client = await connect()
                description = await client.get_workflow_handle(state.agent_workflow_id).describe()
                if description.run_id != state.agent_run_id:
                    raise ValueError("agent execution identity changed; cursor cannot move to another run")
                stream = await AgentClient(client, state.agent_workflow_id).attach(
                    from_offset=state.root_resume_offset, on_item=lambda item, offset: (item, offset))
            close = getattr(stream, "aclose", None)
            if close is None:
                raise TypeError("the pinned attach iterator must support explicit close")
            try:
                while True:
                    try:
                        item, offset = await asyncio.wait_for(anext(stream), timeout=no_progress_seconds)
                    except StopAsyncIteration:
                        state.consumer_state = "idle"
                        break
                    if not isinstance(item, AgentEvent):
                        raise ValueError("unsupported consumer item")
                    if offset < state.root_resume_offset:
                        raise ValueError("root cursor regressed")
                    event = item.model_dump(mode="json")
                    append_receipt(path.with_suffix(".events.jsonl"), {
                        "received_at": time.time(), "consumer_id": state.consumer_id,
                        "job_id": state.job_id, "workflow_id": state.agent_workflow_id,
                        "workflow_run_id": state.agent_run_id, "root_resume_offset": offset,
                        "event_sha256": hashlib.sha256(json.dumps(event, sort_keys=True).encode()).hexdigest(),
                        "event": event,
                    })
                    state.root_resume_offset = offset
                    state.consumer_state = "delivering"
                    save(path, state)
                    count += 1
                    if stop_after is not None and count >= stop_after:
                        state.consumer_state = "disconnected"
                        break
            finally:
                await close()
            status = await inspect(state)
            state.job_state = status["owner_status"]
            if state.job_state != "RUNNING":
                state.consumer_state = "complete" if state.job_state == "COMPLETED" else "job-failed"
            save(path, state)
        except asyncio.CancelledError:
            state.consumer_state = "disconnected"
            save(path, state)
            raise
        except Exception as error:
            state.consumer_state = "no-progress" if isinstance(error, TimeoutError) else "failed-consumer"
            state.error = f"{type(error).__name__}: {error}; inspect owner status and reattach using this state file"
            save(path, state)
            raise


async def main() -> None:
    """Expose ordinary start, submit, attach and status inspection commands."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    launch = commands.add_parser("start")
    launch.add_argument("--prepared", type=Path, required=True)
    launch.add_argument("--image", required=True)
    launch.add_argument("--package", required=True)
    launch.add_argument("--network", required=True)
    for name in ("submit", "attach", "inspect"):
        command = commands.add_parser(name)
        command.add_argument("--state", type=Path, required=True)
        if name == "attach":
            command.add_argument("--no-progress-seconds", type=float, default=60)
            command.add_argument("--stop-after", type=int)
    launch.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "start":
        await start(args.prepared, args.state, args.image, args.package, args.network)
    elif args.command == "submit":
        await submit(args.state)
    elif args.command == "attach":
        await attach(args.state, no_progress_seconds=args.no_progress_seconds, stop_after=args.stop_after)
    else:
        print(json.dumps(await inspect(read_state(args.state)), default=str, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
