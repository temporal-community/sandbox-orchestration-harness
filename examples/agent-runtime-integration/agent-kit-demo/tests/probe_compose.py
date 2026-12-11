"""Qualify the real Compose API and CLI consumer against both synthetic fixtures."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app as jobs
from runtime import connect

BASE = "http://console:8000"


def request(path: str, data: dict | None = None) -> dict:
    """Call the owner-aware HTTP surface from the one-shot client service."""
    req = urllib.request.Request(BASE + path, data=None if data is None else json.dumps(data).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=90) as response:
        return json.load(response)


def refusal(path: str, status: int, data: dict | None = None) -> None:
    """Require the intended public refusal rather than a server or transport failure."""
    try:
        request(path, data)
    except urllib.error.HTTPError as error:
        assert error.code == status, (path, error.code, error.read())
    else:
        raise AssertionError(f"{path} did not refuse")


async def main() -> None:
    """Retain live receipts, retry/reconnect identity, owner histories and output hashes."""
    root = Path(os.environ["AGENT_KIT_OUTPUT"])
    proof = root / ("probe-" + uuid.uuid4().hex[:12])
    proof.mkdir()
    assert (await asyncio.to_thread(request, "/health"))["status"] == "ready"
    await asyncio.to_thread(refusal, "/api/sessions", 422, {"agent_workflow_type": "unknown"})
    await asyncio.to_thread(refusal, "/api/messages", 405, {"session_id": "unknown", "message": "hello"})
    await asyncio.to_thread(refusal, "/api/attach?session_id=unknown", 404)
    client = await connect()
    results = []
    for fixture in ("orders", "lines"):
        identity = str(uuid.uuid4())
        value = await asyncio.to_thread(request, "/api/sessions", {"agent_workflow_type": fixture, "session_id": identity})
        retry = await asyncio.to_thread(request, "/api/sessions", {"agent_workflow_type": fixture, "session_id": identity})
        assert retry["job_id"] == value["job_id"]
        assert retry["owner_run_id"] == value["owner_run_id"]
        state_path = root / "jobs" / identity / "consumer.json"
        state = jobs.read_state(state_path)
        await jobs.attach(state_path, stop_after=8)
        cursor = jobs.read_state(state_path).root_resume_offset
        assert cursor > 0
        live = await asyncio.to_thread(request, "/api/sessions/" + state.agent_workflow_id)
        assert live["execution_status"] == "RUNNING", live
        await jobs.attach(state_path)
        assert jobs.read_state(state_path).root_resume_offset > cursor
        assert jobs.read_state(state_path).agent_run_id == state.agent_run_id
        owner = client.get_workflow_handle(state.owner_workflow_id, run_id=state.owner_run_id)
        result = await asyncio.wait_for(owner.result(), timeout=120)
        for artifact in result["artifacts"]:
            path = state_path.parent / "workspace/project" / artifact["path"]
            assert hashlib.sha256(path.read_bytes()).hexdigest() == artifact["sha256"]
        rows = [json.loads(line) for line in state_path.with_suffix(".events.jsonl").read_text().splitlines()]
        kinds = {row["event"]["event"]["type"] for row in rows}
        assert {"reply_delta", "tool_requested", "tool_end"} <= kinds, kinds
        tools = {row["event"]["event"].get("tool_name") for row in rows}
        assert {"Skill", "Bash"} <= tools, tools
        (proof / (fixture + "-owner-history.json")).write_text((await owner.fetch_history()).to_json())
        child = client.get_workflow_handle(state.agent_workflow_id, run_id=state.agent_run_id)
        (proof / (fixture + "-child-history.json")).write_text((await child.fetch_history()).to_json())
        outcome = await asyncio.to_thread(request, "/demo/outcome/" + state.agent_workflow_id)
        assert outcome["owner_status"] == "COMPLETED", outcome
        results.append({"fixture": fixture, "admission": value, "live": live, "cursor_before": cursor,
                        "cursor_after": jobs.read_state(state_path).root_resume_offset, "outcome": outcome})
    cancelled = await asyncio.to_thread(request, "/api/sessions", {"agent_workflow_type": "orders"})
    closed = await asyncio.to_thread(request, "/api/sessions/" + cancelled["workflow_id"] + "/close", {})
    assert closed["owner"]["owner_status"] != "RUNNING", closed
    assert "result" not in closed["owner"], closed
    results.append({"cancellation": closed})
    (proof / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps({"proof": str(proof), "fixtures": 2, "negative_requests": 3, "cancelled_jobs": 1}))


if __name__ == "__main__":
    asyncio.run(main())
