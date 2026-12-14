"""Compose the pinned Agent Kit HTTP app with this demo's compute owner."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict
import json
import os
from pathlib import Path
import time
from urllib.parse import parse_qs, urlsplit
import uuid

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict
from temporalio.client import WorkflowExecutionStatus
from temporalio.contrib.workflow_streams import WorkflowStreamClient
from temporalio.service import RPCError, RPCStatusCode
from temporal_agent_kit.utils.large_payload import local_payload_storage
from temporal_agent_kit.web.app import create_agent_kit_app
from temporal_agent_kit.web.task_queue_status import describe_task_queue_workers

import app as jobs
from job import prepare
from runtime import settings
from native_observer import NATIVE_TOPIC, NativeRecord
from native_capture import CaptureStore, SOURCE, capture_path, policy
from primitive_history import history_batch
import sqlite3

FIXTURES = {"orders": "Order summary", "lines": "Line count", "complex": "Terminal qualification", "showcase": "Four minute synthetic reconciliation"}
ROOT = Path(__file__).resolve().parent


class CreateSession(BaseModel):
    """Select only a supplied synthetic configuration with an optional retry identity."""

    model_config = ConfigDict(extra="forbid")
    agent_workflow_type: str
    session_id: uuid.UUID | None = None
    data: dict | None = None


def create_app() -> FastAPI:
    """Mount upstream routes and assets after the owner-aware application routes."""
    _, payloads = settings()
    output = Path(os.environ["AGENT_KIT_OUTPUT"])
    sessions = output / "jobs"
    sessions.mkdir(exist_ok=True)
    upstream = create_agent_kit_app(static_dir="/opt/console", large_payload_offload=local_payload_storage(base_dir=payloads))
    admission = asyncio.Lock()
    draining = output / "draining"
    browser_launches: dict[str, dict] = {}

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        async with upstream.router.lifespan_context(upstream):
            yield

    application = FastAPI(lifespan=lifespan)

    def directory(session_id: str) -> Path:
        """Resolve a child id to only this deployment's persisted admission record."""
        try:
            identity = str(uuid.UUID(session_id.removeprefix("agent-kit-").removesuffix("-native")))
        except ValueError as error:
            raise HTTPException(404, "unknown demo session") from error
        if session_id != f"agent-kit-{identity}-native":
            raise HTTPException(404, "unknown demo session")
        path = sessions / identity
        if not (path / "admission.json").is_file():
            raise HTTPException(404, "unknown demo session")
        return path

    async def resolve(path: Path) -> jobs.ConsumerState:
        """Recover owner membership from durable admission intent before session operations."""
        identity = str(uuid.UUID(path.name))
        owner_id = "agent-kit-" + identity
        state_path = path / "consumer.json"
        try:
            if state_path.exists():
                state = jobs.read_state(state_path)
                if (state.job_id, state.owner_workflow_id, state.agent_workflow_id) != (identity, owner_id, owner_id + "-native"):
                    raise ValueError("consumer identity differs from its admission")
                return state
            description = await upstream.state.temporal.get_workflow_handle(owner_id).describe()
            state = jobs.ConsumerState(consumer_id=str(uuid.uuid4()), job_id=identity,
                                       owner_workflow_id=owner_id, owner_run_id=description.run_id,
                                       agent_workflow_id=owner_id + "-native")
            jobs.save(state_path, state)
            return state
        except (OSError, ValueError, RPCError) as error:
            detail = "owner is not found" if isinstance(error, RPCError) and error.status == RPCStatusCode.NOT_FOUND else str(error)
            raise HTTPException(503, f"unresolved admission {identity}: {detail}") from error

    async def session(path: Path) -> dict:
        """Expose the owner outcome while retaining the admitted child as stream identity."""
        state = await resolve(path)
        owner = upstream.state.temporal.get_workflow_handle(state.owner_workflow_id, run_id=state.owner_run_id)
        desc = await owner.describe()
        metadata = json.loads((path / "admission.json").read_text())
        status = desc.status.name if desc.status else "UNKNOWN"
        return {"workflow_id": state.agent_workflow_id, "agent_workflow_type": metadata["fixture"],
                "label": FIXTURES[metadata["fixture"]], "title": f"{FIXTURES[metadata['fixture']]} (synthetic)",
                "created_at": metadata["created_at"], "execution_status": status,
                "closed": status != "RUNNING", "owner_workflow_id": state.owner_workflow_id,
                "owner_run_id": state.owner_run_id, "agent_run_id": state.agent_run_id, "job_id": state.job_id}

    async def readiness() -> dict:
        """Require shared storage, both owner/agent pollers and the synthetic endpoint."""
        settings()
        workers = await describe_task_queue_workers(upstream.state.temporal, ["agent-kit-go", "agent-kit-python"])
        rows = [asdict(workers.for_task_queue(queue)) for queue in ("agent-kit-go", "agent-kit-python")]
        if any(row["status"] != "ready" for row in rows):
            raise HTTPException(503, {"workers": rows})
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection("model", 8080), 2)
            writer.close()
            await writer.wait_closed()
        except OSError as error:
            raise HTTPException(503, "synthetic model endpoint is unavailable") from error
        return {"status": "ready", "workers": rows, "synthetic": True, "admission": not draining.exists()}

    @application.get("/health")
    async def health():
        """Report prerequisites independently from job and consumer outcomes."""
        return await readiness()

    @application.get("/api/agents")
    async def agents():
        """Offer only the supplied synthetic configurations."""
        ready = await readiness()
        worker = ready["workers"][1]
        return {"agents": [{"key": key, "workflow_type": key, "task_queue": "agent-kit-python",
                            "label": label + " (synthetic)", "description": "Native Skill and tools in Go-owned Docker compute. No inference.",
                            "init_data": None, "worker": worker, "retired": draining.exists()}
                           for key, label in FIXTURES.items()]}

    @application.post("/api/sessions")
    async def create(req: CreateSession):
        """Persist one fixture admission before starting or resuming its Go owner."""
        if req.agent_workflow_type not in FIXTURES or req.data:
            raise HTTPException(422, "select orders, lines or complex without arbitrary init data")
        async with admission:
            if draining.exists():
                raise HTTPException(409, "deployment is draining; admission is disabled")
            await readiness()
            identity = str(req.session_id or uuid.uuid4())
            path = sessions / identity
            if path.exists():
                metadata = json.loads((path / "admission.json").read_text())
                if metadata["fixture"] != req.agent_workflow_type:
                    raise HTTPException(409, "admission identity already selects another fixture")
            else:
                prepare(ROOT / "tests/fixtures" / req.agent_workflow_type / "job.json", path)
                (path / "admission.json").write_text(json.dumps({"fixture": req.agent_workflow_type, "created_at": time.time()}))
            state = path / "consumer.json"
            if not state.exists():
                await jobs.start(path / "run.json", state, os.environ["NATIVE_DEMO_IMAGE"],
                                 os.environ["NATIVE_DEMO_PACKAGE"], os.environ["AGENT_KIT_NETWORK"], admission_id=identity)
            elif not jobs.read_state(state).message_id:
                await jobs.submit(state)
            return await session(path)

    @application.get("/api/sessions")
    async def listing():
        """Recover deployment sessions from their retained admission records."""
        rows = [await session(path) for path in sessions.iterdir() if path.is_dir()]
        return {"sessions": sorted(rows, key=lambda row: row["created_at"], reverse=True), "next_page_token": None}

    @application.get("/api/sessions/{session_id}")
    async def lookup(session_id: str):
        """Resolve the admitted child while exposing its owner's lifecycle."""
        return await session(directory(session_id))

    @application.get("/demo/primitives/{session_id}")
    async def primitives(session_id: str, role: str = "agent", after_event_id: int = Query(0, ge=0)):
        """Read only bounded metadata from this admission's exact owner or child run."""
        if role not in ("owner", "agent"):
            raise HTTPException(422, "history role must be owner or agent")
        state = await resolve(directory(session_id))
        binding = (state.job_id, state.owner_workflow_id, state.owner_run_id,
                   state.agent_workflow_id, state.agent_run_id)
        workflow_id, run_id = (binding[1], binding[2]) if role == "owner" else (binding[3], binding[4])
        if not run_id:
            raise HTTPException(503, "admitted history run is not yet known")
        try:
            batch = await history_batch(upstream.state.temporal, workflow_id, run_id, after_event_id)
        except (OSError, ValueError, TimeoutError, RPCError) as error:
            raise HTTPException(503, "Temporal history metadata is unavailable") from error
        confirmed = await resolve(directory(session_id))
        if binding != (confirmed.job_id, confirmed.owner_workflow_id, confirmed.owner_run_id,
                       confirmed.agent_workflow_id, confirmed.agent_run_id):
            raise HTTPException(409, "admitted history identity changed during observation")
        return {**batch.json(), "role": role, "job_id": state.job_id}

    @application.get("/api/workflow-status/{session_id}")
    async def workflow_status(session_id: str):
        """Keep a child idle event from closing an owner that still runs cleanup."""
        value = await session(directory(session_id))
        return {"workflow_id": session_id, "execution_status": value["execution_status"], "closed": value["closed"]}

    @application.get("/demo/outcome/{session_id}")
    async def outcome(session_id: str):
        """Expose artifact-checked owner output separately from stream state."""
        return await jobs.inspect(await resolve(directory(session_id)))

    @application.get("/demo/browser-ready/{session_id}")
    async def browser_ready(session_id: str, launch_id: uuid.UUID):
        """Report fresh stock browser activity for this admitted session and launch.

        A successful SSE response proves stream attachment. A closed session's
        JavaScript status request proves page execution, not historical replay.
        Observations expire and never control a job or alter native records.
        """
        await resolve(directory(session_id))
        row = browser_launches.get(str(launch_id), {})
        ready = bool(row.get("session_id") == session_id and row.get("mode")
                     and row.get("expires_at", 0) > time.monotonic())
        return {"session_id": session_id, "launch_id": str(launch_id), "ready": ready,
                "run_id": row.get("run_id") if ready else None,
                "mode": row.get("mode") if ready else None}

    @application.get("/demo/native/{session_id}")
    async def native_records(session_id: str, from_offset: int = Query(default=0, ge=0), source: str = "workflow-stream-v1"):
        """Replay and follow original records from this admitted agent's exact run.

        Legacy offsets belong to the Workflow Stream's global log; capture-v1
        uses its own exact-run cursor. Topic drain alone cannot prove complete
        observation. An observer disconnect has no owner control effect.
        """
        state = await resolve(directory(session_id))
        client = upstream.state.temporal
        handle = client.get_workflow_handle(state.agent_workflow_id, run_id=state.agent_run_id)
        try:
            description = await handle.describe()
        except RPCError as error:
            if error.status == RPCStatusCode.NOT_FOUND:
                raise HTTPException(503, "native workflow is not ready; retry this admitted session",
                                    headers={"Retry-After": "1"}) from error
            raise
        run_id = description.run_id
        if run_id is None:
            raise HTTPException(503, "agent run identity is unresolved")
        if source not in ("workflow-stream-v1", SOURCE):
            raise HTTPException(400, "unsupported native source/cursor version")
        if source == SOURCE:
            async def captured():
                cursor = from_offset
                while True:
                    status = {"source": SOURCE, "workflow_id": session_id, "run_id": run_id,
                              "state": "capture-status", "capture_state": "unknown",
                              "mirror_state": "pending", "gap": True}
                    try:
                        if policy() == "disabled":
                            status["capture_state"] = "disabled"
                            status["mirror_state"] = "disabled"
                            yield json.dumps(status) + "\n"
                            yield json.dumps({**status, "state": "incomplete"}) + "\n"
                            return
                        if not capture_path().is_file():
                            raise OSError("native capture storage unavailable")
                        store = CaptureStore(capture_path(), initialize=False)
                        rows = store.rows(session_id, run_id, cursor)
                        for row in rows:
                            if row["offset"] != cursor:
                                raise ValueError("native capture cursor gap")
                            yield json.dumps(row, ensure_ascii=False) + "\n"
                            cursor = row["offset"] + 1
                        status = store.status(session_id, run_id)
                        if cursor > status["next_offset"]:
                            raise ValueError("native capture cursor exceeds committed tail")
                        yield json.dumps(status) + "\n"
                        if cursor < status["next_offset"]:
                            continue
                        closed = (await handle.describe()).status != WorkflowExecutionStatus.RUNNING
                        if status["capture_state"] == "sealed" or closed:
                            ended = status["capture_state"] == "sealed" and not status["gap"]
                            yield json.dumps({**status, "state": "source-ended" if ended else "incomplete"}) + "\n"
                            return
                    except (OSError, sqlite3.Error, ValueError, RPCError) as error:
                        yield json.dumps({**status, "state": "incomplete", "error": str(error)}) + "\n"
                        return
                    await asyncio.sleep(0.25)
            return StreamingResponse(captured(), media_type="application/x-ndjson", headers={"Cache-Control": "no-store"})
        stream = WorkflowStreamClient(client.get_workflow_handle(session_id, run_id=run_id), client=client)

        async def records():
            try:
                async for item in stream.subscribe(NATIVE_TOPIC, from_offset=from_offset, result_type=NativeRecord):
                    if item.data.workflow_id != session_id or item.data.run_id != run_id:
                        raise ValueError("native record belongs to another Workflow run")
                    yield json.dumps({"offset": item.offset, "record": asdict(item.data)}, ensure_ascii=False) + "\n"
                if not capture_path().is_file():
                    raise OSError("legacy mirror completeness is unknown; replay with source=capture-v1")
                status = CaptureStore(capture_path(), initialize=False).status(session_id, run_id)
                if status["capture_state"] != "sealed" or status["gap"] or status["mirror_state"] != "caught-up":
                    raise ValueError("legacy mirror is incomplete or unproven; replay with source=capture-v1")
                yield json.dumps({"state": "source-ended", "workflow_id": session_id, "run_id": run_id}) + "\n"
            except (RPCError, OSError, sqlite3.Error, ValueError, TimeoutError) as error:
                yield json.dumps({"state": "incomplete", "error": str(error)}) + "\n"

        return StreamingResponse(records(), media_type="application/x-ndjson", headers={"Cache-Control": "no-store"})

    async def settle(path: Path) -> dict:
        """Request owner cancellation and wait for its checked cleanup, retaining failures."""
        state = await resolve(path)
        owner = upstream.state.temporal.get_workflow_handle(state.owner_workflow_id, run_id=state.owner_run_id)
        if (await owner.describe()).status == WorkflowExecutionStatus.RUNNING:
            await owner.cancel()
        async with asyncio.timeout(180):
            while (await owner.describe()).status == WorkflowExecutionStatus.RUNNING:
                await asyncio.sleep(0.25)
        result = await jobs.inspect(state)
        (path / "shutdown-outcome.json").write_text(json.dumps(result, default=str, indent=2) + "\n")
        return result

    @application.post("/api/sessions/{session_id}/close")
    async def close(session_id: str):
        """Acknowledge browser close only after the owner reaches a terminal state."""
        result = await settle(directory(session_id))
        return {"ok": True, "owner": result}

    @application.post("/demo/drain")
    async def drain():
        """Disable admission before settling all persisted deployment owners."""
        async with admission:
            draining.touch(exist_ok=True)
        rows, unresolved = [], []
        for path in sessions.iterdir():
            if path.is_dir():
                try:
                    rows.append(await settle(path))
                except (HTTPException, OSError, ValueError, RPCError, TimeoutError) as error:
                    unresolved.append({"admission": path.name, "error": str(error)})
        if unresolved:
            raise HTTPException(503, {"settled": rows, "unresolved": unresolved, "admission": False})
        return {"settled": rows, "admission": False}

    @application.middleware("http")
    async def membership(request: Request, call_next):
        """Restrict controls and observe fresh stock browser requests without UI changes."""
        path = request.url.path
        if path in ("/api/chat", "/api/messages", "/api/agents") and request.method != "GET":
            return JSONResponse({"detail": "use fixture session creation; arbitrary chat and registration are disabled"}, status_code=405)
        if path.startswith("/api/agents/") or path.startswith("/api/files/"):
            return JSONResponse({"detail": "not exposed by this synthetic demo"}, status_code=405)
        try:
            if path == "/api/attach":
                await resolve(directory(request.query_params.get("session_id", "")))
            elif path.startswith(("/api/status/", "/api/agent-interface/")):
                await resolve(directory(path.rsplit("/", 1)[1]))
            elif path in ("/api/approve", "/api/callback-result"):
                await resolve(directory((await request.json()).get("session_id", "")))
        except HTTPException as error:
            return JSONResponse({"detail": error.detail}, status_code=error.status_code)
        page_launch = None
        if request.method == "GET" and path == "/" and "demo_launch" in request.query_params:
            try:
                page_launch = str(uuid.UUID(request.query_params["demo_launch"]))
                child = request.query_params.get("s", "")
                await resolve(directory(child))
            except (ValueError, HTTPException):
                return JSONResponse({"detail": "invalid browser launch or admitted session"}, status_code=400)
            now = time.monotonic()
            for expired in list(browser_launches):
                if browser_launches[expired]["expires_at"] <= now:
                    del browser_launches[expired]
            browser_launches[page_launch] = {"session_id": child, "expires_at": now + 180,
                                             "page_served": False, "mode": None, "run_id": None}
        response = await call_next(request)
        if page_launch is not None:
            response.headers["Referrer-Policy"] = "same-origin"
            browser_launches[page_launch]["page_served"] = (
                response.status_code == 200 and response.headers.get("content-type", "").startswith("text/html"))
        if request.method == "GET" and response.status_code == 200:
            try:
                referrer = urlsplit(request.headers.get("referer", ""))
                if (referrer.scheme, referrer.netloc) != (request.url.scheme, request.url.netloc):
                    return response
                params = parse_qs(referrer.query)
                token = str(uuid.UUID(params.get("demo_launch", [""])[0]))
                child = params.get("s", [""])[0]
                row = browser_launches.get(token)
                if (row is None or row["session_id"] != child or not row["page_served"]
                        or row["expires_at"] <= time.monotonic()):
                    return response
                if (path == "/api/attach" and request.query_params.get("session_id") == child
                        and response.headers.get("content-type", "").startswith("text/event-stream")):
                    state = await resolve(directory(child))
                    handle = upstream.state.temporal.get_workflow_handle(child, run_id=state.agent_run_id or None)
                    description = await handle.describe()
                    if description.run_id:
                        row.update(mode="stream-attached", run_id=description.run_id)
                elif path == "/api/workflow-status/" + child and row["mode"] is None:
                    actual = await session(directory(child))
                    if actual["execution_status"] in ("COMPLETED", "FAILED", "CANCELED", "TERMINATED", "TIMED_OUT"):
                        row.update(mode="closed-page-observed", run_id=actual["agent_run_id"])
            except (ValueError, HTTPException, RPCError):
                pass
        return response

    application.mount("/", upstream)
    return application


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(create_app(), host="0.0.0.0", port=8000)
