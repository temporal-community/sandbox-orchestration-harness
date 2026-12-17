"""Accept native observations and replay one admitted run from container storage."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import time
from typing import Any, TypedDict
import urllib.error
import urllib.parse
import urllib.request
import uuid

from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.middleware.body_limit import RequestBodyLimitMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route

from native_archive import CaptureStore
from native_records import NativeRecord

BODY_BYTES = 2 * 1024 * 1024


class Admission(TypedDict):
    """Exact execution identity validated by the Console admission authority."""

    job_id: str
    workflow_id: str
    run_id: str


def resolve_admission(workflow: str, run: str | None) -> Admission:
    """Resolve the Console authority with a finite timeout and exact run check."""
    base = os.environ.get("AGENT_KIT_CONSOLE_URL", "http://console:8000")
    endpoint = base + "/demo/native-admission/" + urllib.parse.quote(workflow, safe="")
    if run:
        endpoint += "?" + urllib.parse.urlencode({"run_id": run})
    with urllib.request.urlopen(endpoint, timeout=5) as response:
        binding = json.load(response)
    if (not isinstance(binding, dict) or binding.get("workflow_id") != workflow
            or not isinstance(binding.get("run_id"), str) or not binding["run_id"]
            or not isinstance(binding.get("job_id"), str) or not binding["job_id"]
            or (run is not None and binding["run_id"] != run)):
        raise ValueError("native admission identity differs")
    return {"job_id": binding["job_id"], "workflow_id": workflow, "run_id": binding["run_id"]}


def create_app(store: CaptureStore, *, deployment_id: str, admission=resolve_admission) -> Starlette:
    """Create a single-writer API without execution or Docker authority.

    The injected synchronous admission authority returns job/workflow/run identity.
    Storage acknowledgements follow CaptureStore's fsync boundary.
    """
    instance = str(uuid.uuid4())
    subscriptions: dict[str, dict[str, Any]] = {}
    ingress: dict[str, dict[str, Any]] = {}

    async def binding(workflow, run) -> Admission:
        """Resolve exact authority off the event loop; report retryable absence as 503."""
        if not isinstance(workflow, str) or not workflow or (run is not None and (not isinstance(run, str) or not run)):
            raise HTTPException(400, "invalid native identity")
        try:
            return await asyncio.to_thread(admission, workflow, run)
        except urllib.error.HTTPError as error:
            raise HTTPException(503 if error.code == 503 else 409, "native admission unavailable or mismatched") from error
        except (urllib.error.URLError, TimeoutError) as error:
            raise HTTPException(503, "native admission unavailable") from error
        except Exception as error:
            raise HTTPException(409, "native admission mismatched") from error

    def metadata(request: Request, bound: Admission) -> dict[str, Any]:
        """Describe the actual ASGI peer and admitted run without native payloads."""
        peer = request.client
        return {"job_id": bound["job_id"], "workflow_id": bound["workflow_id"], "run_id": bound["run_id"],
                "native_source": "capture-v1", "peer_host": peer.host if peer else None,
                "peer_port": peer.port if peer else None, "direct_peer": peer is not None,
                "opened_at": time.time(), "record_generation": 0, "last_record_at": 0}

    async def health(request: Request):
        """Report this listener instance and deployment, independently of run completeness."""
        return JSONResponse({"ready": True, "deployment_id": deployment_id, "instance_id": instance})

    async def snapshot(request: Request):
        """Return bounded complete response membership and recent durable POST activity."""
        return JSONResponse({"source": "native-subscriptions-v1", "instance_id": instance,
            "observed_at": time.time(), "complete": True, "subscriptions": [row for row in subscriptions.values() if row["response_open"]],
            "ingress": list(ingress.values())}, headers={"Cache-Control": "no-store"})

    async def ingest(request: Request):
        """Validate bounded envelopes and authority, then acknowledge durable archive writes.

        Identity conflicts reject with 409; archive I/O failure returns 507. The
        deployment middleware enforces the total encoded request byte limit.
        """
        try:
            value = await request.json()
            if not isinstance(value, dict) or value.get("deployment_id") != deployment_id:
                raise HTTPException(409, "native deployment differs")
            envelope_id = value.get("envelope_id")
            valid_envelope = ((type(envelope_id) is int and envelope_id >= 0)
                              or (isinstance(envelope_id, str) and 0 < len(envelope_id) <= 1024))
            if not valid_envelope:
                raise HTTPException(400, "invalid native envelope identity")
            kind = value.get("type")
            record = NativeRecord(**value["record"]) if kind == "record" else None
            if kind not in ("record", "checkpoint"):
                raise HTTPException(400, "unsupported native envelope")
            workflow = record.workflow_id if record else value.get("workflow_id")
            run = record.run_id if record else value.get("run_id")
            if not isinstance(run, str) or not run:
                raise HTTPException(400, "exact run is required")
            mirror = value.get("mirror_state", "disabled")
            allowed_mirrors = ("disabled", "pending", "accepted", "undeliverable") if record else ("disabled", "pending", "caught-up", "undeliverable")
            if mirror not in allowed_mirrors:
                raise HTTPException(400, "invalid native mirror state")
            bound = await binding(workflow, run)
            workflow = bound["workflow_id"]
            identity = str(uuid.uuid4())
            row: dict[str, Any] = {**metadata(request, bound), "request_id": identity, "open": True,
                   "updated_at": time.time(), "accepted_records": 0, "accepted_checkpoints": 0, "generation": 0}
            if len(ingress) >= 128:
                oldest = next((key for key, item in ingress.items() if not item["open"]), None)
                if oldest is not None:
                    del ingress[oldest]
            tracked = len(ingress) < 128
            if tracked:
                ingress[identity] = row
            try:
                # No await separates the authority result from its storage mutation.
                if record is not None:
                    offset = store.append(record, mirror=mirror)
                    row.update(accepted_records=1, generation=1, record_generation=1, last_record_at=time.time(), offset=offset)
                    ack = {"offset": offset}
                else:
                    expected = value.get("expected_records")
                    if type(expected) is not int or expected < 0 or type(value.get("complete")) is not bool:
                        raise HTTPException(400, "invalid native checkpoint")
                    store.finish(workflow, run, complete=value["complete"], expected_records=expected,
                                 mirror_state=mirror)
                    row["accepted_checkpoints"] = 1
                    ack = {"expected_records": expected}
                status = store.status(workflow, run)
                return JSONResponse({"accepted": True, "deployment_id": deployment_id, "envelope_id": envelope_id,
                                     "workflow_id": workflow, "run_id": run,
                                     "source_id": status["source_id"], **ack})
            finally:
                row.update(open=False, updated_at=time.time())
        except HTTPException:
            raise
        except (ValueError, TypeError, KeyError) as error:
            raise HTTPException(409, str(error)) from error
        except OSError as error:
            raise HTTPException(507, "native archive unavailable") from error

    async def status(request: Request):
        """Return the admitted exact-run archive status without reading another volume."""
        workflow = request.path_params["workflow"]
        bound = await binding(workflow, request.query_params.get("run_id"))
        return JSONResponse(store.status(workflow, bound["run_id"]), headers={"Cache-Control": "no-store"})

    async def replay(request: Request):
        """Stream exact-run capture-v1 pages through an honest terminal boundary.

        Nonzero cursors require the persisted source identity. Wrong sources and
        unavailable cursors reject with 409; excess subscribers reject with 503.
        """
        workflow = request.path_params["workflow"]
        if request.query_params.get("source", "capture-v1") != "capture-v1":
            raise HTTPException(400, "unsupported native source")
        try:
            offset = int(request.query_params.get("from_offset", "0"))
            if offset < 0:
                raise ValueError
        except ValueError as error:
            raise HTTPException(400, "invalid native cursor") from error
        bound = await binding(workflow, request.query_params.get("run_id"))
        run = bound["run_id"]
        initial = store.status(workflow, run)
        source_id = request.query_params.get("source_id")
        if offset > 0 and not source_id:
            raise HTTPException(409, "native archive identity is required for a nonzero cursor")
        if source_id and source_id != initial["source_id"]:
            raise HTTPException(409, "native archive identity differs")
        if offset > initial["next_offset"]:
            raise HTTPException(409, "native cursor exceeds archive")
        if len(subscriptions) >= 128:
            raise HTTPException(503, "native subscriber capacity reached")
        identity = str(uuid.uuid4())
        member: dict[str, Any] = {**metadata(request, bound), "subscription_id": identity, "response_open": False}
        subscriptions[identity] = member

        async def frames():
            """Drain the accepted tail before EOF and count only successful record sends."""
            cursor = offset
            try:
                yield json.dumps(initial) + "\n"
                while True:
                    rows = store.rows(workflow, run, offset=cursor, limit=128)
                    for row in rows:
                        yield json.dumps(row, ensure_ascii=False) + "\n"
                        cursor = row["offset"] + 1
                        member["record_generation"] += 1
                        member["last_record_at"] = time.time()
                    current = store.status(workflow, run)
                    if current.get("expired") or (current["capture_state"] in ("sealed", "incomplete") and cursor >= current["next_offset"]):
                        yield json.dumps({**current, "state": "source-ended" if current["capture_state"] == "sealed" and not current["gap"] and not current.get("expired") else "incomplete"}) + "\n"
                        return
                    await asyncio.sleep(0.1)
            finally:
                subscriptions.pop(identity, None)

        iterator = frames()

        class ReplayResponse(StreamingResponse):
            async def __call__(self, scope, receive, send):
                """Close membership even when the transport fails while sending."""
                async def observed_send(message):
                    await send(message)
                    if message["type"] == "http.response.start":
                        member["response_open"] = True

                try:
                    await super().__call__(scope, receive, observed_send)
                finally:
                    subscriptions.pop(identity, None)
                    await iterator.aclose()

        return ReplayResponse(iterator, media_type="application/x-ndjson", headers={"Cache-Control": "no-store"})

    return Starlette(routes=[Route("/health", health), Route("/ingest", ingest, methods=["POST"]),
        Route("/demo/native-subscriptions", snapshot), Route("/demo/native-status/{workflow}", status),
        Route("/demo/native/{workflow}", replay)], middleware=[Middleware(RequestBodyLimitMiddleware, max_body_size=BODY_BYTES)])


def main() -> None:
    """Serve the archive with one Uvicorn process and a container owned volume."""
    import uvicorn
    deployment = os.environ["AGENT_KIT_DEPLOYMENT_ID"]
    path = Path(os.environ.get("AGENT_KIT_NATIVE_ARCHIVE", "/archive/native.jsonl"))
    path.parent.mkdir(parents=True, exist_ok=True)
    identity = path.parent / "deployment-id"
    if identity.exists() and identity.read_text().strip() != deployment:
        raise RuntimeError("native archive belongs to another deployment")
    if not identity.exists():
        with identity.open("x") as stream:
            stream.write(deployment + "\n")
            stream.flush()
            os.fsync(stream.fileno())
    store = CaptureStore(path)
    store.recover()
    app = create_app(store, deployment_id=deployment)
    uvicorn.run(app, host="0.0.0.0", port=8002, proxy_headers=False, workers=1)


if __name__ == "__main__":
    main()
