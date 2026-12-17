"""Observe stock attach HTTP delivery without observing or changing stream polls.

Rows relate a response to its persisted admission. The stock SDK selects the
latest workflow handle; the exact run accepted by each poll remains unproven.
Successful body sends include replay and prove neither new producer work nor
remote receipt. No event payloads or stream cursors are inspected or retained.
"""

from __future__ import annotations

from dataclasses import dataclass
import socket
import time
import uuid

from starlette.types import ASGIApp, Message, Receive, Scope, Send

SOURCE = "workflow-stream-http-v1"
ADMISSION_SCOPE = "workflow_stream_admission"


@dataclass
class StreamResponse:
    """Bounded response metadata with an admitted relationship, not poll identity."""

    subscription_id: str
    job_id: str
    workflow_id: str
    run_id: str
    opened_at: float
    body_generation: int = 0
    last_body_at: float = 0


class WorkflowStreamObservations:
    """Keep at most 128 active HTTP rows within one process lifetime."""

    def __init__(self) -> None:
        """Create bounded process metadata without requiring hostname availability."""
        self.instance_id = str(uuid.uuid4())
        self.available = True
        try:
            self.hostname = socket.gethostname()[:253]
        except Exception:
            self.hostname = "unavailable"
            self.available = False
        self.active: dict[str, StreamResponse] = {}
        self.overflow = 0

    def opened(self, row: StreamResponse) -> bool:
        """Retain bounded membership or count a live omitted response."""
        if len(self.active) >= 128:
            self.overflow += 1
            return False
        self.active[row.subscription_id] = row
        return True

    def delivered(self, row: StreamResponse) -> None:
        """Count a successful nonempty outer body send, regardless of its content."""
        if row.body_generation >= 2**53 - 1:
            self.available = False
            return
        row.body_generation += 1
        row.last_body_at = time.time()

    def closed(self, row: StreamResponse, overflow: bool) -> None:
        """Remove response membership on any transport or invocation exit."""
        self.active.pop(row.subscription_id, None)
        if overflow:
            self.overflow -= 1

    def snapshot(self) -> dict:
        """Export only metadata; failed bookkeeping makes observations unavailable."""
        if not self.available:
            raise RuntimeError("workflow stream HTTP observation unavailable")
        return {"source": SOURCE, "instance_id": self.instance_id,
                "hostname": self.hostname, "observed_at": time.time(),
                "complete": self.overflow == 0,
                "subscriptions": [{"subscription_id": row.subscription_id,
                    "job_id": row.job_id, "workflow_id": row.workflow_id, "run_id": row.run_id,
                    "response_open": True, "opened_at": row.opened_at,
                    "body_generation": row.body_generation, "last_body_at": row.last_body_at}
                    for row in self.active.values()]}


class WorkflowStreamObservationMiddleware:
    """Observe successful outer ASGI sends for the admitted stock GET /api/attach."""

    def __init__(self, app: ASGIApp, registry: WorkflowStreamObservations) -> None:
        """Use application metadata without adding a stream or execution dependency."""
        self.app, self.registry = app, registry

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Isolate optional bookkeeping and propagate transport errors and cancellation."""
        if (scope["type"] != "http" or scope.get("method") != "GET"
                or scope.get("path") != "/api/attach"):
            await self.app(scope, receive, send)
            return
        row: StreamResponse | None = None
        opened, closed, overflow = False, False, False

        def finish() -> None:
            nonlocal opened, closed
            closed = True
            if row is not None and opened:
                opened = False
                try:
                    self.registry.closed(row, overflow)
                except Exception:
                    self.registry.available = False

        async def observed_receive() -> Message:
            message = await receive()
            if message["type"] == "http.disconnect":
                finish()
            return message

        async def observed_send(message: Message) -> None:
            nonlocal row, opened, overflow
            await send(message)
            if closed:
                return
            try:
                if message["type"] == "http.response.start" and message["status"] == 200:
                    content_types = [value for name, value in message.get("headers", [])
                                     if name.lower() == b"content-type"]
                    admission = scope.get(ADMISSION_SCOPE)
                    if (len(content_types) == 1
                            and content_types[0].split(b";", 1)[0].strip().lower() == b"text/event-stream"
                            and isinstance(admission, dict)
                            and all(isinstance(admission.get(key), str) and 0 < len(admission[key].encode("utf-8")) <= 256
                                    for key in ("job_id", "workflow_id", "run_id"))):
                        row = StreamResponse(str(uuid.uuid4()), admission["job_id"],
                                             admission["workflow_id"], admission["run_id"], time.time())
                        opened = True
                        overflow = not self.registry.opened(row)
                elif message["type"] == "http.response.body" and opened and row is not None:
                    if message.get("body", b""):
                        self.registry.delivered(row)
            except Exception:
                self.registry.available = False
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                finish()

        try:
            await self.app(scope, observed_receive, observed_send)
        finally:
            finish()
