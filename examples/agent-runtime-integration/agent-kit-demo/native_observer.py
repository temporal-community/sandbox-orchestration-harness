"""Publish original native records on the admitted agent's application topic."""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Literal, TYPE_CHECKING
import uuid
import logging

from temporalio import activity
from temporalio.claude_agent_sdk import Output
from temporal_agent_kit.ai_sdks.claude_agent_sdk import AgentKitConnectionHooks

if TYPE_CHECKING:
    from native_capture import CaptureService

NATIVE_TOPIC = "native_claude_records_v1"


@dataclass(frozen=True)
class NativeRecord:
    """Retain source identity and original JSON independently of console event mapping.

    Sequence numbers count observations on one connection, including repeated values.
    Input records contain original user JSON from SDK transport writes.
    """

    kind: Literal["input", "output"]
    workflow_id: str
    run_id: str
    connection_id: str
    sequence: int
    query_context_json: str
    message_json: str


class NativeObserverHooks(AgentKitConnectionHooks):
    """Compose native publication with the pinned console hook on each connection."""

    capture_service: CaptureService | None = None

    def __init__(self) -> None:
        """Create independent connection identity without replacing SDK lifecycle state."""
        super().__init__()
        self.connection_id = str(uuid.uuid4())
        self.sequence = 0

    async def on_message(self, message: Output, query_context: Any) -> None:
        """Isolate optional capture then preserve stock awaited handling."""
        service = self.capture_service
        identity: tuple[str, str] | None = None
        try:
            if service is not None and service.policy != "disabled":
                info = activity.info()
                if info.workflow_id is None or info.workflow_run_id is None:
                    raise RuntimeError("native observation requires an owning Workflow run")
                identity = (info.workflow_id, info.workflow_run_id)
                self.sequence += 1
                record = NativeRecord("output", info.workflow_id, info.workflow_run_id,
                                      self.connection_id, self.sequence,
                                      json.dumps(query_context, ensure_ascii=False),
                                      json.dumps(message, ensure_ascii=False))
                await service.capture(record)
        except Exception:
            if service is not None and service.policy == "required":
                raise
            if service is not None and identity is not None:
                service.degraded(*identity)
            logging.getLogger(__name__).exception("optional native formatting/capture failed")
        await super().on_message(message, query_context)


def observer_hooks(service: CaptureService | None) -> type[NativeObserverHooks]:
    """Bind one explicit worker service without modifying SDK global state."""
    class BoundObserverHooks(NativeObserverHooks):
        capture_service = service
    return BoundObserverHooks
