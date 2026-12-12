"""Publish original native records on the admitted agent's application topic."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from typing import Any, Literal
import uuid

from temporalio import activity
from temporalio.claude_agent_sdk import Output
from temporalio.contrib.workflow_streams import WorkflowStreamClient
from temporal_agent_kit.ai_sdks.claude_agent_sdk import AgentKitConnectionHooks

NATIVE_TOPIC = "native_claude_records_v1"


@dataclass(frozen=True)
class NativeRecord:
    """Retain source identity and original JSON independently of console event mapping.

    Sequence numbers count observations on one connection, including repeated values.
    Input records contain the application's exact sent prompt, not native output.
    Launch association requires correlation with the existing transport archive.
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

    def __init__(self) -> None:
        """Create independent connection identity without replacing SDK lifecycle state."""
        super().__init__()
        self.connection_id = str(uuid.uuid4())
        self.sequence = 0
        self.publisher: WorkflowStreamClient | None = None

    async def on_message(self, message: Output, query_context: Any) -> None:
        """Confirm the original parsed record on the stream before stock mapping.

        Publication failure fails the read Activity. Closing the outside observer
        does not affect publication or native execution. This callback cannot see
        malformed stdout bytes discarded by the SDK parser before observation.
        """
        info = activity.info()
        if info.workflow_id is None or info.workflow_run_id is None:
            raise RuntimeError("native observation requires an owning Workflow run")
        if self.publisher is None:
            self.publisher = WorkflowStreamClient.from_within_activity()
        self.sequence += 1
        record = NativeRecord("output", info.workflow_id, info.workflow_run_id,
                              self.connection_id, self.sequence,
                              json.dumps(query_context, ensure_ascii=False),
                              json.dumps(message, ensure_ascii=False))
        self.publisher.topic(NATIVE_TOPIC, type=NativeRecord).publish(record)
        await asyncio.wait_for(self.publisher.flush(), timeout=10)
        await super().on_message(message, query_context)
