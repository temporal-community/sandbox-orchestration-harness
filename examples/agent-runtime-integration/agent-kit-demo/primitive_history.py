"""Bounded, payload-free metadata from admitted exact-run Temporal histories."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import timedelta
import time

from temporalio.api.history.v1 import HistoryEvent
from temporalio.api.enums.v1 import TaskQueueKind
from temporalio.client import Client

SOURCE = "temporal-history-v1"
PAGE_SIZE = 256
MAX_PAGES = 16
MAX_EVENTS = PAGE_SIZE * MAX_PAGES
MAX_FACTS = 128
SCAN_SECONDS = 5


@dataclass(frozen=True)
class PrimitiveFact:
    """One server-recorded operation fact, never a packet or client attempt."""

    event_id: int
    event_type: str
    event_time: float
    primitive: str
    phase: str
    name: str
    activity_id: str = ""
    scheduled_event_id: int = 0
    task_queue: str = ""
    update_id: str = ""
    association: str = "known"
    scheduled_task_queue: str = ""
    started_event_id: int = 0
    worker_identity: str = ""


@dataclass(frozen=True)
class HistoryBatch:
    """Event-ID cursor over a bounded scan; incomplete is never an empty success."""

    workflow_id: str
    run_id: str
    after_event_id: int
    next_event_id: int
    caught_up: bool
    reason: str
    events: tuple[PrimitiveFact, ...]
    source: str = SOURCE
    query_observation: str = "unavailable-history-does-not-record-queries"

    def json(self) -> dict:
        return asdict(self)


def metadata_name(value: str) -> str:
    """Reject unbounded names instead of silently changing operation identities."""
    if len(value.encode("utf-8")) > 256:
        raise ValueError("history metadata name exceeds observation bound")
    return value


def project_event(event: HistoryEvent, schedules: dict[int, tuple[str, str, str]],
                  workflow_tasks: dict[int, tuple[str, str]] | None = None,
                  workflow_queue: str = "") -> PrimitiveFact | None:
    """Project known history attributes without reading arguments or payloads."""
    field = event.WhichOneof("attributes")
    when = event.event_time.seconds + event.event_time.nanos / 1_000_000_000
    workflow_tasks = workflow_tasks if workflow_tasks is not None else {}
    if field == "workflow_task_scheduled_event_attributes":
        queue = event.workflow_task_scheduled_event_attributes.task_queue
        scheduled = metadata_name(queue.name)
        normal = (metadata_name(queue.normal_name) or workflow_queue
                  if queue.kind == TaskQueueKind.TASK_QUEUE_KIND_STICKY else scheduled)
        workflow_tasks[event.event_id] = (normal, scheduled)
        return PrimitiveFact(event.event_id, field, when, primitive="WorkflowTask", phase="scheduled", name="Workflow Task",
                             task_queue=normal, scheduled_task_queue=scheduled, scheduled_event_id=event.event_id,
                             association="known" if normal else "unknown")
    workflow_phases = {"workflow_task_started_event_attributes": "started",
                       "workflow_task_completed_event_attributes": "completed",
                       "workflow_task_failed_event_attributes": "failed",
                       "workflow_task_timed_out_event_attributes": "timed-out"}
    if field is not None and field in workflow_phases:
        attributes = getattr(event, field)
        scheduled = attributes.scheduled_event_id
        normal, queue = workflow_tasks.get(scheduled, ("", ""))
        return PrimitiveFact(event.event_id, field, when, primitive="WorkflowTask", phase=workflow_phases[field], name="Workflow Task",
                             task_queue=normal, scheduled_task_queue=queue, scheduled_event_id=scheduled,
                             started_event_id=event.event_id if workflow_phases[field] == "started" else attributes.started_event_id,
                             worker_identity=metadata_name(getattr(attributes, "identity", "")),
                             association="known" if normal else "unknown")
    if field == "activity_task_scheduled_event_attributes":
        attributes = event.activity_task_scheduled_event_attributes
        association = (metadata_name(attributes.activity_type.name), metadata_name(attributes.activity_id),
                       metadata_name(attributes.task_queue.name))
        schedules[event.event_id] = association
        return PrimitiveFact(event.event_id, field, when, primitive="Activity", phase="scheduled", name=association[0],
                             activity_id=association[1], scheduled_event_id=event.event_id, task_queue=association[2],
                             scheduled_task_queue=association[2])
    phases = {"activity_task_started_event_attributes": "started",
              "activity_task_completed_event_attributes": "completed",
              "activity_task_failed_event_attributes": "failed",
              "activity_task_timed_out_event_attributes": "timed-out",
              "activity_task_canceled_event_attributes": "canceled",
              "activity_task_cancel_requested_event_attributes": "cancel-requested"}
    if field is not None and field in phases:
        scheduled = getattr(event, field).scheduled_event_id
        association = schedules.get(scheduled)
        name, activity_id, queue = association or ("", "", "")
        return PrimitiveFact(event.event_id, field, when, primitive="Activity", phase=phases[field], name=name,
                             activity_id=activity_id, scheduled_event_id=scheduled, task_queue=queue,
                             scheduled_task_queue=queue,
                             started_event_id=event.event_id if phases[field] == "started" else getattr(getattr(event, field), "started_event_id", 0),
                             worker_identity=metadata_name(getattr(getattr(event, field), "identity", "")),
                             association="known" if association else "unknown")
    if field == "workflow_execution_signaled_event_attributes":
        return PrimitiveFact(event.event_id, field, when, primitive="Signal", phase="received",
                             name=metadata_name(event.workflow_execution_signaled_event_attributes.signal_name))
    if field == "workflow_execution_update_accepted_event_attributes":
        request = event.workflow_execution_update_accepted_event_attributes.accepted_request
        return PrimitiveFact(event.event_id, field, when, primitive="Update", phase="accepted",
                             name=metadata_name(request.input.name), update_id=metadata_name(request.meta.update_id))
    return None


async def history_batch(client: Client, workflow_id: str, run_id: str, after_event_id: int) -> HistoryBatch:
    """Read one exact run within page, event, fact and elapsed-time budgets.

    Scans begin at event one to recover Activity associations. Final page tokens
    do not establish a reusable live tail. Histories beyond the scan bound remain
    explicitly incomplete; this observer does not add a retained paging service.
    """
    if not workflow_id or not run_id or type(after_event_id) is not int or after_event_id < 0:
        raise ValueError("history requires an exact run and nonnegative event-ID cursor")
    iterator = client.get_workflow_handle(workflow_id, run_id=run_id).fetch_history_events(
        page_size=PAGE_SIZE, rpc_timeout=timedelta(seconds=2))
    schedules: dict[int, tuple[str, str, str]] = {}
    workflow_tasks: dict[int, tuple[str, str]] = {}
    workflow_queue = ""
    facts: list[PrimitiveFact] = []
    scanned = 0
    cursor = after_event_id
    deadline = time.monotonic() + SCAN_SECONDS
    for _ in range(MAX_PAGES):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "scan-time-limit", tuple(facts))
        await asyncio.wait_for(iterator.fetch_next_page(), timeout=min(2, remaining))
        page = iterator.current_page
        if page is None:
            return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "invalid-history-page", tuple(facts))
        for event in page:
            if scanned >= MAX_EVENTS:
                return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "history-scan-limit", tuple(facts))
            if time.monotonic() >= deadline:
                return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "scan-time-limit", tuple(facts))
            if event.event_id != scanned + 1:
                return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "history-event-ID-gap", tuple(facts))
            scanned = event.event_id
            if event.WhichOneof("attributes") == "workflow_execution_started_event_attributes":
                workflow_queue = metadata_name(event.workflow_execution_started_event_attributes.task_queue.name)
            fact = project_event(event, schedules, workflow_tasks, workflow_queue)
            if event.event_id <= after_event_id:
                continue
            cursor = event.event_id
            if fact:
                facts.append(fact)
                if len(facts) == MAX_FACTS:
                    return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "fact-batch-limit", tuple(facts))
        if not iterator.next_page_token:
            if scanned == 0:
                return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "empty-history-unavailable", tuple(facts))
            if after_event_id > scanned:
                return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "cursor-ahead-of-history", tuple(facts))
            return HistoryBatch(workflow_id, run_id, after_event_id, cursor, True, "", tuple(facts))
    return HistoryBatch(workflow_id, run_id, after_event_id, cursor, False, "history-scan-limit", tuple(facts))
