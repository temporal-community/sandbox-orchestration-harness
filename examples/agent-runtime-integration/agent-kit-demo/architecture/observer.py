"""Serve a loopback architecture view using read-only Docker and application observations."""

from __future__ import annotations

import argparse
import base64
from collections import deque
from dataclasses import dataclass, field
from functools import partial
import http.client
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import socket
import threading
import time
from urllib.parse import parse_qs, quote, urlparse
from urllib.request import urlopen
import uuid

PAGE_CAPABILITY = "architecture-page-sse/v1"
HISTORY_SOURCE = "temporal-history-v1"


@dataclass
class HistoryCursor:
    """One exact-run history source; reconnect must establish a fresh backfill boundary."""

    workflow_id: str
    run_id: str
    role: str
    job_id: str
    cursor: int = 0
    primed: bool = False
    available: bool = False
    reason: str = "connecting"
    seen: dict[int, str] = field(default_factory=dict)

    def snapshot(self):
        return {"source": HISTORY_SOURCE, "workflow_id": self.workflow_id, "run_id": self.run_id,
                "role": self.role, "job_id": self.job_id, "cursor": self.cursor,
                "caught_up": self.primed, "available": self.available, "reason": self.reason,
                "query_observation": "unavailable-history-does-not-record-queries"}


class Docker(http.client.HTTPConnection):
    """Restrict requests to the Docker read APIs used by the observer."""

    def __init__(self, path: str, timeout: int = 10):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)

    def get(self, path: str):
        """Return a GET response; reject all paths outside the read allowlist."""
        if not re.fullmatch(r"/(?:containers/json|containers/[a-f0-9]+/(?:json|top)|exec/[a-f0-9]+/json|networks|events)(?:\?.*)?", path):
            raise ValueError("Docker endpoint is outside the read allowlist")
        self.request("GET", path)
        response = self.getresponse()
        if response.status != 200:
            raise OSError(f"Docker returned {response.status}")
        return response


class Observer:
    """Retain deployment observations without changing application ownership."""

    def __init__(self, project: str, console_url: str, docker_socket: str, record: Path | None,
                 *, console_transport: str | None = None, public_origin: str | None = None):
        self.project, self.console_url, self.socket = project, console_url.rstrip("/"), docker_socket
        self.console_transport = (console_transport or console_url).rstrip("/")
        self.public_origin = public_origin
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.nodes, self.edges = {}, {}
        self.events = deque(maxlen=80)
        self.sources = {"docker": "connecting", "events": "connecting", "application": "connecting"}
        self.sequence = 0
        self.started = int(time.time())
        self.following = set()
        self.offsets = {}
        self.native_records = {}
        self.history_sources: dict[tuple[str, str], HistoryCursor] = {}
        self.primitive_events = deque(maxlen=256)
        self.event_keys = deque(maxlen=4096)
        self.record = record.open("a", encoding="utf-8", buffering=1) if record else None
        self.observer_id = str(uuid.uuid4())
        self.page_observations = deque(maxlen=64)

    def publish(self, source: str, action: str, identity: str, detail=None):
        """Append a source event and wake connected view clients under the state lock."""
        with self.changed:
            self.sequence += 1
            event = {"sequence": self.sequence, "observed_at": time.time(), "source": source,
                     "action": action, "id": identity, "detail": detail}
            self.events.append({key: value for key, value in event.items() if key != "detail"})
            if self.record:
                self.record.write(json.dumps({"event": event, "snapshot": self.snapshot()}) + "\n")
            self.changed.notify_all()

    def snapshot(self):
        """Return an independent JSON-safe view of the current observation state."""
        with self.lock:
            return json.loads(json.dumps({"project": self.project, "console_url": self.console_url,
                "sequence": self.sequence, "sources": self.sources, "nodes": list(self.nodes.values()),
                "edges": list(self.edges.values()), "events": list(self.events),
                "primitive_sources": [source.snapshot() for source in self.history_sources.values()],
                "primitive_events": list(self.primitive_events),
                "observer": {"id": self.observer_id, "pid": os.getpid(), "hostname": socket.gethostname(),
                             "public_origin": self.public_origin, "capability": PAGE_CAPABILITY}}))

    def observe_page(self, launch_id):
        """Retain a bounded fresh-page observation after its SSE bytes are flushed."""
        with self.lock:
            self.page_observations.append((launch_id, time.time()))
            self.publish("architecture page", "page SSE observed", launch_id)

    def page_ready(self, launch_id):
        """Return source identity for one observed page launch, without control effects."""
        with self.lock:
            observed = next((at for launch, at in reversed(self.page_observations) if launch == launch_id), None)
            return {"ready": observed is not None, "observed_at": observed, "launch_id": launch_id,
                    "project": self.project, "console_url": self.console_url, "observer_id": self.observer_id,
                    "capability": PAGE_CAPABILITY, "mode": "page-sse-observed"}

    def status(self, source, value):
        with self.lock:
            if self.sources.get(source) != value:
                self.sources[source] = value
                self.publish(source, value, source)

    def node(self, identity, kind, label, status, **detail):
        previous = self.nodes.get(identity, {})
        self.nodes[identity] = {**previous, "id": identity, "kind": kind, "label": label,
                                "status": status, **detail}

    def edge(self, source, target, label, observed=False):
        identity = f"{source}|{target}|{label}"
        self.edges[identity] = {"id": identity, "source": source, "target": target, "label": label,
            "last_activity": time.time() if observed else 0}

    def read_docker(self, path):
        connection = Docker(self.socket)
        try:
            return json.load(connection.get(path))
        finally:
            connection.close()

    def reconcile(self):
        """Poll inspect and process snapshots; preserve disappeared nodes as tombstones."""
        while True:
            try:
                networks = self.read_docker("/networks")
                admitted = {n["Name"] for n in networks if
                            n.get("Labels", {}).get("com.docker.compose.project") == self.project}
                # The native job network can be external to Compose.
                admitted.add(f"agent-kit-{self.project}")
                rows = self.read_docker("/containers/json?all=1")
                visible = []
                for row in rows:
                    labels = row.get("Labels", {})
                    member = bool(admitted.intersection(row.get("NetworkSettings", {}).get("Networks", {})))
                    admitted_job = any(n.get("job_id") == labels.get("native-demo.job") and n["kind"] == "workflow" for n in self.snapshot()["nodes"]) if labels.get("native-demo.job") else False
                    if labels.get("com.docker.compose.project") == self.project or (labels.get("native-demo.job") and (member or admitted_job)):
                        visible.append(row)
                with self.lock:
                    present = {r["Id"] for r in visible}
                    present_networks = {"network:" + n["Id"] for n in networks}
                    for node in list(self.nodes.values()):
                        if node["kind"] in ("container", "sandbox") and node["id"] not in present:
                            node["status"] = "destroy observed" if node.get("destroy_observation") else "absent at reconciliation"
                            node["absence_observed_at"] = time.time()
                        if node["kind"] == "network" and node["id"] not in present_networks:
                            node["status"] = "absent at reconciliation"
                    self.edges = {k: e for k, e in self.edges.items() if e["label"] != "network membership"}
                for row in visible:
                    identity = row["Id"]
                    try:
                        info = self.read_docker(f"/containers/{identity}/json")
                    except OSError:
                        continue
                    labels = info["Config"].get("Labels") or {}
                    job = labels.get("native-demo.job", "")
                    with self.lock:
                        self.node(identity, "sandbox" if job else "container", info["Name"].lstrip("/"),
                            info["State"].get("Health", {}).get("Status", info["State"]["Status"]),
                            job_id=job, container_id=identity, service=labels.get("com.docker.compose.service", ""),
                            image=info["Config"]["Image"], pid=info["State"].get("Pid"), source="Docker inspect",
                            container_created_at=info.get("Created"),
                            mounts=[{"source": m["Source"], "destination": m["Destination"], "rw": m["RW"]} for m in info.get("Mounts", [])])
                        for name, network in info["NetworkSettings"]["Networks"].items():
                            if name in admitted:
                                nid = "network:" + (network.get("NetworkID") or name)
                                self.node(nid, "network", name, "present", source="Docker inspect")
                                self.edge(identity, nid, "network membership")
                        for mount in info.get("Mounts", []):
                            mid = f"mount:{identity}:{mount['Destination']}"
                            self.node(mid, "attachment", mount["Destination"], "mounted", container_id=identity, job_id=job,
                                      source="Docker inspect", path=mount["Source"], writable=mount["RW"])
                            self.edge(identity, mid, "mount attachment")
                    if job and info["State"]["Running"]:
                        try:
                            processes = self.read_docker(f"/containers/{identity}/top?ps_args=axo%20pid,ppid,comm")
                            with self.lock:
                                active = set()
                                for proc in processes.get("Processes", []):
                                    pid, ppid, command = proc[:3]
                                    key = f"process:{identity}:{pid}"
                                    active.add(key)
                                    self.node(key, "process", command, "observed", pid=pid, ppid=ppid, container_id=identity, job_id=job, source="Docker top snapshot")
                                    self.edge(identity, key, "process observed in sandbox")
                                for key, node in self.nodes.items():
                                    if node["kind"] == "process" and node.get("container_id") == identity and key not in active:
                                        node["status"] = "no longer observed"
                        except OSError:
                            pass
                with self.lock:
                    for node in self.nodes.values():
                        container = self.nodes.get(node.get("container_id"), {})
                        if node["kind"] in ("process", "attachment") and container.get("status") in ("destroy observed", "absent at reconciliation", "exited", "dead"):
                            node["status"] = "no longer observed with sandbox"
                    transports = [dict(node) for node in self.nodes.values() if node.get("exec_id")]
                for node in transports:
                    running = None
                    detail = {}
                    try:
                        if node.get("container_id") not in present:
                            running = False
                        else:
                            detail = self.read_docker(f"/exec/{node['exec_id']}/json")
                            process = detail.get("ProcessConfig", {})
                            args = process.get("arguments", [])
                            if process.get("entrypoint") != "/opt/native-demo/venv/bin/python" or len(args) != 2 or args[0] != "/opt/native-demo/bin/control.py":
                                raise ValueError("exec is not the native SDK transport command")
                            payload = json.loads(base64.b64decode(args[1]))
                            binding = payload.get("binding", {})
                            if (detail.get("ContainerID") != node["container_id"] or binding.get("container_id") != node["container_id"]
                                    or binding.get("job_id") != node["job_id"] or payload.get("op") not in ("launch", "attach")):
                                raise ValueError("exec identity differs from admitted transport")
                            if type(detail.get("Running")) is not bool:
                                raise ValueError("exec Running observation is missing")
                            running = detail["Running"]
                    except (OSError, ValueError, KeyError, http.client.HTTPException):
                        pass
                    with self.lock:
                        self.nodes[node["id"]].update(exec_running=running, exec_observed_at=time.time(),
                            status="exec running" if running is True else "exec ended" if running is False else "exec observation unavailable",
                            exec_inspect=detail)
                self.status("docker", "connected")
                self.publish("docker", "snapshot reconciled", self.project)
            except (OSError, ValueError, http.client.HTTPException) as error:
                self.status("docker", "disconnected: " + str(error))
            time.sleep(2)

    def docker_events(self):
        """Follow Docker lifecycle events from observer startup, including short jobs."""
        since = self.started
        while True:
            connection = Docker(self.socket, timeout=60)
            try:
                response = connection.get(f"/events?since={since}")
                self.status("events", "connected")
                while line := response.readline():
                    event = json.loads(line)
                    since = event.get("time", since)
                    actor = event.get("Actor", {})
                    attrs = actor.get("Attributes", {})
                    identity = actor.get("ID", "")
                    action = event.get("Action", "")
                    transition = action.split(":", 1)[0]
                    if not (transition in ("create", "start", "die", "destroy", "stop", "kill", "connect", "disconnect", "health_status", "exec_create", "exec_start", "exec_die")):
                        continue
                    event_key = (event.get("timeNano"), event.get("Type"), identity, action)
                    if event_key in self.event_keys:
                        continue
                    self.event_keys.append(event_key)
                    job = attrs.get("native-demo.job")
                    network_member = False
                    if job and event.get("Type") == "container" and action != "destroy":
                        try:
                            info = self.read_docker(f"/containers/{identity}/json")
                            network_member = f"agent-kit-{self.project}" in info["NetworkSettings"]["Networks"]
                        except (OSError, KeyError):
                            pass
                    with self.lock:
                        known = identity in self.nodes
                        project = attrs.get("com.docker.compose.project") == self.project
                        # Job admission is checked against its network or admitted application identity.
                        admitted_job = job and any(n.get("job_id") == job for n in self.nodes.values())
                        if not (known or project or admitted_job or network_member):
                            continue
                        if event.get("Type") == "container" and action.startswith("exec_") and job:
                            eid = "exec:" + attrs.get("execID", identity + ":" + str(event.get("timeNano")))
                            command = action.partition(":")[2].strip()
                            operation = ""
                            if "control.py " in command:
                                try:
                                    operation = json.loads(base64.b64decode(command.rsplit(" ", 1)[-1])).get("op", "")
                                except (ValueError, UnicodeError):
                                    pass
                            if operation in ("launch", "attach") or eid in self.nodes:
                                self.node(eid, "transport", "Docker exec " + (operation or "attachment"), transition,
                                          container_id=identity, job_id=job or "", source="Docker exec event", detail=attrs,
                                          exec_id=attrs.get("execID"), exec_running=False if transition == "exec_die" else None)
                                self.edge(eid, identity, "Docker exec event observed", observed=True)
                        elif event.get("Type") == "container" and not action.startswith("exec_"):
                            self.node(identity, "sandbox" if job else "container", attrs.get("name", identity[:12]),
                                      "destroy observed" if action == "destroy" else action, job_id=job or "", container_id=identity,
                                      service=attrs.get("com.docker.compose.service", ""), source="Docker event")
                            if action == "destroy":
                                self.nodes[identity]["destroy_observation"] = {"time": event.get("time"),
                                    "time_nano": event.get("timeNano"), "observed_at": time.time()}
                        self.publish("docker event", action, identity, event)
                raise OSError("Docker event stream ended")
            except (OSError, ValueError, http.client.HTTPException) as error:
                self.status("events", "disconnected: " + str(error))
            finally:
                connection.close()
            time.sleep(1)

    def app_json(self, path):
        with urlopen(self.console_transport + path, timeout=5) as response:
            return json.load(response)

    def application(self):
        """Read admitted identities and follow each native stream independently."""
        while True:
            try:
                sessions = self.app_json("/api/sessions")["sessions"]
                with self.lock:
                    for row in sessions:
                        identity = row["workflow_id"]
                        if row.get("closed") and row.get("created_at", 0) < self.started and identity not in self.nodes:
                            continue
                        detail = {key: value for key, value in row.items() if key != "label"}
                        self.node(identity, "workflow", row.get("label", identity), row["execution_status"], **detail, source="application admission")
                        for node in list(self.nodes.values()):
                            if node["kind"] == "sandbox" and node.get("job_id") == row["job_id"]:
                                self.edge(identity, node["id"], "job identity correlation")
                        current_stream = self.nodes.get("stream:" + identity, {})
                        stream_state = current_stream.get("status") if current_stream.get("run_id") == row["agent_run_id"] else None
                        needs_follow = not row.get("closed") or stream_state in ("disconnected", "incomplete")
                        if identity not in self.following and needs_follow and stream_state != "source-ended":
                            self.following.add(identity)
                            threading.Thread(target=self.native, args=(row,), daemon=True).start()
                self.status("application", "connected")
                self.publish("application", "sessions reconciled", self.project)
            except (OSError, ValueError, KeyError) as error:
                self.status("application", "disconnected: " + str(error))
            time.sleep(2)

    def accept_history(self, source: HistoryCursor, batch: dict):
        """Validate the history wire boundary before committing cursor or pulse facts."""
        if not isinstance(batch, dict):
            raise ValueError("invalid history batch")
        if (batch.get("source"), batch.get("workflow_id"), batch.get("run_id"), batch.get("role"), batch.get("job_id")) != (
                HISTORY_SOURCE, source.workflow_id, source.run_id, source.role, source.job_id):
            raise ValueError("history source or admitted exact-run identity mismatch")
        cursor = batch.get("next_event_id")
        rows = batch.get("events")
        if (type(batch.get("after_event_id")) is not int or batch["after_event_id"] != source.cursor
                or type(cursor) is not int or cursor < source.cursor
                or type(batch.get("caught_up")) is not bool or not isinstance(rows, list) or len(rows) > 128
                or not isinstance(batch.get("reason"), str) or len(batch["reason"]) > 128
                or (batch["caught_up"] and batch["reason"])
                or batch.get("query_observation") != "unavailable-history-does-not-record-queries"):
            raise ValueError("invalid history cursor or batch boundary")
        phases = {"Activity": {"scheduled", "started", "completed", "failed", "timed-out", "canceled", "cancel-requested"},
                  "Signal": {"received"}, "Update": {"accepted"}}
        previous = source.cursor
        accepted = []
        for fact in rows:
            if not isinstance(fact, dict):
                raise ValueError("invalid history primitive metadata")
            event_id = fact.get("event_id")
            primitive, phase = fact.get("primitive"), fact.get("phase")
            when = fact.get("event_time")
            if (type(event_id) is not int or event_id <= 0 or event_id > cursor
                    or not isinstance(primitive, str) or primitive not in phases or phase not in phases[primitive]
                    or not (type(when) is int or type(when) is float) or not math.isfinite(when)
                    or fact.get("association") not in ("known", "unknown")):
                raise ValueError("invalid history primitive metadata")
            for name in ("event_type", "name", "activity_id", "task_queue", "update_id"):
                if not isinstance(fact.get(name), str) or len(fact[name].encode()) > 256:
                    raise ValueError("invalid history metadata name")
            if type(fact.get("scheduled_event_id")) is not int or fact["scheduled_event_id"] < 0:
                raise ValueError("invalid history Activity association")
            fact = {name: fact[name] for name in ("event_id", "event_type", "event_time", "primitive", "phase",
                    "name", "activity_id", "scheduled_event_id", "task_queue", "update_id", "association")}
            encoded = json.dumps(fact, sort_keys=True)
            if event_id <= previous:
                if source.seen.get(event_id) == encoded:
                    continue
                raise ValueError("history event order or conflicting duplicate")
            previous = event_id
            accepted.append((fact, encoded))
        now = time.time()
        live = source.primed and batch["caught_up"]
        for fact, encoded in accepted:
            source.seen[fact["event_id"]] = encoded
            if len(source.seen) > 128:
                del source.seen[next(iter(source.seen))]
            self.primitive_events.append({**source.snapshot(), **fact,
                "observed_at": now, "historical": not live,
                "received_at": now if live and now-10 <= fact["event_time"] <= now+1 else 0})
        source.cursor = cursor
        source.primed = batch["caught_up"]
        source.available = batch["caught_up"]
        source.reason = batch.get("reason", "")
        self.publish("Temporal history", "metadata batch" if batch["caught_up"] else "incomplete scan", source.workflow_id)

    def primitive_history(self):
        """Poll at most four admitted sessions; this optional source never enters execution."""
        while True:
            rows = sorted((node for node in self.snapshot()["nodes"] if node["kind"] == "workflow"),
                          key=lambda row: row.get("created_at", 0), reverse=True)[:4]
            selected = set()
            for row in rows:
                for role in ("owner", "agent"):
                    workflow_id = row.get("owner_workflow_id") if role == "owner" else row["workflow_id"]
                    run_id = row.get("owner_run_id") if role == "owner" else row.get("agent_run_id")
                    if not workflow_id or not run_id:
                        continue
                    key = (workflow_id, run_id)
                    selected.add(key)
                    with self.lock:
                        source = self.history_sources.setdefault(key, HistoryCursor(workflow_id, run_id, role, row["job_id"]))
                    try:
                        batch = self.app_json(f"/demo/primitives/{quote(row['workflow_id'])}?role={role}&after_event_id={source.cursor}")
                        with self.lock:
                            self.accept_history(source, batch)
                    except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException) as error:
                        with self.lock:
                            source.primed = source.available = False
                            source.reason = "history observation unavailable: " + str(error)
                            self.publish("Temporal history", "source unavailable", workflow_id)
            with self.lock:
                self.history_sources = {key: source for key, source in self.history_sources.items() if key in selected}
                complete = all(source.available for source in self.history_sources.values())
            self.status("Temporal history", "connected (latest four sessions)" if complete and selected else
                        "incomplete or unavailable" if selected else "waiting for admitted runs")
            time.sleep(2)

    def native(self, row):
        """Animate only observed native records, retaining stream failure and offsets."""
        identity = row["workflow_id"]
        stream = "stream:" + identity
        terminal = False
        try:
            key = (identity, row["agent_run_id"])
            offset = self.offsets.get(key, 0)
            with urlopen(self.console_transport + f"/demo/native/{quote(identity)}?source=capture-v1&from_offset={offset}", timeout=30) as response:
                with self.lock:
                    known_gap = self.nodes.get(stream, {}).get("gap", False) if self.nodes.get(stream, {}).get("run_id") == row["agent_run_id"] else False
                    self.node(stream, "transport", "Native Workflow Stream", "source open", job_id=row["job_id"],
                              workflow_id=identity, run_id=row["agent_run_id"], source="native NDJSON", source_open=True, gap=known_gap)
                    self.publish("native stream", "source open", stream)
                for line in response:
                    item = json.loads(line)
                    with self.lock:
                        if (item.get("source"), item.get("workflow_id"), item.get("run_id")) != ("capture-v1", identity, row["agent_run_id"]):
                            raise ValueError("native capture source or exact-run identity mismatch")
                        if item.get("state") == "capture-status":
                            if (item.get("capture_state") not in ("open", "sealed", "incomplete", "unknown", "disabled")
                                    or type(item.get("gap")) is not bool
                                    or item.get("mirror_state") not in ("disabled", "pending", "caught-up", "undeliverable")):
                                raise ValueError("invalid native capture status")
                            self.nodes[stream].update(capture_state=item["capture_state"],
                                mirror_state=item["mirror_state"], gap=item["gap"] or self.nodes[stream].get("gap", False), delivery_source="capture-v1")
                            self.publish("native capture", "capture-status", stream, item)
                            continue
                        if "record" in item:
                            record = item["record"]
                            if record["workflow_id"] != identity or record["run_id"] != row["agent_run_id"]:
                                raise ValueError("native record identity mismatch")
                            if type(item.get("offset")) is not int or item["offset"] < 0:
                                raise ValueError("invalid native capture cursor")
                            stable = (record["run_id"], record["connection_id"], record["kind"], record["sequence"])
                            encoded = json.dumps(record, sort_keys=True)
                            seen = self.native_records.setdefault(key, {})
                            if stable in seen and seen[stable] != encoded:
                                raise ValueError("conflicting native observation replay")
                            if item["offset"] < self.offsets.get(key, 0):
                                if seen.get(stable) != encoded:
                                    raise ValueError("unknown native observation at old cursor")
                                continue
                            if item["offset"] != self.offsets.get(key, 0):
                                raise ValueError("native capture cursor gap")
                            self.offsets[key] = item["offset"] + 1
                            if stable in seen:
                                continue
                            seen[stable] = encoded
                            if len(seen) > 4096:
                                del seen[next(iter(seen))]
                            self.node(stream, "transport", "Native Workflow Stream", "record observed", workflow_id=identity,
                                      run_id=record["run_id"], job_id=row["job_id"], connection_id=record["connection_id"], offset=item["offset"], error="", source="native NDJSON",
                                      source_open=True, last_record_at=time.time(), last_record_kind=record["kind"])
                            self.edge(identity, stream, "native record observed", observed=True)
                            for node in list(self.nodes.values()):
                                if node["kind"] == "sandbox" and node.get("job_id") == row["job_id"]:
                                    self.edge(node["id"], stream, "correlated native record", observed=True)
                            self.publish("native stream", record["kind"], stream, item)
                        else:
                            state = item.get("state")
                            if state not in ("source-ended", "incomplete"):
                                raise ValueError("unknown native stream boundary")
                            if state == "source-ended" and (item.get("capture_state") != "sealed" or item.get("gap") is not False
                                                            or self.nodes[stream].get("gap", False)):
                                raise ValueError("native capture ended without a gap-free seal")
                            if state == "source-ended" and (type(item.get("next_offset")) is not int
                                                            or item["next_offset"] != self.offsets.get(key, 0)):
                                raise ValueError("native capture ended without matching its committed tail")
                            self.node(stream, "transport", "Native Workflow Stream", state, job_id=row["job_id"],
                                      workflow_id=identity, run_id=row["agent_run_id"], error=item.get("error", ""), source="native NDJSON", source_open=False)
                            self.publish("native stream", state, stream, item)
                            terminal = True
                            break
                if not terminal:
                    raise OSError("native stream ended without a source boundary")
        except (OSError, ValueError, KeyError, http.client.HTTPException) as error:
            with self.lock:
                self.node(stream, "transport", "Native Workflow Stream", "disconnected", error=str(error),
                          job_id=row["job_id"], workflow_id=identity, run_id=row["agent_run_id"], source="native NDJSON", source_open=False)
                self.publish("native stream", "disconnected", stream, str(error))
        finally:
            with self.lock:
                self.following.discard(identity)


class Handler(SimpleHTTPRequestHandler):
    """Serve compiled assets and read-only snapshot/SSE routes on loopback."""

    observer: Observer

    def send_json(self, value):
        """Return one read-only JSON observation without browser caching."""
        data = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = urlparse(self.path)
        if path.path == "/api/snapshot":
            self.send_json(self.observer.snapshot())
        elif path.path == "/api/browser-ready":
            launch = parse_qs(path.query).get("launch_id", [""])[0]
            try:
                if str(uuid.UUID(launch)) != launch:
                    raise ValueError("noncanonical launch")
            except ValueError:
                self.send_error(400, "launch_id must be a UUID")
                return
            self.send_json(self.observer.page_ready(launch))
        elif path.path == "/api/events":
            reference = urlparse(self.headers.get("Referer", ""))
            launch = parse_qs(reference.query).get("architecture_launch", [""])[0]
            try:
                origin = self.observer.public_origin
                same_origin = (f"{reference.scheme}://{reference.netloc}" == origin if origin else
                    isinstance(self.server, ThreadingHTTPServer) and reference.scheme == "http"
                    and reference.hostname in ("127.0.0.1", "localhost", "::1")
                    and reference.port == self.server.server_port)
                if (not same_origin or reference.path != "/"
                        or str(uuid.UUID(launch)) != launch):
                    launch = ""
            except ValueError:
                launch = ""
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            sequence = -1
            try:
                while True:
                    with self.observer.changed:
                        self.observer.changed.wait_for(lambda: self.observer.sequence != sequence, timeout=10)
                        snapshot = self.observer.snapshot()
                        sequence = snapshot["sequence"]
                    self.wfile.write(("data: " + json.dumps(snapshot) + "\n\n").encode())
                    self.wfile.flush()
                    if launch:
                        self.observer.observe_page(launch)
                        launch = ""
            except (BrokenPipeError, ConnectionResetError):
                pass
        elif path.path == "/" or path.path.startswith("/assets/"):
            super().do_GET()
        else:
            self.send_error(404)


def main():
    """Start the observer before stack startup to retain its full Docker lifecycle."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--console-url", default="http://127.0.0.1:18031")
    parser.add_argument("--console-transport", choices=("http://console:8000",),
                        help="explicit Compose-only console transport; public identity stays loopback")
    parser.add_argument("--public-origin", help="exact browser-facing loopback HTTP origin")
    parser.add_argument("--listen", choices=("127.0.0.1", "0.0.0.0"), default="127.0.0.1")
    parser.add_argument("--socket", default="/var/run/docker.sock")
    parser.add_argument("--port", type=int, default=18032)
    parser.add_argument("--record", type=Path)
    args = parser.parse_args()
    if not loopback_origin(args.console_url):
        parser.error("console URL must use HTTP on loopback")
    if args.public_origin and not loopback_origin(args.public_origin):
        parser.error("public origin must be an HTTP loopback origin")
    if args.listen == "0.0.0.0" and (not args.console_transport or not args.public_origin):
        parser.error("Compose listen requires explicit console transport and public origin")
    dist = Path(__file__).resolve().parent / "dist"
    if not (dist / "index.html").is_file():
        parser.error("build the architecture assets with npm ci && npm run build first")
    if args.record:
        args.record.parent.mkdir(parents=True, exist_ok=True)
    Handler.observer = Observer(args.project, args.console_url, args.socket, args.record,
                               console_transport=args.console_transport, public_origin=args.public_origin)
    for method in (Handler.observer.docker_events, Handler.observer.reconcile, Handler.observer.application, Handler.observer.primitive_history):
        threading.Thread(target=method, daemon=True).start()
    server = ThreadingHTTPServer((args.listen, args.port), partial(Handler, directory=str(dist)))
    print(f"Architecture observer: http://127.0.0.1:{args.port}", flush=True)
    server.serve_forever()


def loopback_origin(value):
    """Accept only a public loopback HTTP origin, without credentials or routes."""
    try:
        parsed = urlparse(value)
        return (parsed.scheme == "http" and parsed.hostname in ("127.0.0.1", "localhost", "::1")
                and parsed.port is not None and 1 <= parsed.port <= 65535 and not parsed.username
                and not parsed.password and not parsed.path and not parsed.query and not parsed.fragment)
    except ValueError:
        return False


if __name__ == "__main__":
    main()
