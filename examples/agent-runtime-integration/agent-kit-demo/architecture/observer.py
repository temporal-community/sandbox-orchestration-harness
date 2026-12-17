"""Serve a loopback architecture view using read-only Docker and application observations."""

from __future__ import annotations

import argparse
import base64
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
import http.client
import ipaddress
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
SUBSCRIPTION_SOURCE = "native-subscriptions-v1"
MODEL_SOURCE = "synthetic-model-http-v1"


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
                 *, console_transport: str | None = None, public_origin: str | None = None,
                 terminal_transport: str | None = None):
        self.project, self.console_url, self.socket = project, console_url.rstrip("/"), docker_socket
        self.console_transport = (console_transport or console_url).rstrip("/")
        self.terminal_transport = (terminal_transport or ("http://terminal:8002" if console_transport else "http://127.0.0.1:18033")).rstrip("/")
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
        self.native_sources = {}
        self.history_sources: dict[tuple[str, str], HistoryCursor] = {}
        self.subscription_instance = None
        self.subscription_generations = {}
        self.ingress_instance = None
        self.ingress_seen = {}
        self.ingress_observed_at = 0
        self.admissions = []
        self.model_instance = None
        self.model_observed_at = 0
        self.model_counters = {}
        self.model_response_ids = {}
        self.model_response_owners = {}
        self.primitive_events = deque(maxlen=256)
        self.workflow_stream = {"available": False, "subscriptions": []}
        self.workflow_stream_generations = {}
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
                "workflow_stream": self.workflow_stream,
                "model_correlations": [{"response_id": identity, "ambiguous": binding is None,
                    **({"workflow_id": binding[0], "run_id": binding[1], "connection_id": binding[2]} if binding else {})}
                    for identity, binding in self.model_response_ids.items()],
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
                inspected = []
                for row in visible:
                    try:
                        info = self.read_docker(f"/containers/{row['Id']}/json")
                        inspected.append((row["Id"], info, time.time()))
                    except OSError:
                        continue
                # Publish endpoint membership together; readers retain fresh prior facts during I/O.
                with self.lock:
                    present = {r["Id"] for r in visible}
                    process_containers = {identity for identity, info, _ in inspected
                        if (info["Config"].get("Labels") or {}).get("native-demo.job") and info["State"]["Running"]}
                    present_networks = {"network:" + n["Id"] for n in networks}
                    for node in list(self.nodes.values()):
                        if node["kind"] == "process" and node.get("container_id") not in process_containers:
                            node["process_available"] = False
                        if node["kind"] in ("container", "sandbox"):
                            node.update(address_observed_at=0, endpoint_addresses=[])
                        if node["kind"] in ("container", "sandbox") and node["id"] not in present:
                            node["status"] = "destroy observed" if node.get("destroy_observation") else "absent at reconciliation"
                            node["absence_observed_at"] = time.time()
                        if node["kind"] == "network" and node["id"] not in present_networks:
                            node["status"] = "absent at reconciliation"
                    self.edges = {k: e for k, e in self.edges.items() if e["label"] != "network membership"}
                    for identity, info, observed_at in inspected:
                        labels = info["Config"].get("Labels") or {}
                        job = labels.get("native-demo.job", "")
                        self.node(identity, "sandbox" if job else "container", info["Name"].lstrip("/"),
                            info["State"].get("Health", {}).get("Status", info["State"]["Status"]),
                            job_id=job, container_id=identity, service=labels.get("com.docker.compose.service", ""),
                            image=info["Config"]["Image"], pid=info["State"].get("Pid"), source="Docker inspect",
                            container_created_at=info.get("Created"),
                            address_observed_at=observed_at,
                            endpoint_addresses=[{"address": str(ipaddress.ip_address(network[field])),
                                "network_id": network["NetworkID"], "network": name}
                                for name, network in info["NetworkSettings"]["Networks"].items() if name in admitted and network.get("NetworkID")
                                for field in ("IPAddress", "GlobalIPv6Address") if network.get(field)],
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
                for identity, info, _ in inspected:
                    job = (info["Config"].get("Labels") or {}).get("native-demo.job", "")
                    if job and info["State"]["Running"]:
                        try:
                            processes = self.read_docker(f"/containers/{identity}/top?ps_args=axo%20pid,ppid,comm")
                            with self.lock:
                                active = set()
                                for proc in processes.get("Processes", []):
                                    pid, ppid, command = proc[:3]
                                    key = f"process:{identity}:{pid}"
                                    active.add(key)
                                    self.node(key, "process", command, "observed", pid=pid, ppid=ppid, container_id=identity, job_id=job,
                                              process_available=True, source="Docker top snapshot")
                                    self.edge(identity, key, "process observed in sandbox")
                                for key, node in self.nodes.items():
                                    if node["kind"] == "process" and node.get("container_id") == identity and key not in active:
                                        node["status"] = "no longer observed"
                                        node["process_available"] = False
                        except (OSError, ValueError, http.client.HTTPException):
                            with self.lock:
                                for node in self.nodes.values():
                                    if node["kind"] == "process" and node.get("container_id") == identity:
                                        node["process_available"] = False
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
                with self.lock:
                    for node in self.nodes.values():
                        if node["kind"] == "process":
                            node["process_available"] = False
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

    def accept_workflow_stream(self, batch):
        """Bind stock SSE response metadata to its observed API container and admission.

        The admitted run is an application relationship. The stock latest-handle
        client does not expose each accepted Temporal poll run at this boundary.
        A fresh inspection establishes the immutable container/process binding.
        Fresh same-process HTTP membership maintains it across topology scans.
        """
        now = time.time()
        if not isinstance(batch, dict):
            raise ValueError("invalid Workflow Stream HTTP snapshot")
        rows, observed = batch.get("subscriptions"), batch.get("observed_at")
        if (batch.get("source") != "workflow-stream-http-v1" or batch.get("complete") is not True
                or not isinstance(batch.get("instance_id"), str) or not 0 < len(batch["instance_id"]) <= 256
                or not isinstance(batch.get("hostname"), str) or not batch["hostname"]
                or not (type(observed) is int or type(observed) is float) or not math.isfinite(observed) or not -1 <= now-observed <= 5
                or not isinstance(rows, list) or len(rows) > 128):
            raise ValueError("incomplete or stale Workflow Stream HTTP snapshot")
        servers = [node for node in self.nodes.values() if node["kind"] == "container"
                   and node.get("service") == "console" and node.get("status") in ("running", "healthy")
                   and batch["hostname"] in (node["id"], node["id"][:12])]
        if self.sources.get("docker") != "connected" or self.sources.get("application") != "connected" or len(servers) != 1:
            raise ValueError("Workflow Stream API container or admission unavailable")
        server = servers[0]
        created = datetime.fromisoformat(server["container_created_at"].replace("Z", "+00:00")).timestamp()
        admissions = {row["workflow_id"]: row for row in self.admissions}
        binding = self.workflow_stream.get("binding", {})
        same = (self.workflow_stream.get("available") is True
                and self.workflow_stream.get("instance_id") == batch["instance_id"]
                and binding.get("instance_id") == batch["instance_id"]
                and binding.get("container_id") == server["id"]
                and binding.get("hostname") == batch["hostname"]
                and binding.get("container_created_at") == server["container_created_at"])
        if not same:
            inspected = server.get("address_observed_at")
            if (not (type(inspected) is int or type(inspected) is float) or not math.isfinite(inspected)
                    or not 0 <= now-inspected <= 5):
                raise ValueError("Workflow Stream initial container observation unavailable")
            binding = {"instance_id": batch["instance_id"], "container_id": server["id"],
                       "hostname": batch["hostname"], "container_created_at": server["container_created_at"],
                       "docker_observed_at": inspected}
        if same and observed < self.workflow_stream["observed_at"]:
            raise ValueError("Workflow Stream observation time regressed")
        normalized, generations, identities = [], {}, set()
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("invalid Workflow Stream HTTP membership")
            for name in ("subscription_id", "job_id", "workflow_id", "run_id"):
                if not isinstance(row.get(name), str) or not 0 < len(row[name].encode()) <= 256:
                    raise ValueError("invalid Workflow Stream membership identity")
            identity, generation = row["subscription_id"], row.get("body_generation")
            admission = admissions.get(row["workflow_id"])
            opened, activity = row.get("opened_at"), row.get("last_body_at")
            if (identity in identities or not admission or row["job_id"] != admission.get("job_id")
                    or row["run_id"] != admission.get("agent_run_id") or row.get("response_open") is not True
                    or type(generation) is not int or not 0 <= generation <= 2**53-1
                    or not (type(opened) is int or type(opened) is float) or not math.isfinite(opened) or not created <= opened <= observed+1
                    or not (type(activity) is int or type(activity) is float) or not math.isfinite(activity)
                    or not (activity == 0 and generation == 0 or generation > 0 and opened <= activity <= observed+1)):
                raise ValueError("Workflow Stream membership differs from admitted response")
            identities.add(identity)
            previous = self.workflow_stream_generations.get(identity) if same else None
            if previous is not None and (generation < previous[0] or activity < previous[1]):
                raise ValueError("Workflow Stream body counter regressed")
            pulse = previous is not None and generation > previous[0] and previous[1] <= activity and -1 <= now-activity <= 5
            normalized.append({name: row[name] for name in ("subscription_id", "job_id", "workflow_id", "run_id",
                "response_open", "opened_at", "body_generation", "last_body_at")} | {"received_at": now if pulse else 0})
            generations[identity] = (generation, activity)
        self.workflow_stream = {"source": batch["source"], "available": True, "complete": True, "instance_id": batch["instance_id"],
            "observed_at": observed, "server_container_id": server["id"], "binding": binding, "subscriptions": normalized}
        self.workflow_stream_generations = generations
        self.status("Workflow Stream HTTP", "connected")
        self.publish("Workflow Stream HTTP", "stock response membership", self.project)

    def workflow_stream_observations(self):
        """Read bounded optional stock HTTP membership without extra Temporal calls."""
        while True:
            try:
                with urlopen(self.console_transport + "/demo/workflow-stream-observations", timeout=5) as response:
                    body = response.read(256 * 1024 + 1)
                if len(body) > 256 * 1024:
                    raise ValueError("Workflow Stream HTTP metadata exceeds bound")
                batch = json.loads(body)
                with self.lock:
                    self.accept_workflow_stream(batch)
            except (OSError, ValueError, KeyError, TypeError, OverflowError, http.client.HTTPException) as error:
                with self.lock:
                    self.workflow_stream = {"available": False, "subscriptions": []}
                    self.workflow_stream_generations = {}
                    self.status("Workflow Stream HTTP", "unavailable: " + str(error))
            time.sleep(2)

    def accept_sessions(self, batch):
        """Apply one authoritative full admission feed snapshot and resume native reads."""
        sessions = batch.get("sessions")
        if (not isinstance(sessions, list) or len(sessions) > 128 or batch.get("next_page_token")
                or any(not isinstance(row, dict) or not all(isinstance(row.get(key), str) and row[key]
                    for key in ("workflow_id", "job_id", "execution_status"))
                    or row.get("agent_run_id") is not None and not isinstance(row["agent_run_id"], str) for row in sessions)
                or len({row["workflow_id"] for row in sessions}) != len(sessions)):
            raise ValueError("admission snapshot is incomplete or invalid")
        with self.lock:
            self.admissions = sessions
            admitted = {row["workflow_id"] for row in sessions}
            for node in self.nodes.values():
                if node["kind"] == "workflow":
                    node["admission_available"] = node["id"] in admitted
            for row in sessions:
                identity = row["workflow_id"]
                if row.get("closed") and row.get("created_at", 0) < self.started and identity not in self.nodes:
                    continue
                detail = {key: value for key, value in row.items() if key != "label"}
                self.node(identity, "workflow", row.get("label", identity), row["execution_status"], **detail,
                          admission_available=True, source="application admission")
                for node in list(self.nodes.values()):
                    if node["kind"] == "sandbox" and node.get("job_id") == row["job_id"]:
                        self.edge(identity, node["id"], "job identity correlation")
            self.follow_admissions()
            self.status("application", "connected")
            self.publish("application", "admission snapshot", self.project)

    def follow_admissions(self):
        """Retry incomplete native responses from retained admissions without listing sessions."""
        with self.lock:
            for row in self.admissions:
                identity = row["workflow_id"]
                if identity not in self.nodes or not row.get("agent_run_id"):
                    continue
                current = self.nodes.get("stream:" + identity, {})
                state = current.get("status") if current.get("run_id") == row["agent_run_id"] else None
                if (identity not in self.following and state != "source-ended"
                        and (not row.get("closed") or state in ("disconnected", "incomplete"))):
                    self.following.add(identity)
                    threading.Thread(target=self.native, args=(dict(row),), daemon=True).start()

    def read_admission_events(self, response):
        """Consume bounded SSE frames; malformed or partial snapshots require reconnect."""
        event, data, size = "", [], 0
        while True:
            raw = response.readline(1024 * 1024 + 1)
            if not raw:
                raise OSError("admission feed ended")
            if len(raw) > 1024 * 1024:
                raise ValueError("admission frame exceeds limit")
            line = raw.decode("utf-8").rstrip("\r\n")
            if not line:
                if data:
                    if event != "sessions":
                        raise ValueError("unknown admission frame")
                    self.accept_sessions(json.loads("\n".join(data)))
                event, data, size = "", [], 0
            elif line.startswith(":"):
                continue
            elif line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                size += len(raw)
                if size > 1024 * 1024:
                    raise ValueError("admission frame exceeds limit")
                data.append(line[5:].lstrip(" "))

    def application(self):
        """Follow the application admission SSE; no repeated session listing or Describe."""
        while True:
            try:
                with urlopen(self.console_transport + "/demo/admissions/events", timeout=30) as response:
                    self.read_admission_events(response)
            except (OSError, ValueError, KeyError, TypeError, UnicodeError, http.client.HTTPException) as error:
                self.status("application", "disconnected: " + str(error))
                self.invalidate_subscriptions("application admission unavailable")
            time.sleep(1)

    def terminal_observations(self):
        """Read optional response/POST facts independently of the admission SSE lifetime."""
        while True:
            try:
                with urlopen(self.terminal_transport + "/demo/native-subscriptions", timeout=5) as response:
                    batch = json.load(response)
                with self.lock:
                    if self.sources.get("application") != "connected":
                        raise ValueError("application admission unavailable")
                    self.accept_subscriptions(batch, self.admissions)
                    self.accept_ingress(batch, self.admissions)
                    self.follow_admissions()
            except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException) as error:
                self.invalidate_subscriptions(str(error))
                with self.lock:
                    self.ingress_instance, self.ingress_seen, self.ingress_observed_at = None, {}, 0
                    for node in self.nodes.values():
                        if node["kind"] == "ingress-request":
                            node.update(source_available=False, source_open=False, last_activity_at=0)
                    self.status("native ingress", "disconnected: " + str(error))
            time.sleep(1)

    def invalidate_subscriptions(self, reason):
        """Invalidate full membership and activity baselines when its source fails."""
        with self.lock:
            self.subscription_instance = None
            self.subscription_generations = {}
            for node in self.nodes.values():
                if node["kind"] == "subscription":
                    node.update(source_open=False, status="subscription source unavailable", last_activity_at=0,
                                client_container_id=None)
            self.status("subscriptions", "disconnected: " + reason)

    def model_provider(self):
        """Locate the existing fixture through its fresh inspected shared endpoint."""
        now = time.time()
        with self.lock:
            containers = [node for node in self.nodes.values() if node["kind"] == "container"
                          and node.get("status") in ("running", "healthy")]
            models = [node for node in containers if node.get("service") == "model"]
            if (self.sources.get("docker") != "connected" or len(models) != 1
                    or not 0 <= now - models[0].get("address_observed_at", 0) <= 5):
                raise ValueError("model container identity unavailable")
            clients = [node for node in containers if node["id"] == socket.gethostname()
                       or node["id"][:12] == socket.gethostname()]
            if len(clients) != 1:
                clients = [node for node in containers if node.get("service") == "console"]
            if len(clients) != 1 or not 0 <= now - clients[0].get("address_observed_at", 0) <= 5:
                raise ValueError("model shared network unavailable")
            networks = {item["network_id"] for item in clients[0].get("endpoint_addresses", [])}
            addresses = {item["address"] for item in models[0].get("endpoint_addresses", [])
                         if item["network_id"] in networks}
            ipv4 = {address for address in addresses if ipaddress.ip_address(address).version == 4}
            selected = ipv4 or addresses
            if len(selected) != 1:
                raise ValueError("model endpoint is not unique")
            address = selected.pop()
            host = "[" + address + "]" if ipaddress.ip_address(address).version == 6 else address
            return models[0], "http://" + host + ":8080/demo/model-observations"

    @staticmethod
    def container_created_at(container):
        """Return the inspected lifetime boundary, or no eligible start when unknown."""
        try:
            created = datetime.fromisoformat(container["container_created_at"].replace("Z", "+00:00"))
            return created.timestamp() if created.tzinfo is not None else math.inf
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            return math.inf

    def invalidate_model(self, reason):
        """Clear live model claims and counter baselines without altering other sources."""
        with self.lock:
            self.model_instance, self.model_observed_at, self.model_counters = None, 0, {}
            for node in self.nodes.values():
                if node["kind"] == "model-request":
                    node.update(source_available=False, request_activity_at=0, response_activity_at=0)
            self.status("model HTTP", "disconnected: " + reason)

    def remember_model_response(self, record):
        """Retain only allowlisted original response IDs and their exact native identity."""
        if record.get("kind") != "output":
            return
        try:
            message = json.loads(record["message_json"])
            if not isinstance(message, dict):
                return
            if message.get("type") == "assistant":
                value = message.get("message", {})
            elif message.get("type") == "stream_event" and isinstance(message.get("event"), dict) and message["event"].get("type") == "message_start":
                value = message["event"].get("message", {})
            else:
                return
            identity = value.get("id") if isinstance(value, dict) else None
            if not isinstance(identity, str) or not identity or len(identity) > 128:
                return
            binding = (record["workflow_id"], record["run_id"], record["connection_id"])
            if identity in self.model_response_ids and self.model_response_ids[identity] != binding:
                self.model_response_ids[identity] = None
            else:
                self.model_response_ids[identity] = binding
            if len(self.model_response_ids) > 256:
                del self.model_response_ids[next(iter(self.model_response_ids))]
        except (ValueError, KeyError, TypeError):
            return

    def accept_model_observations(self, batch, provider_id):
        """Validate bounded server facts, then join fresh exact sandbox/admission identity."""
        now = time.time()
        model, _ = self.model_provider()
        if (model["id"] != provider_id or not isinstance(batch, dict) or batch.get("source") != MODEL_SOURCE or batch.get("complete") is not True
                or batch.get("hostname") not in (model["id"], model["id"][:12])
                or not isinstance(batch.get("instance_id"), str) or not 0 < len(batch["instance_id"]) <= 128
                or type(batch.get("observed_at")) not in (int, float) or not math.isfinite(batch["observed_at"])
                or not 0 <= now - batch["observed_at"] <= 5
                or not isinstance(batch.get("requests"), list) or len(batch["requests"]) > 192):
            raise ValueError("model snapshot identity, completeness or freshness differs")
        same_instance = self.model_instance == batch["instance_id"]
        if same_instance and batch["observed_at"] < self.model_observed_at:
            raise ValueError("model observation time regressed")
        validated, identities = [], set()
        fields = ("request_id", "endpoint", "peer_host", "peer_port", "response_id", "started_at",
                  "response_started_at", "last_send_at", "send_generation", "ended_at", "outcome")
        for raw in batch["requests"]:
            row = {field: raw[field] for field in fields}
            identity, response = row["request_id"], row["response_id"]
            timestamps = [row[key] for key in ("started_at", "response_started_at", "last_send_at", "ended_at")]
            if (not isinstance(identity, str) or not 0 < len(identity) <= 128 or identity in identities
                    or row["endpoint"] not in ("messages", "count_tokens")
                    or not isinstance(row["peer_host"], str) or type(row["peer_port"]) is not int or not 0 <= row["peer_port"] <= 65535
                    or response is not None and (not isinstance(response, str) or not 0 < len(response) <= 128)
                    or row["endpoint"] == "count_tokens" and response is not None
                    or type(row["send_generation"]) is not int or row["send_generation"] < 0
                    or any(type(value) not in (int, float) or not math.isfinite(value) or value < 0 or value > batch["observed_at"] for value in timestamps)
                    or row["started_at"] <= 0 or row["outcome"] not in ("open", "complete", "disconnected", "failed")
                    or (row["ended_at"] == 0) != (row["outcome"] == "open")
                    or row["response_started_at"] and row["response_started_at"] < row["started_at"]
                    or (row["last_send_at"] == 0) != (row["send_generation"] == 0)
                    or row["send_generation"] > 0 and not row["started_at"] <= row["response_started_at"] <= row["last_send_at"]
                    or row["ended_at"] and row["ended_at"] < max(row["started_at"], row["response_started_at"], row["last_send_at"])):
                raise ValueError("invalid model request metadata")
            ipaddress.ip_address(row["peer_host"])
            previous = self.model_counters.get(identity) if same_instance else None
            if previous and (any(previous[key] != row[key] for key in ("started_at", "peer_host", "peer_port", "endpoint"))
                    or previous["response_id"] is not None and previous["response_id"] != response
                    or row["send_generation"] < previous["send_generation"] or row["last_send_at"] < previous["last_send_at"]
                    or previous["ended_at"] and (row["ended_at"], row["outcome"]) != (previous["ended_at"], previous["outcome"])):
                raise ValueError("model request identity or generation changed")
            identities.add(identity)
            validated.append(row)
        if sum(row["outcome"] == "open" for row in validated) > 64:
            raise ValueError("model active request bound exceeded")
        with self.lock:
            # Endpoint publication may replace the provider selected before validation.
            model, _ = self.model_provider()
            now = time.time()
            if (model["id"] != provider_id or batch["hostname"] not in (model["id"], model["id"][:12])
                    or not 0 <= now - batch["observed_at"] <= 5):
                raise ValueError("model provider identity or observation freshness changed before acceptance")
            for node in self.nodes.values():
                if node["kind"] == "model-request":
                    node["source_available"] = False
            networks = {endpoint["network_id"] for endpoint in model.get("endpoint_addresses", [])}
            for row in validated:
                response = row["response_id"]
                if response:
                    owner = (batch["instance_id"], row["request_id"])
                    if response in self.model_response_owners and self.model_response_owners[response] != owner:
                        self.model_response_owners[response] = None
                    else:
                        self.model_response_owners[response] = owner
                    if len(self.model_response_owners) > 256:
                        del self.model_response_owners[next(iter(self.model_response_owners))]
            for row in validated:
                identity, response = row["request_id"], row["response_id"]
                key = "model-request:" + batch["instance_id"] + ":" + identity
                previous = self.model_counters.get(identity) if same_instance else None
                accepted = same_instance and previous is None and self.model_observed_at < row["started_at"] and now - row["started_at"] <= 5
                sent = same_instance and row["send_generation"] > (previous["send_generation"] if previous else 0) and self.model_observed_at < row["last_send_at"] and now - row["last_send_at"] <= 5
                old = self.nodes.get(key, {}) if same_instance else {}
                candidates = []
                running = [node for node in self.nodes.values() if node["kind"] in ("container", "sandbox") and node.get("status") in ("running", "healthy")]
                inspected = all(0 <= now - node.get("address_observed_at", 0) <= 5 for node in running)
                peers = [node for node in running for endpoint in node.get("endpoint_addresses", [])
                         if endpoint["network_id"] in networks and endpoint["address"] == str(ipaddress.ip_address(row["peer_host"]))]
                if self.sources.get("application") == "connected" and inspected and len(peers) == 1 and peers[0]["kind"] == "sandbox":
                    sandbox = peers[0]
                    created = self.container_created_at(sandbox)
                    admissions = [node for node in self.nodes.values() if node["kind"] == "workflow" and node.get("job_id") == sandbox.get("job_id") and node.get("agent_run_id")]
                    if row["started_at"] >= created and len(admissions) == 1:
                        candidates.append((sandbox, admissions[0]))
                sandbox, admission = candidates[0] if len(candidates) == 1 else ({}, {})
                binding = self.model_response_ids.get(response)
                connection = binding[2] if binding and binding[:2] == (admission.get("workflow_id", admission.get("id")), admission.get("agent_run_id")) else None
                self.node(key, "model-request", "Synthetic model HTTP", row["outcome"], **row,
                          source=MODEL_SOURCE, source_available=True, metadata_observed_at=batch["observed_at"],
                          server_container_id=model["id"], client_container_id=sandbox.get("id"),
                          job_id=admission.get("job_id", ""), workflow_id=admission.get("workflow_id", admission.get("id", "")), run_id=admission.get("agent_run_id", ""),
                          response_unique=bool(response and self.model_response_owners.get(response) == (batch["instance_id"], identity)),
                          request_connection_id=connection if accepted else old.get("request_connection_id"),
                          response_connection_id=connection if sent else old.get("response_connection_id"),
                          request_activity_at=now if accepted else old.get("request_activity_at", 0),
                          response_activity_at=now if sent else old.get("response_activity_at", 0))
            self.model_instance, self.model_observed_at = batch["instance_id"], batch["observed_at"]
            self.model_counters = {row["request_id"]: row for row in validated}
            retained = sorted((node for node in self.nodes.values() if node["kind"] == "model-request"),
                              key=lambda node: (node["source_available"], node.get("metadata_observed_at", 0)), reverse=True)
            for node in retained[256:]:
                del self.nodes[node["id"]]
            self.status("model HTTP", "connected")
            self.publish("model HTTP", "request metadata reconciled", model["id"])

    def model_observations(self):
        """Poll optional fixture facts without coupling native or owner availability."""
        while True:
            try:
                provider, endpoint = self.model_provider()
                with urlopen(endpoint, timeout=5) as response:
                    batch = json.load(response)
                self.accept_model_observations(batch, provider["id"])
            except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException) as error:
                self.invalidate_model(str(error))
            time.sleep(2)

    def accept_subscriptions(self, batch, sessions):
        """Join complete API response membership to exact admissions and fresh peers."""
        now = time.time()
        if (batch.get("source") != SUBSCRIPTION_SOURCE or batch.get("complete") is not True
                or not isinstance(batch.get("instance_id"), str) or not batch["instance_id"]
                or type(batch.get("observed_at")) not in (int, float) or not math.isfinite(batch["observed_at"])
                or not 0 <= now - batch["observed_at"] <= 5
                or not isinstance(batch.get("subscriptions"), list) or len(batch["subscriptions"]) > 128):
            raise ValueError("subscription snapshot is unavailable, stale or incomplete")
        admissions = {row["workflow_id"]: row for row in sessions}
        validated, identities = [], set()
        for row in batch["subscriptions"]:
            admission = admissions.get(row.get("workflow_id"), {})
            identity = row.get("subscription_id")
            generation = row.get("record_generation")
            opened, activity = row.get("opened_at"), row.get("last_record_at")
            if (not isinstance(identity, str) or not identity or identity in identities or len(identity) > 128
                    or row.get("response_open") is not True or row.get("native_source") not in ("capture-v1", "workflow-stream-v1")
                    or not admission or row.get("job_id") != admission.get("job_id")
                    or row.get("run_id") != admission.get("agent_run_id") or not row.get("run_id")
                    or type(generation) is not int or generation < 0
                    or type(opened) not in (int, float) or not math.isfinite(opened) or not 0 < opened <= batch["observed_at"]
                    or type(activity) not in (int, float) or not math.isfinite(activity)
                    or not (activity == 0 if generation == 0 else opened <= activity <= batch["observed_at"])):
                raise ValueError("subscription identity, admission or activity differs")
            if (self.subscription_instance == batch["instance_id"] and identity in self.subscription_generations
                    and generation < self.subscription_generations[identity]):
                raise ValueError("subscription record generation regressed")
            identities.add(identity)
            validated.append(row)
        with self.lock:
            same_instance = self.subscription_instance == batch["instance_id"]
            for node in self.nodes.values():
                if node["kind"] == "subscription":
                    node.update(source_open=False, status="subscription no longer observed", client_container_id=None)
            next_generations = {}
            for row in validated:
                identity, generation = row["subscription_id"], row["record_generation"]
                key = "subscription:" + batch["instance_id"] + ":" + identity
                previous = self.subscription_generations.get(identity) if same_instance else None
                pulse = (previous is not None and generation > previous and 0 <= batch["observed_at"] - row["last_record_at"] <= 5)
                last_activity = now if pulse else self.nodes.get(key, {}).get("last_activity_at", 0) if same_instance else 0
                candidates = []
                inspected = all(0 <= now - container.get("address_observed_at", 0) <= 5 for container in self.nodes.values()
                                if container["kind"] in ("container", "sandbox") and container.get("status") in ("running", "healthy"))
                if self.sources.get("docker") == "connected" and inspected and row.get("direct_peer") is True:
                    try:
                        peer = str(ipaddress.ip_address(row.get("peer_host")))
                    except ValueError:
                        peer = None
                    for container in self.nodes.values():
                        if (container["kind"] not in ("container", "sandbox") or container.get("status") not in ("running", "healthy")
                                or not 0 <= now - container.get("address_observed_at", 0) <= 5):
                            continue
                        for endpoint in container.get("endpoint_addresses", []):
                            if peer and endpoint["address"] == peer:
                                candidates.append((container["id"], endpoint["network_id"]))
                match = candidates[0] if len(candidates) == 1 else (None, None)
                if match[0] is not None and row["opened_at"] < self.container_created_at(self.nodes[match[0]]):
                    match = (None, None)
                self.node(key, "subscription", "Native HTTP subscription", "API response open", **row,
                          api_instance=batch["instance_id"], source=SUBSCRIPTION_SOURCE, source_open=True,
                          metadata_observed_at=batch["observed_at"], last_activity_at=last_activity,
                          client_container_id=match[0], client_network_id=match[1],
                          activity_meaning="API-observed native body send, not remote receipt or rendering")
                next_generations[identity] = generation
            self.subscription_instance, self.subscription_generations = batch["instance_id"], next_generations
            retained = sorted((node for node in self.nodes.values() if node["kind"] == "subscription"),
                              key=lambda node: (node["source_open"], node.get("metadata_observed_at", 0)), reverse=True)
            for node in retained[256:]:
                del self.nodes[node["id"]]
            self.status("subscriptions", "connected")
            self.publish("subscriptions", "response membership reconciled", self.project)

    def accept_ingress(self, batch, sessions):
        """Join bounded actual terminal POST facts to exact admission and fresh peers."""
        now = time.time()
        rows = batch.get("ingress")
        if (batch.get("source") != SUBSCRIPTION_SOURCE or batch.get("complete") is not True
                or not isinstance(batch.get("instance_id"), str) or not batch["instance_id"]
                or type(batch.get("observed_at")) not in (int, float) or not math.isfinite(batch["observed_at"])
                or not 0 <= now - batch["observed_at"] <= 5 or not isinstance(rows, list) or len(rows) > 128):
            raise ValueError("terminal ingress snapshot is invalid")
        admissions = {row["workflow_id"]: row for row in sessions}
        identities = set()
        for row in rows:
            admission = admissions.get(row.get("workflow_id"), {})
            identity = row.get("request_id")
            if (not isinstance(identity, str) or not identity or len(identity) > 128 or identity in identities
                    or not admission or row.get("job_id") != admission.get("job_id")
                    or not row.get("run_id") or row["run_id"] != admission.get("agent_run_id")
                    or type(row.get("open")) is not bool or type(row.get("generation")) is not int
                    or row["generation"] not in (0, 1)
                    or any(type(row.get(key)) not in (int, float) or not math.isfinite(row[key])
                        for key in ("opened_at", "updated_at", "last_record_at"))
                    or not 0 < row["opened_at"] <= row["updated_at"] <= batch["observed_at"]
                    or not (row["last_record_at"] == 0 if not row["generation"] else
                        row["opened_at"] <= row["last_record_at"] <= row["updated_at"])):
                raise ValueError("terminal ingress identity or activity differs")
            identities.add(identity)
        with self.lock:
            same = self.ingress_instance == batch["instance_id"]
            if same and batch["observed_at"] < self.ingress_observed_at:
                raise ValueError("terminal ingress snapshot regressed")
            if same and any(row["generation"] < self.ingress_seen.get(row["request_id"], 0) for row in rows):
                raise ValueError("terminal ingress generation regressed")
            containers = [node for node in self.nodes.values() if node["kind"] == "container"
                and node.get("status") in ("running", "healthy")]
            servers = [node for node in containers if node.get("service") == "terminal"
                and 0 <= now - node.get("address_observed_at", 0) <= 5]
            server = servers[0] if len(servers) == 1 and self.sources.get("docker") == "connected" else None
            networks = {endpoint["network_id"] for endpoint in server.get("endpoint_addresses", [])} if server else set()
            for node in self.nodes.values():
                if node["kind"] == "ingress-request":
                    node.update(source_available=False, source_open=False)
            for row in rows:
                identity = row["request_id"]
                try:
                    peer = str(ipaddress.ip_address(row.get("peer_host")))
                except ValueError:
                    peer = None
                candidates = [(node, endpoint) for node in containers
                    if row.get("direct_peer") is True and 0 <= now - node.get("address_observed_at", 0) <= 5
                    for endpoint in node.get("endpoint_addresses", [])
                    if peer and endpoint["address"] == peer and endpoint["network_id"] in networks]
                client = candidates[0][0] if len(candidates) == 1 else None
                if (not client or client.get("service") != "python-worker" or not server
                        or row["opened_at"] < max(self.container_created_at(client), self.container_created_at(server))):
                    client = None
                key = "ingress:" + batch["instance_id"] + ":" + identity
                pulse = same and row["generation"] > self.ingress_seen.get(identity, 0) and 0 <= now - row["last_record_at"] <= 5
                self.node(key, "ingress-request", "Original native record POST", "POST open" if row["open"] else "POST ended",
                    **row, source="terminal-native-ingress-v1", source_available=True, source_open=row["open"],
                    metadata_observed_at=batch["observed_at"], server_container_id=server["id"] if server and client else None,
                    client_container_id=client["id"] if client else None,
                    last_activity_at=now if pulse and client else self.nodes.get(key, {}).get("last_activity_at", 0) if same and client else 0)
            retained = sorted((node for node in self.nodes.values() if node["kind"] == "ingress-request"),
                key=lambda node: node.get("metadata_observed_at", 0), reverse=True)
            for node in retained[256:]:
                del self.nodes[node["id"]]
            self.ingress_instance, self.ingress_seen, self.ingress_observed_at = batch["instance_id"], {row["request_id"]: row["generation"] for row in rows}, batch["observed_at"]
            self.status("native ingress", "connected")
            self.publish("native ingress", "POST membership reconciled", self.project)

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
                  "WorkflowTask": {"scheduled", "started", "completed", "failed", "timed-out"},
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
            fact = dict(fact)
            for name in ("scheduled_task_queue", "worker_identity"):
                fact.setdefault(name, "")
                if not isinstance(fact[name], str) or len(fact[name].encode()) > 256:
                    raise ValueError("invalid history worker metadata")
            fact.setdefault("started_event_id", 0)
            if type(fact["started_event_id"]) is not int or fact["started_event_id"] < 0:
                raise ValueError("invalid history task association")
            fact = {name: fact[name] for name in ("event_id", "event_type", "event_time", "primitive", "phase",
                    "name", "activity_id", "scheduled_event_id", "task_queue", "update_id", "association",
                    "scheduled_task_queue", "started_event_id", "worker_identity")}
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
            archive = self.native_sources.get(key)
            url = self.terminal_transport + f"/demo/native/{quote(identity)}?source=capture-v1&from_offset={offset}&run_id={quote(row['agent_run_id'])}"
            if archive:
                url += "&source_id=" + quote(archive)
            with urlopen(url, timeout=30) as response:
                with self.lock:
                    known_gap = self.nodes.get(stream, {}).get("proven_gap", False) if self.nodes.get(stream, {}).get("run_id") == row["agent_run_id"] else False
                    last_output = self.nodes.get(stream, {}).get("last_output_at", 0) if self.nodes.get(stream, {}).get("run_id") == row["agent_run_id"] else 0
                    self.node(stream, "transport", "Native Workflow Stream", "source open", job_id=row["job_id"],
                              workflow_id=identity, run_id=row["agent_run_id"], source="native NDJSON", source_open=True,
                              delivery_service="terminal", gap=known_gap, proven_gap=known_gap, last_output_at=last_output)
                    self.publish("native stream", "source open", stream)
                for line in response:
                    item = json.loads(line)
                    with self.lock:
                        if (item.get("source"), item.get("workflow_id"), item.get("run_id")) != ("capture-v1", identity, row["agent_run_id"]):
                            raise ValueError("native capture source or exact-run identity mismatch")
                        source_id = item.get("source_id")
                        if source_id is not None:
                            if not isinstance(source_id, str) or not source_id or (archive is not None and source_id != archive):
                                raise ValueError("native archive identity changed")
                            archive = source_id
                            self.native_sources[key] = source_id
                        elif archive is not None:
                            raise ValueError("native archive identity missing")
                        if item.get("state") == "capture-status":
                            if (item.get("capture_state") not in ("open", "sealed", "incomplete", "unknown", "disabled")
                                    or type(item.get("gap")) is not bool
                                    or item.get("mirror_state") not in ("disabled", "pending", "caught-up", "undeliverable")):
                                raise ValueError("invalid native capture status")
                            # Unknown/disabled reports unavailable proof, not a persisted capture gap.
                            proven_gap = self.nodes[stream].get("proven_gap", False) or (
                                item["gap"] and item["capture_state"] in ("open", "sealed", "incomplete"))
                            self.nodes[stream].update(capture_state=item["capture_state"],
                                mirror_state=item["mirror_state"], gap=item["gap"] or proven_gap,
                                proven_gap=proven_gap, delivery_source="capture-v1")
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
                            try:
                                self.remember_model_response(record)
                            except Exception:
                                # Optional role correlation cannot interrupt native record delivery.
                                self.model_response_ids.clear()
                            observed_at = time.time()
                            self.node(stream, "transport", "Native Workflow Stream", "record observed", workflow_id=identity,
                                      run_id=record["run_id"], job_id=row["job_id"], connection_id=record["connection_id"], offset=item["offset"], error="", source="native NDJSON",
                                      source_open=True, last_record_at=observed_at, last_record_kind=record["kind"])
                            if record["kind"] == "output":
                                self.nodes[stream]["last_output_at"] = observed_at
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
                                                            or self.nodes[stream].get("proven_gap", False)):
                                raise ValueError("native capture ended without a gap-free seal")
                            if state == "source-ended" and (type(item.get("next_offset")) is not int
                                                            or item["next_offset"] != self.offsets.get(key, 0)):
                                raise ValueError("native capture ended without matching its committed tail")
                            self.node(stream, "transport", "Native Workflow Stream", state, job_id=row["job_id"],
                                      workflow_id=identity, run_id=row["agent_run_id"], error=item.get("error", ""), source="native NDJSON", source_open=False)
                            if state == "source-ended":
                                self.nodes[stream].update(capture_state="sealed", gap=False)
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
    parser.add_argument("--terminal-transport", help="terminal ingress/replay API URL")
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
                               console_transport=args.console_transport, public_origin=args.public_origin,
                               terminal_transport=args.terminal_transport)
    for method in (Handler.observer.docker_events, Handler.observer.reconcile, Handler.observer.application,
                   Handler.observer.primitive_history, Handler.observer.model_observations,
                   Handler.observer.terminal_observations, Handler.observer.workflow_stream_observations):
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
