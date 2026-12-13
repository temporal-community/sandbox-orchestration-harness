"""Serve a loopback architecture view using read-only Docker and application observations."""

from __future__ import annotations

import argparse
import base64
from collections import deque
from functools import partial
import http.client
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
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

    def __init__(self, project: str, console_url: str, docker_socket: str, record: Path | None):
        self.project, self.console_url, self.socket = project, console_url.rstrip("/"), docker_socket
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.nodes, self.edges = {}, {}
        self.events = deque(maxlen=80)
        self.sources = {"docker": "connecting", "events": "connecting", "application": "connecting"}
        self.sequence = 0
        self.started = int(time.time())
        self.following = set()
        self.offsets = {}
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
                "observer": {"id": self.observer_id, "pid": os.getpid(), "capability": PAGE_CAPABILITY}}))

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
        with urlopen(self.console_url + path, timeout=5) as response:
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
                        stream_state = self.nodes.get("stream:" + identity, {}).get("status")
                        needs_follow = not row.get("closed") or stream_state in ("disconnected", "incomplete")
                        if identity not in self.following and needs_follow and stream_state != "source-ended":
                            self.following.add(identity)
                            threading.Thread(target=self.native, args=(row,), daemon=True).start()
                self.status("application", "connected")
                self.publish("application", "sessions reconciled", self.project)
            except (OSError, ValueError, KeyError) as error:
                self.status("application", "disconnected: " + str(error))
            time.sleep(2)

    def native(self, row):
        """Animate only observed native records, retaining stream failure and offsets."""
        identity = row["workflow_id"]
        stream = "stream:" + identity
        terminal = False
        try:
            offset = self.offsets.get(identity, 0)
            with urlopen(self.console_url + f"/demo/native/{quote(identity)}?from_offset={offset}", timeout=30) as response:
                with self.lock:
                    self.node(stream, "transport", "Native Workflow Stream", "source open", job_id=row["job_id"],
                              workflow_id=identity, run_id=row["agent_run_id"], source="native NDJSON", source_open=True)
                    self.publish("native stream", "source open", stream)
                for line in response:
                    item = json.loads(line)
                    with self.lock:
                        if "record" in item:
                            record = item["record"]
                            if record["workflow_id"] != identity or record["run_id"] != row["agent_run_id"]:
                                raise ValueError("native record identity mismatch")
                            self.offsets[identity] = item["offset"] + 1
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
                            if state == "source-ended" and (item.get("workflow_id"), item.get("run_id")) != (identity, row["agent_run_id"]):
                                raise ValueError("native stream boundary identity mismatch")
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
                if (reference.scheme != "http" or reference.hostname not in ("127.0.0.1", "localhost", "::1")
                        or reference.port != self.server.server_port or reference.path != "/"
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
    parser.add_argument("--socket", default="/var/run/docker.sock")
    parser.add_argument("--port", type=int, default=18032)
    parser.add_argument("--record", type=Path)
    args = parser.parse_args()
    parsed = urlparse(args.console_url)
    if parsed.scheme != "http" or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
        parser.error("console URL must use HTTP on loopback")
    dist = Path(__file__).resolve().parent / "dist"
    if not (dist / "index.html").is_file():
        parser.error("build the architecture assets with npm ci && npm run build first")
    if args.record:
        args.record.parent.mkdir(parents=True, exist_ok=True)
    Handler.observer = Observer(args.project, args.console_url, args.socket, args.record)
    for method in (Handler.observer.docker_events, Handler.observer.reconcile, Handler.observer.application):
        threading.Thread(target=method, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), partial(Handler, directory=str(dist)))
    print(f"Architecture observer: http://127.0.0.1:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
