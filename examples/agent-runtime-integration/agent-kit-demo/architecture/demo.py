"""Open the architecture page, then delegate the stock UI and terminal to stack.demo."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
import stack
from observer import PAGE_CAPABILITY


def deployment(output: Path, port: int) -> dict:
    """Read the prepared deployment identity without starting services."""
    value = json.loads((output / "deployment.json").read_text())
    if Path(value["AGENT_KIT_OUTPUT"]).resolve() != output.resolve():
        raise RuntimeError("prepared output belongs to another deployment directory")
    console_port = int(value["AGENT_KIT_PORT"])
    if not (1 <= port <= 65535 and 1 <= console_port <= 65535) or port == console_port:
        raise ValueError("architecture and console ports must be distinct valid TCP ports")
    project = value["AGENT_KIT_PROJECT"]
    if not isinstance(project, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", project):
        raise ValueError("invalid prepared Compose project")
    return {"project": project, "console_url": f"http://127.0.0.1:{console_port}",
            "url": f"http://127.0.0.1:{port}", "port": port}


def assets_ready() -> None:
    """Require the built page and every referenced asset before any startup."""
    index = HERE / "dist/index.html"
    if not index.is_file():
        raise RuntimeError("build architecture assets first: npm ci && npm run build")
    assets = re.findall(r'(?:src|href)="(/assets/[^"?]+)', index.read_text())
    if not assets or any(not (HERE / "dist" / path.lstrip("/")).is_file() for path in assets):
        raise RuntimeError("compiled architecture assets are incomplete; run npm run build")


def probe(config: dict, *, timeout: float = 2) -> dict | None:
    """Return only a matching collector; absence permits startup, busy ports fail."""
    try:
        with urllib.request.urlopen(config["url"] + "/api/snapshot", timeout=timeout) as response:
            value = json.load(response)
    except urllib.error.URLError as error:
        if isinstance(error.reason, ConnectionRefusedError):
            return None
        raise RuntimeError("architecture port is busy or unreachable; no process was stopped") from error
    except (OSError, ValueError) as error:
        raise RuntimeError("architecture port does not expose a readable collector snapshot") from error
    if not isinstance(value, dict) or value.get("project") != config["project"] or value.get("console_url") != config["console_url"]:
        raise RuntimeError("architecture port belongs to another project or console; no process was stopped")
    observer = value.get("observer", {})
    if observer.get("capability") != PAGE_CAPABILITY or not observer.get("id"):
        raise RuntimeError("architecture collector lacks page-observation capability; stop it through its original owner before retrying")
    return value


def process_identity(pid: int) -> dict:
    """Read one known local process identity; never discover arbitrary host processes."""
    proc = Path("/proc") / str(pid)
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    command = (proc / "cmdline").read_bytes().decode().rstrip("\0").split("\0")
    return {"pid": pid, "start_ticks": fields[19], "uid": proc.stat().st_uid, "command": command}


def validate_observer(identity: dict, config: dict) -> None:
    """Require this user's exact observer script and selected deployment arguments."""
    command = identity["command"]
    if identity["uid"] != os.getuid() or len(command) < 2:
        raise RuntimeError("observer process identity belongs to another user")
    script = Path(command[1])
    if not script.is_absolute():
        script = Path("/proc") / str(identity["pid"]) / "cwd" / script
    if script.resolve() != HERE / "observer.py":
        raise RuntimeError("process is not this architecture observer")
    args = command[2:]
    for flag, expected in (("--project", config["project"]), ("--console-url", config["console_url"]), ("--port", str(config["port"]))):
        if args.count(flag) != 1 or args.index(flag) + 1 >= len(args) or args[args.index(flag) + 1] != expected:
            raise RuntimeError("observer process arguments do not match this deployment")
    if "--socket" in args and args[args.index("--socket") + 1] != "/var/run/docker.sock":
        raise RuntimeError("observer uses a different Docker socket")


def save(path: Path, value: dict) -> None:
    """Retain the launcher state privately in the prepared deployment output."""
    path.write_text(json.dumps(value, indent=2) + "\n")
    path.chmod(0o600)


def collector(output: Path, config: dict) -> tuple[Path, dict]:
    """Start or reuse the matching read-only observer before stack.demo runs."""
    directory = output / "observers"
    directory.mkdir(exist_ok=True)
    receipt = directory / f"architecture-{config['port']}.json"
    previous = json.loads(receipt.read_text()) if receipt.is_file() else {}
    value = probe(config)
    state = {**config, "state": "collector-starting", "reused": value is not None,
             "identity": None, "record": None, "log": None}
    if value is not None:
        if previous.get("identity"):
            identity = process_identity(previous["identity"]["pid"])
            if identity != previous["identity"]:
                raise RuntimeError("retained observer identity is stale; no process was stopped")
            validate_observer(identity, config)
            state.update(identity=identity, record=previous.get("record"), log=previous.get("log"))
    else:
        log = directory / f"architecture-{config['port']}-observer.log"
        record = directory / f"architecture-{config['port']}-events.jsonl"
        command = [sys.executable, str(HERE / "observer.py"), "--project", config["project"],
                   "--console-url", config["console_url"], "--port", str(config["port"]), "--record", str(record)]
        with log.open("ab") as stream:
            log.chmod(0o600)
            child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stream,
                stderr=subprocess.STDOUT, start_new_session=True, close_fds=True)
        state.update(identity=process_identity(child.pid), record=str(record), log=str(log))
        validate_observer(state["identity"], config)
    save(receipt, state)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        value = probe(config, timeout=min(1, max(0.01, deadline-time.monotonic())))
        if value and all(value.get("sources", {}).get(source) == "connected" for source in ("docker", "events")):
            state["state"] = "collector-ready"
            state["observer_id"] = value["observer"]["id"]
            if state["identity"] and value["observer"].get("pid") != state["identity"]["pid"]:
                raise RuntimeError("collector HTTP identity differs from its retained process")
            save(receipt, state)
            return receipt, state
        time.sleep(min(0.2, max(0, deadline-time.monotonic())))
    raise TimeoutError(f"Docker snapshot/events are not ready; inspect {state['log'] or receipt}. No job was admitted")


def stop_observer(output: Path, config: dict) -> None:
    """Stop only a retained matching process through a checked Linux pidfd."""
    receipt = output / "observers" / f"architecture-{config['port']}.json"
    state = json.loads(receipt.read_text())
    identity = state.get("identity")
    if not identity:
        raise RuntimeError("reused observer is not owned by this entry; stop it through its original owner")
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise RuntimeError("safe observer shutdown requires Linux pidfd support")
    try:
        descriptor = os.pidfd_open(identity["pid"])
    except ProcessLookupError:
        raise RuntimeError("retained observer is no longer running; no process was stopped") from None
    try:
        current = process_identity(identity["pid"])
        if current != identity:
            raise RuntimeError("retained observer identity is stale; no process was stopped")
        validate_observer(current, config)
        probe(config)
        signal.pidfd_send_signal(descriptor, signal.SIGTERM)
        if not select.select([descriptor], [], [], 5)[0]:
            raise TimeoutError("observer did not exit after SIGTERM; retained identity is unchanged")
    finally:
        os.close(descriptor)
    state["state"] = "observer-stopped"
    save(receipt, state)
    print("Stopped the architecture observer only; owner jobs and Compose services are unchanged")


def page_ready(config: dict, observer_id: str, launch_id: str, opener) -> dict:
    """Require this fresh page's actual same-origin SSE request before delegation."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if opener.poll() not in (None, 0):
            raise RuntimeError("architecture browser opener failed; inspect its retained log and BROWSER")
        try:
            with urllib.request.urlopen(config["url"] + "/api/browser-ready?launch_id=" + launch_id,
                                        timeout=min(2, max(0.01, deadline-time.monotonic()))) as response:
                value = json.load(response)
            if not isinstance(value, dict) or any(value.get(key) != expected for key, expected in (
                    ("project", config["project"]), ("console_url", config["console_url"]),
                    ("observer_id", observer_id), ("launch_id", launch_id), ("capability", PAGE_CAPABILITY))):
                raise RuntimeError("architecture page observation identity does not match this launch")
            if value.get("ready") is True:
                if value.get("mode") != "page-sse-observed":
                    raise RuntimeError("unsupported architecture page observation")
                return value
        except urllib.error.HTTPError:
            raise
        except TimeoutError:
            pass
        time.sleep(min(0.2, max(0, deadline-time.monotonic())))
    raise TimeoutError("architecture page did not open its SSE source within 30 seconds; inspect BROWSER and its log; no job was admitted")


def demo(output: Path, fixture: str = "showcase", session: str | None = None, *, port: int = 18032) -> None:
    """Open the graph, then use the existing single-owner stock UI/terminal launcher."""
    _, environment, _ = stack.terminal_preflight()
    assets_ready()
    config = deployment(output, port)
    receipt, state = collector(output, config)
    opener_log = output / "observers" / f"architecture-{port}-browser.log"
    launch_id = str(uuid.uuid4())
    browser_url = config["url"] + "/?architecture_launch=" + launch_id
    command = [sys.executable, "-m", "webbrowser", "-n", browser_url]
    with opener_log.open("ab") as stream:
        opener_log.chmod(0o600)
        opener = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stream,
            stderr=subprocess.STDOUT, env=environment, close_fds=True, start_new_session=True)
    if opener.poll() not in (None, 0):
        raise RuntimeError(f"architecture browser opener failed; inspect {opener_log}")
    state.update(state="architecture-open-requested", browser_url=browser_url, launch_id=launch_id,
                 browser_command=command, browser_log=str(opener_log))
    save(receipt, state)
    state["page_observation"] = page_ready(config, state["observer_id"], launch_id, opener)
    state["state"] = "architecture-page-observed"
    save(receipt, state)
    print(f"Architecture page observed: {browser_url}\nCollector receipt: {receipt}", flush=True)
    stack.demo(output, fixture, session)


def main() -> None:
    """Run all three views, or stop only the identity-checked observer."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fixture", choices=("orders", "lines", "complex", "showcase"), default="showcase")
    parser.add_argument("--session", help="reconnect the existing admitted child without a second admission")
    parser.add_argument("--architecture-port", type=int, default=18032)
    parser.add_argument("--stop-observer", action="store_true", help="stop only the retained identity-checked observer")
    args = parser.parse_args()
    output = args.output.resolve()
    if args.stop_observer:
        stop_observer(output, deployment(output, args.architecture_port))
    else:
        demo(output, args.fixture, args.session, port=args.architecture_port)


if __name__ == "__main__":
    main()
