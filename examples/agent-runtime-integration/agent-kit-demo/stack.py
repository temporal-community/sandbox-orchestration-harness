"""Build and control one isolated local synthetic Compose deployment."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import threading
import time
from types import FrameType
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser

ROOT = Path(__file__).resolve().parent
DOCKER = ["docker", "--host", "unix:///var/run/docker.sock"]


def run(command: list[str], *, log: Path | None = None, environment: dict | None = None) -> str:
    """Run an exact command, retain failures and optionally capture complete build output."""
    print(" ".join(command), flush=True)
    if log is not None:
        with log.open("w") as stream:
            result = subprocess.run(command, cwd=ROOT, env=environment, stdout=stream, stderr=subprocess.STDOUT)
        if result.returncode:
            print(log.read_text()[-12000:], file=sys.stderr)
        result.check_returncode()
        return ""
    return subprocess.check_output(command, cwd=ROOT, env=environment, text=True).strip()


def compose(output: Path) -> list[str]:
    """Bind all operations to the generated environment and committed demo Compose file."""
    return [*DOCKER, "compose", "--env-file", str(output / "compose.env"), "-f", str(ROOT / "compose.yaml")]


def prepare(output: Path, port: int, architecture_port: int = 18032, telemetry_policy: str = "durable") -> None:
    """Build immutable source packages and create a fresh output/project identity."""
    if not output.is_absolute() or any(char in str(output) for char in "\n\r,$'\" "):
        raise ValueError("output must be an absolute daemon-visible path without spaces or Compose interpolation characters")
    output.mkdir(parents=True, exist_ok=False)
    project = "ak-" + uuid.uuid4().hex[:12]
    if not (1 <= port <= 65535 and 1 <= architecture_port <= 65535) or port == architecture_port:
        raise ValueError("console and architecture ports must be distinct valid TCP ports")
    if telemetry_policy not in ("disabled", "best-effort", "durable", "required"):
        raise ValueError("unknown native telemetry policy")
    for name in ("jobs", "payloads", "temporal", "observers"):
        (output / name).mkdir()
    (output / "temporal").chmod(0o777)
    (output / "payloads/deployment-id").write_text(project + "\n")
    run([sys.executable, str(ROOT / "prepare.py")], log=output / "prepare.log")
    run(["go", "build", "-o", str(ROOT / ".build/go-worker"), "./cmd/worker"],
        log=output / "go-build.log", environment={**os.environ, "CGO_ENABLED": "0", "GOWORK": "off"})
    runtime = json.loads((ROOT / ".build/runtime.json").read_text())
    values = {"AGENT_KIT_PROJECT": project, "AGENT_KIT_OUTPUT": str(output), "AGENT_KIT_PORT": str(port),
              "AGENT_KIT_SERVICE_IMAGE": "agent-kit-services:" + project,
              "AGENT_KIT_TERMINAL_IMAGE": "agent-kit-terminal:" + project,
              "AGENT_KIT_ARCHITECTURE_IMAGE": "agent-kit-architecture:" + project,
              "AGENT_KIT_ARCHITECTURE_PORT": str(architecture_port),
              "AGENT_KIT_NATIVE_TELEMETRY_POLICY": telemetry_policy,
              "AGENT_KIT_UID": str(os.getuid()), "AGENT_KIT_GID": str(os.getgid()),
              "NATIVE_DEMO_IMAGE": runtime["image"], "NATIVE_DEMO_PACKAGE": runtime["package"]}
    (output / "compose.env").write_text("".join(f"{key}={value}\n" for key, value in values.items()))
    (output / "compose.env").chmod(0o600)
    (output / "deployment.json").write_text(json.dumps({**values, "runtime": runtime}, indent=2) + "\n")
    run([*compose(output), "config"], log=output / "compose-config.yaml")
    run([*compose(output), "build", "console", "terminal", "architecture"], log=output / "compose-build.log")
    identity = {"service_image": json.loads(run([*DOCKER, "image", "inspect", values["AGENT_KIT_SERVICE_IMAGE"]]))[0]["Id"],
                "go_worker_sha256": hashlib.sha256((ROOT / ".build/go-worker").read_bytes()).hexdigest(),
                "web_lock_sha256": hashlib.sha256((ROOT / "requirements-web.txt").read_bytes()).hexdigest(),
                "compose_sha256": hashlib.sha256((ROOT / "compose.yaml").read_bytes()).hexdigest(),
                "terminal_api_lock_sha256": hashlib.sha256((ROOT / "terminal/requirements.txt").read_bytes()).hexdigest(),
                "terminal_api_sha256": hashlib.sha256((ROOT / "terminal/api.py").read_bytes()).hexdigest(),
                "terminal_image": json.loads(run([*DOCKER, "image", "inspect", values["AGENT_KIT_TERMINAL_IMAGE"]]))[0]["Id"],
                "architecture_image": json.loads(run([*DOCKER, "image", "inspect", values["AGENT_KIT_ARCHITECTURE_IMAGE"]]))[0]["Id"]}
    (output / "build-identity.json").write_text(json.dumps(identity, indent=2) + "\n")
    print(json.dumps(values, indent=2))


def request(output: Path, path: str, *, data: dict | None = None) -> dict:
    """Use the same local API as the browser without allocating compute in this client."""
    deployment = json.loads((output / "deployment.json").read_text())
    url = f"http://127.0.0.1:{deployment['AGENT_KIT_PORT']}{path}"
    req = urllib.request.Request(url, data=None if data is None else json.dumps(data).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=210) as response:
        return json.load(response)


def down(output: Path) -> None:
    """Settle or report owners with controls available; retain all job and service evidence."""
    result = request(output, "/demo/drain", data={})
    (output / "drain.json").write_text(json.dumps(result, indent=2) + "\n")
    deployment = json.loads((output / "deployment.json").read_text())
    for outcome in result["settled"]:
        identity = str(uuid.UUID(outcome["job_id"]))
        remaining = run([*DOCKER, "ps", "-aq", "--filter", "name=^/agent-kit-job-" + identity + "$"])
        if remaining:
            raise RuntimeError(f"owned job container remains for {identity}; control services stay available")
    project = deployment["AGENT_KIT_PROJECT"]
    terminal_ids = run([*DOCKER, "ps", "-aq", "--no-trunc",
                        "--filter", "label=com.docker.compose.project=" + project,
                        "--filter", "label=com.docker.compose.service=terminal"])
    terminals = []
    if terminal_ids:
        expected = json.loads((output / "build-identity.json").read_text())["terminal_image"]
        terminals = json.loads(run([*DOCKER, "inspect", *terminal_ids.splitlines()]))
        for container in terminals:
            labels = container["Config"].get("Labels") or {}
            if (labels.get("com.docker.compose.project") != project
                    or labels.get("com.docker.compose.service") != "terminal"
                    or container["Image"] != expected):
                raise RuntimeError("terminal ownership differs; control services stay available")
    run([*compose(output), "stop", "python-worker"])
    run([*compose(output), "logs", "--no-color"], log=output / "services.log")
    for container in terminals:
        identity = container["Id"]
        try:
            run([*DOCKER, "stop", identity])
            if run([*DOCKER, "ps", "-aq", "--filter", "id=" + identity]):
                run([*DOCKER, "rm", identity])
        except subprocess.CalledProcessError:
            # Docker AutoRemove can finish between the exact-ID operations.
            if run([*DOCKER, "ps", "-aq", "--filter", "id=" + identity]):
                raise
    run([*compose(output), "--profile", "observers", "down"])
    if run([*DOCKER, "ps", "-aq", "--filter", "label=com.docker.compose.project=" + project]):
        raise RuntimeError("deployment containers remain after shutdown; inspect retained service logs")
    print(f"Stopped {deployment['AGENT_KIT_PROJECT']}; retained {output}")


def terminal_image(output: Path) -> str:
    """Check the prepared image tag without starting or modifying any container."""
    deployment = json.loads((output / "deployment.json").read_text())
    expected = json.loads((output / "build-identity.json").read_text())["terminal_image"]
    images = json.loads(run([*DOCKER, "image", "inspect", deployment["AGENT_KIT_TERMINAL_IMAGE"]]))
    if len(images) != 1 or images[0]["Id"] != expected:
        raise RuntimeError("terminal image differs from the prepared image")
    return expected


def terminal_identity(output: Path) -> dict:
    """Start or validate the exact prepared terminal service before viewer attachment."""
    deployment = json.loads((output / "deployment.json").read_text())
    expected = json.loads((output / "build-identity.json").read_text())["terminal_image"]
    run([*compose(output), "up", "--detach", "--no-deps", "--wait", "--wait-timeout", "60", "terminal"])
    identity = run([*compose(output), "ps", "--quiet", "terminal"])
    values = json.loads(run([*DOCKER, "inspect", identity]))
    if len(values) != 1:
        raise RuntimeError("terminal service must have one running instance")
    info = values[0]
    labels = info["Config"].get("Labels") or {}
    if (info["Id"] != identity or info["Image"] != expected or not info["State"]["Running"]
            or labels.get("com.docker.compose.project") != deployment["AGENT_KIT_PROJECT"]
            or labels.get("com.docker.compose.service") != "terminal"
            or not labels.get("com.docker.compose.config-hash")):
        raise RuntimeError("terminal service identity differs from prepared image/project")
    return info


def terminal_preflight(output: Path | None = None) -> tuple[list[str], dict[str, str], webbrowser.BaseBrowser]:
    """Check desktop, browser and image prerequisites without starting services.

    A prepared deployment uses only image inspection. Container curses and
    listener readiness belong to terminal_ready after architecture observation.
    """
    if not sys.platform.startswith("linux") or not sys.stdin.isatty() or not sys.stdout.isatty():
        raise RuntimeError("demo requires an interactive Linux terminal; run it directly in a terminal")
    if not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        raise RuntimeError("demo requires a graphical desktop browser (DISPLAY or WAYLAND_DISPLAY)")
    size = os.get_terminal_size(sys.stdout.fileno())
    if size.columns < 20 or size.lines < 7:
        raise RuntimeError("demo terminal must provide at least 20 columns and 7 rows")
    if output is not None:
        environment = dict(os.environ)
        docker = shutil.which(DOCKER[0])
        if docker is None:
            raise RuntimeError("Docker CLI is required for the packaged terminal observer")
        terminal_image(output)
        command = [docker, *compose(output)[1:], "exec", "terminal", "python", "-m", "claude_terminal"]
        try:
            browser = webbrowser.get()
        except webbrowser.Error as error:
            raise RuntimeError("no graphical browser opener is available; configure BROWSER") from error
        if browser.name in ("www-browser", "links", "elinks", "lynx", "w3m"):
            raise RuntimeError("demo requires a graphical browser opener; configure BROWSER")
        return command, environment, browser
    support = ROOT.parent / "support"
    python = support / ".terminal-venv/bin/python"
    if not python.is_file() or not os.access(python, os.X_OK):
        raise RuntimeError("install the optional terminal environment first; see README.md: Optional terminal observation prototype")
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(support) + (os.pathsep + environment["PYTHONPATH"] if environment.get("PYTHONPATH") else "")
    check = subprocess.run([str(python), "-c", "import curses; import claude_terminal.__main__; "
                            "curses.setupterm(); "
                            "assert curses.tigetnum('colors') >= 8, 'terminal needs color support'"],
                           env=environment, capture_output=True, text=True, timeout=10)
    if check.returncode:
        raise RuntimeError("terminal renderer preflight failed; check TERM and optional dependencies: " + check.stderr.strip())
    try:
        browser = webbrowser.get()
    except webbrowser.Error as error:
        raise RuntimeError("no browser opener is available; configure a graphical browser with BROWSER") from error
    if browser.name in ("www-browser", "links", "elinks", "lynx", "w3m"):
        raise RuntimeError("demo requires a graphical browser opener; configure BROWSER")
    return [str(python), "-m", "claude_terminal"], environment, browser


def terminal_ready(output: Path, environment: dict[str, str]) -> None:
    """Start the prepared API, validate its identity and check container curses.

    Call this after architecture page observation in the three-view entry and
    before job admission. Failure leaves execution services and admission alone.
    """
    terminal_identity(output)
    check = subprocess.run([*compose(output), "exec", "-T", "terminal", "python", "-c",
                            "import curses; import claude_terminal.__main__; curses.setupterm(); "
                            "assert curses.tigetnum('colors') >= 8, 'terminal needs color support'"],
                           env=environment, capture_output=True, text=True, timeout=30)
    if check.returncode:
        raise RuntimeError("container terminal preflight failed: " + check.stderr.strip())


class _ReadinessExpired(Exception):
    """Interrupt a whole wait without becoming a retryable socket error."""


@contextmanager
def readiness_deadline(timeout: float, message: str) -> Iterator[float]:
    """Bound a synchronous Linux CLI wait with an otherwise unowned real timer.

    An existing alarm, handler or blocked/pending signal belongs to its caller.
    Refuse that state rather than compose timer lifetimes or restart settings.
    """
    if not sys.platform.startswith("linux") or threading.current_thread() is not threading.main_thread():
        raise RuntimeError("readiness requires the main thread of the Linux launcher")
    duration = max(0, min(timeout, 60))
    if duration == 0:
        raise TimeoutError(message)
    previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
    owned = False

    def restore() -> None:
        nonlocal owned
        if owned:
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
            signal.setitimer(signal.ITIMER_REAL, 0)
            if signal.SIGALRM in signal.sigpending():
                signal.sigwait({signal.SIGALRM})
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            owned = False
        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)

    def expired(_number: int, _frame: FrameType | None) -> None:
        # Restore here too if expiry interrupts normal context cleanup.
        restore()
        raise _ReadinessExpired

    try:
        try:
            if (signal.SIGALRM in previous_mask or signal.SIGALRM in signal.sigpending()
                    or signal.getsignal(signal.SIGALRM) != signal.SIG_DFL
                    or signal.getitimer(signal.ITIMER_REAL) != (0, 0)):
                raise RuntimeError("readiness needs an unowned, unblocked SIGALRM timer; run the launcher directly")
            signal.signal(signal.SIGALRM, expired)
            owned = True
            deadline = time.monotonic() + duration
            signal.setitimer(signal.ITIMER_REAL, duration)
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            yield deadline
        finally:
            restore()
    except _ReadinessExpired:
        raise TimeoutError(message) from None


def native_ready(base: str, session: str, run_id: str | None = None, *, timeout: float = 60, source: str = "legacy") -> str:
    """Wait for actual native initialization without advancing the viewer's capture."""
    endpoint = base + "/demo/native/" + urllib.parse.quote(session, safe="") + "?from_offset=0"
    if source not in ("legacy", "capture-v1"):
        raise ValueError("unsupported native readiness source")
    if source != "legacy":
        endpoint += "&source=" + source
    observed_run = run_id or None
    failure = "native initialization was not observed within 60 seconds; reconnect with the same --session"
    with readiness_deadline(timeout, failure) as deadline:
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(endpoint, timeout=min(5, max(0.01, deadline - time.monotonic()))) as stream:
                    while time.monotonic() < deadline:
                        raw = stream.readline()
                        if not raw:
                            raise RuntimeError("native stream ended before initialization; inspect the owner outcome")
                        if not raw.endswith(b"\n"):
                            raise RuntimeError("incomplete native readiness record")
                        row = json.loads(raw)
                        if source == "capture-v1":
                            if (not isinstance(row, dict) or row.get("source") != source
                                    or row.get("workflow_id") != session or not row.get("run_id")
                                    or observed_run is not None and row["run_id"] != observed_run):
                                raise RuntimeError("native readiness source or execution identity differs")
                            observed_run = row["run_id"]
                            if row.get("state") == "capture-status":
                                continue
                        if not isinstance(row, dict) or not isinstance(row.get("record"), dict):
                            raise RuntimeError("native stream has no initialization: " + str(row))
                        record = row["record"]
                        if record.get("workflow_id") != session or not record.get("run_id"):
                            raise RuntimeError("native readiness record belongs to another session")
                        if observed_run is not None and record["run_id"] != observed_run:
                            raise RuntimeError("native readiness record belongs to another run")
                        observed_run = record["run_id"]
                        message = json.loads(record["message_json"])
                        if (record.get("kind") == "output" and isinstance(message, dict)
                                and message.get("type") == "system" and message.get("subtype") == "init"):
                            if time.monotonic() >= deadline:
                                break
                            return observed_run
            except urllib.error.HTTPError as error:
                if error.code != 503:
                    raise
                error.close()
            except urllib.error.URLError as error:
                if not isinstance(error.reason, TimeoutError):
                    raise
            except TimeoutError:
                pass
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.5, remaining))
    raise TimeoutError(failure)


def browser_ready(base: str, session: str, launch_id: str, run_id: str,
                  opener: subprocess.Popen, *, timeout: float = 60) -> dict:
    """Require a fresh stock page observation for this exact native execution."""
    endpoint = (base + "/demo/browser-ready/" + urllib.parse.quote(session, safe="")
                + "?" + urllib.parse.urlencode({"launch_id": launch_id}))
    failure = ("stock browser page was not observed within 60 seconds; inspect the browser opener log, "
               "configure BROWSER and reconnect with the same --session")
    with readiness_deadline(timeout, failure) as deadline:
        while time.monotonic() < deadline:
            status = opener.poll()
            if status is not None and status != 0:
                raise RuntimeError(f"browser opener exited {status}; inspect the browser opener log and configure BROWSER")
            try:
                with urllib.request.urlopen(endpoint, timeout=min(5, max(0.01, deadline - time.monotonic()))) as response:
                    value = json.load(response)
                if not isinstance(value, dict) or value.get("session_id") != session or value.get("launch_id") != launch_id:
                    raise RuntimeError("browser observation belongs to another session or launch attempt")
                if value.get("ready") is True:
                    if value.get("run_id") != run_id:
                        raise RuntimeError("browser observation belongs to another native run")
                    if value.get("mode") not in ("stream-attached", "closed-page-observed"):
                        raise RuntimeError("unsupported browser observation mode")
                    status = opener.poll()
                    if status is not None and status != 0:
                        raise RuntimeError(f"browser opener exited {status}; inspect the browser opener log and configure BROWSER")
                    if time.monotonic() >= deadline:
                        break
                    return value
            except urllib.error.HTTPError as error:
                if error.code != 503:
                    raise
                error.close()
            except urllib.error.URLError as error:
                if not isinstance(error.reason, TimeoutError):
                    raise
            except TimeoutError:
                pass
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.5, remaining))
    raise TimeoutError(failure)


def demo(output: Path, fixture: str, session: str | None = None) -> None:
    """Start the stock browser and passive terminal on one admitted child execution."""
    reconnect = session is not None
    command, environment, _ = terminal_preflight(output)
    terminal_ready(output, environment)
    deployment = json.loads((output / "deployment.json").read_text())
    base = f"http://127.0.0.1:{deployment['AGENT_KIT_PORT']}"
    print(run([*compose(output), "up", "-d", "--wait", "--wait-timeout", "150"]))
    request(output, "/health")
    identity = str(uuid.uuid4()) if session is None else str(uuid.UUID(session.removeprefix("agent-kit-").removesuffix("-native")))
    expected = "agent-kit-" + identity + "-native"
    if session is not None and session != expected:
        raise ValueError("--session must be the exact admitted child workflow ID")
    session = expected
    observers = output / "observers"
    observers.mkdir(exist_ok=True)
    launch_id = str(uuid.uuid4())
    capture = Path("/receipts") / (identity + "-" + launch_id + ".jsonl")
    browser_url = base + "/?" + urllib.parse.urlencode({"s": session, "demo_launch": launch_id})
    opener_log = observers / (identity + "-browser-" + launch_id + ".log")
    opener_command = [sys.executable, "-m", "webbrowser", "-n", browser_url]
    command += ["--source", "capture-v1", "--url", "http://127.0.0.1:8002", "--session", session,
                "--capture", str(capture)]
    receipt = observers / (identity + "-launcher.json")
    details: dict = {"job_id": identity, "session": session, "fixture": fixture, "browser_url": browser_url,
               "launch_id": launch_id, "browser_opener_command": opener_command, "browser_opener_log": str(opener_log),
               "capture": str(capture), "terminal_command": command,
               "reconnect_command": [sys.executable, str(ROOT / "stack.py"), "--output", str(output), "demo", "--session", session],
               "state": "reconnecting" if reconnect else "admission-intent"}

    def save() -> None:
        receipt.write_text(json.dumps(details, indent=2) + "\n")
        receipt.chmod(0o600)

    save()
    try:
        value = request(output, "/api/sessions/" + session) if reconnect else None
        if value is None:
            # A supplied child always attaches, even when this host has no receipt.
            value = request(output, "/api/sessions", data={"agent_workflow_type": fixture, "session_id": identity})
        if value.get("workflow_id") != session or value.get("job_id") != identity:
            raise RuntimeError("API returned a different admitted job")
        details["admission"] = value
        details["fixture"] = value["agent_workflow_type"]
        details["state"] = "admitted"
        save()
        with opener_log.open("ab") as browser_output:
            opener_log.chmod(0o600)
            opener = subprocess.Popen(opener_command, stdin=subprocess.DEVNULL, stdout=browser_output,
                                      stderr=subprocess.STDOUT, env=environment, close_fds=True,
                                      start_new_session=True)
        details["state"] = "browser-open-requested"
        save()
        print(f"Browser open requested: {browser_url}\nWaiting for native initialization; receipt: {receipt}", flush=True)
        native_run = native_ready(base, session, value.get("agent_run_id"), source="capture-v1")
        details["native_run_id"] = native_run
        details["state"] = "native-ready"
        save()
        print("Waiting for the stock browser page observation", flush=True)
        observation = browser_ready(base, session, launch_id, native_run, opener)
        details["browser_observation"] = observation
        details["state"] = "views-ready"
        save()
        print(f"Browser {observation['mode']}; opening terminal observer for {session}; Q exits only this observer", flush=True)
        os.execve(command[0], command, environment)
    except (OSError, ValueError, RuntimeError) as error:
        details["state"], details["error"] = "launcher-failed", str(error)
        save()
        raise RuntimeError(f"{error}; job identity retained in {receipt}. Browser URL: {browser_url}. "
                           f"Browser opener log: {opener_log}. Reconnect with --session {session}") from error


def main() -> None:
    """Expose preparation, readiness, diagnostics, fixture admission and safe shutdown."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18019)
    parser.add_argument("--architecture-port", type=int, default=18032)
    parser.add_argument("--telemetry-policy", choices=("disabled", "best-effort", "durable", "required"), default="durable")
    parser.add_argument("command", choices=("prepare", "up", "status", "logs", "orders", "lines", "down", "inspect", "demo"))
    parser.add_argument("--fixture", choices=("orders", "lines", "complex", "showcase"), default="orders")
    parser.add_argument("--session", help="reconnect demo to an existing admitted child workflow")
    args = parser.parse_args()
    output = args.output.absolute()
    if args.command == "prepare":
        prepare(output, args.port, args.architecture_port, args.telemetry_policy)
    elif args.command == "demo":
        demo(output, args.fixture, args.session)
    elif args.command == "up":
        print(run([*compose(output), "up", "-d", "--wait", "--wait-timeout", "150"]))
        print(json.dumps(request(output, "/health")))
    elif args.command == "status":
        print(json.dumps(request(output, "/api/sessions"), indent=2))
    elif args.command == "logs":
        print(run([*compose(output), "logs", "--no-color"]))
    elif args.command == "inspect":
        ids = run([*compose(output), "ps", "-aq"]).splitlines()
        print(run([*DOCKER, "inspect", *ids]))
    elif args.command in ("orders", "lines"):
        print(json.dumps(request(output, "/api/sessions", data={"agent_workflow_type": args.command,
                                                               "session_id": str(uuid.uuid4())}), indent=2))
    else:
        down(output)


if __name__ == "__main__":
    main()
