"""Build and control one isolated local synthetic Compose deployment."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.request
import uuid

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


def prepare(output: Path, port: int) -> None:
    """Build immutable source packages and create a fresh output/project identity."""
    if not output.is_absolute() or any(char in str(output) for char in "\n\r,$'\" "):
        raise ValueError("output must be an absolute daemon-visible path without spaces or Compose interpolation characters")
    output.mkdir(parents=True, exist_ok=False)
    project = "ak-" + uuid.uuid4().hex[:12]
    for name in ("jobs", "payloads", "temporal"):
        (output / name).mkdir()
    (output / "temporal").chmod(0o777)
    (output / "payloads/deployment-id").write_text(project + "\n")
    run([sys.executable, str(ROOT / "prepare.py")], log=output / "prepare.log")
    run(["go", "build", "-o", str(ROOT / ".build/go-worker"), "./cmd/worker"],
        log=output / "go-build.log", environment={**os.environ, "CGO_ENABLED": "0", "GOWORK": "off"})
    runtime = json.loads((ROOT / ".build/runtime.json").read_text())
    values = {"AGENT_KIT_PROJECT": project, "AGENT_KIT_OUTPUT": str(output), "AGENT_KIT_PORT": str(port),
              "AGENT_KIT_SERVICE_IMAGE": "agent-kit-services:" + project,
              "NATIVE_DEMO_IMAGE": runtime["image"], "NATIVE_DEMO_PACKAGE": runtime["package"]}
    (output / "compose.env").write_text("".join(f"{key}={value}\n" for key, value in values.items()))
    (output / "compose.env").chmod(0o600)
    (output / "deployment.json").write_text(json.dumps({**values, "runtime": runtime}, indent=2) + "\n")
    run([*compose(output), "config"], log=output / "compose-config.yaml")
    run([*compose(output), "build", "console"], log=output / "compose-build.log")
    identity = {"service_image": json.loads(run([*DOCKER, "image", "inspect", values["AGENT_KIT_SERVICE_IMAGE"]]))[0]["Id"],
                "go_worker_sha256": hashlib.sha256((ROOT / ".build/go-worker").read_bytes()).hexdigest(),
                "web_lock_sha256": hashlib.sha256((ROOT / "requirements-web.txt").read_bytes()).hexdigest(),
                "compose_sha256": hashlib.sha256((ROOT / "compose.yaml").read_bytes()).hexdigest()}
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
    run([*compose(output), "logs", "--no-color"], log=output / "services.log")
    run([*compose(output), "down"])
    print(f"Stopped {deployment['AGENT_KIT_PROJECT']}; retained {output}")


def main() -> None:
    """Expose preparation, readiness, diagnostics, fixture admission and safe shutdown."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18019)
    parser.add_argument("command", choices=("prepare", "up", "status", "logs", "orders", "lines", "down", "inspect"))
    args = parser.parse_args()
    output = args.output.absolute()
    if args.command == "prepare":
        prepare(output, args.port)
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
