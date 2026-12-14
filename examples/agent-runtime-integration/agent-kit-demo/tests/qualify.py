"""Run the ordinary local synthetic qualification without credentials or model charges."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import shutil
import socket
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    """Own local test services and retain actual subprocess output and return codes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pattern", default="test_*.py")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    runtime = json.loads((ROOT / ".build/runtime.json").read_text())
    environment = {**os.environ, "TEMPORAL_ADDRESS": f"127.0.0.1:{port}", "GOWORK": "off",
        "AGENT_KIT_LIVE": "1", "AGENT_KIT_PROOF": str(output), "PYTHONDONTWRITEBYTECODE": "1",
        "NATIVE_DEMO_IMAGE": runtime["image"], "NATIVE_DEMO_PACKAGE": runtime["package"],
        "AGENT_KIT_PAYLOAD_DIR": str(output / "payloads"), "AGENT_KIT_OUTPUT": str(output)}
    fixture_bin = output / "fixture-bin"
    fixture_bin.mkdir()
    wrapper = fixture_bin / "docker"
    shutil.copyfile(ROOT / "tests/docker_delete_refusal.py", wrapper)
    wrapper.chmod(0o755)
    environment["AGENT_KIT_DELETE_REFUSAL"] = str(output / "delete-refusal.json")
    real_docker = shutil.which("docker")
    if real_docker is None:
        raise RuntimeError("Docker CLI is required")
    go_environment = {**environment, "AGENT_KIT_REAL_DOCKER": real_docker,
                      "PATH": str(fixture_bin) + os.pathsep + os.environ["PATH"]}
    processes = []
    files = []
    try:
        subprocess.run(["go", "build", "-o", str(output / "go-worker"), "./cmd/worker"], cwd=ROOT, env=environment, check=True)
        for name, command in (
            ("server", ["temporal", "server", "start-dev", "--ip", "127.0.0.1", "--port", str(port), "--headless"]),
        ):
            log = (output / (name + ".log")).open("wb")
            files.append(log)
            processes.append(subprocess.Popen(command, cwd=ROOT, env=environment, stdout=log, stderr=subprocess.STDOUT))
        for _ in range(100):
            check = subprocess.run(["temporal", "--address", environment["TEMPORAL_ADDRESS"], "--command-timeout", "1s", "operator", "cluster", "health"], capture_output=True)
            if check.returncode == 0:
                break
            if processes[0].poll() is not None:
                raise RuntimeError("local Temporal server exited before readiness")
            time.sleep(0.2)
        else:
            raise TimeoutError("local Temporal readiness timed out")
        for name, command in (("go-worker", [str(output / "go-worker")]), ("python-worker", [sys.executable, str(ROOT / "run_worker.py")])):
            log = (output / (name + ".log")).open("wb")
            files.append(log)
            processes.append(subprocess.Popen(command, cwd=ROOT, env=go_environment if name == "go-worker" else environment, stdout=log, stderr=subprocess.STDOUT))
        environment["AGENT_KIT_WORKER_PID"] = str(processes[-1].pid)
        with (output / "tests.log").open("wb") as log:
            result = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", args.pattern, "-v"], cwd=ROOT, env=environment, stdout=log, stderr=subprocess.STDOUT, timeout=1200)
        print((output / "tests.log").read_text())
        if result.returncode:
            raise SystemExit(result.returncode)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        for log in files:
            log.close()


if __name__ == "__main__":
    main()
