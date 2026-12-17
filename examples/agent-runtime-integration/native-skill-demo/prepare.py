"""Build pinned local dependencies and record immutable runtime identities."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
BUILD = ROOT / ".build"
INTEGRATION = "7607956c80b945891e3aa96eff9fde3dcdb9f326"
DOCKER = ["docker", "--host", "unix:///var/run/docker.sock"]


def run(*args: str) -> None:
    """Run one setup tool and stop immediately if it fails."""
    subprocess.run(args, cwd=ROOT, check=True)


def output(*args: str) -> str:
    """Read a bounded setup identity from a successful local command."""
    return subprocess.check_output(args, cwd=ROOT, text=True, timeout=30).strip()


def main() -> None:
    """Prepare a noneditable integration wheel, locked environment and local image."""
    BUILD.mkdir(exist_ok=True)
    source = BUILD / "ai-integrations"
    if not source.exists():
        run("git", "clone", "--no-checkout", "https://github.com/temporalio/ai-integrations.git", str(source))
    run("git", "-C", str(source), "checkout", "--detach", INTEGRATION)
    if output("git", "-C", str(source), "rev-parse", "HEAD") != INTEGRATION or output("git", "-C", str(source), "status", "--porcelain"):
        raise RuntimeError("dependency source is not the clean pinned commit")
    wheels = BUILD / "wheels"
    run("uvx", "--from", "uv==0.13.0", "uv", "build", "--wheel", "--out-dir", str(wheels), str(source / "python/claude_agent_sdk"))
    wheel = wheels / "temporalio_claude_agent_sdk-0.0.0-py3-none-any.whl"
    environment = ROOT / ".venv"
    if not environment.exists():
        run("uv", "venv", "--python", "3.12", str(environment))
    python = str(environment / "bin/python")
    run("uv", "pip", "install", "--python", python, "--require-hashes", "-r", str(ROOT / "requirements-host.txt"))
    run("uv", "pip", "install", "--python", python, "--no-deps", str(wheel))
    run("uv", "pip", "install", "--python", python, "--no-deps", "--reinstall", str(ROOT.parent / "support"))
    run(*DOCKER, "build", "--build-context", "runtime_support=" + str(ROOT.parent / "support"), "-t", "native-skill-demo:local", str(ROOT))
    image = output(*DOCKER, "image", "inspect", "native-skill-demo:local", "--format", "{{.Id}}")
    package = output(*DOCKER, "run", "--rm", "--network", "none", "--entrypoint", "sha256sum", image, "/opt/native-demo/package.json").split()[0]
    identity = {"integration_commit": INTEGRATION, "integration_wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "image": image, "package": package,
                "python": output(python, "--version"), "native_sdk": "0.2.168", "native_cli": "2.1.301"}
    (BUILD / "runtime.json").write_text(json.dumps(identity, indent=2) + "\n")
    print(json.dumps(identity, indent=2))


if __name__ == "__main__":
    main()
