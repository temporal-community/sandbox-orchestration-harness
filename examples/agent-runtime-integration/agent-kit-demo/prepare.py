"""Build the pinned Agent Kit wheel and native runtime with locked host/web dependencies."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent
KIT = "42b79415fe9823ec387ca013af94a9fa0517e37a"


def run(*args: str) -> None:
    """Run one setup command at the example root and retain its actual failure."""
    subprocess.run(args, cwd=ROOT, check=True)


def output(*args: str) -> str:
    """Read one bounded setup identity."""
    return subprocess.check_output(args, cwd=ROOT, text=True, timeout=30).strip()


def main() -> None:
    """Install hash-locked packages, build immutable Agent Kit source and record provenance."""
    build = ROOT / ".build"
    build.mkdir(exist_ok=True)
    source = build / "agent-kit"
    if not source.exists():
        run("git", "clone", "--no-checkout", "https://github.com/temporal-community/temporal-agent-kit.git", str(source))
    run("git", "-C", str(source), "checkout", "--detach", KIT)
    if output("git", "-C", str(source), "rev-parse", "HEAD") != KIT or output("git", "-C", str(source), "status", "--porcelain"):
        raise RuntimeError("Agent Kit source differs from its immutable pin")
    run("uvx", "--from", "uv==0.13.0", "uv", "build", "--wheel", "--out-dir", str(build / "wheels"), str(source / "python"))
    wheel = build / "wheels/temporal_agent_kit-0.15.0-py3-none-any.whl"
    environment = ROOT / ".venv"
    if not environment.exists():
        run("uv", "venv", "--python", "3.12", str(environment))
    python = str(environment / "bin/python")
    run("uv", "pip", "install", "--python", python, "--require-hashes", "-r", str(ROOT / "requirements-web.txt"))
    run("uv", "pip", "install", "--python", python, "--no-deps", "--reinstall", str(wheel))
    run("uv", "pip", "check", "--python", python)
    run("uv", "pip", "install", "--python", python, "--no-deps", "--reinstall", str(ROOT.parent / "support"))
    run("docker", "--host", "unix:///var/run/docker.sock", "build", "--build-context", "runtime_support=" + str(ROOT.parent / "support"), "-t", "agent-kit-skills:local", str(ROOT))
    image = output("docker", "--host", "unix:///var/run/docker.sock", "image", "inspect", "agent-kit-skills:local", "--format", "{{.Id}}")
    package = output("docker", "--host", "unix:///var/run/docker.sock", "run", "--rm", "--network", "none", "--entrypoint", "sha256sum", image, "/opt/native-demo/package.json").split()[0]
    installed = json.loads(output(python, "-c", "import importlib.metadata as m,json; print(json.dumps({n:m.version(n) for n in ['temporal-agent-kit','temporalio-claude-agent-sdk','claude-agent-sdk','temporalio','mcp','pydantic']}))"))
    identity = {"agent_kit_commit": KIT, "agent_kit_wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "integration_source_commit": "5f920742c9f4055f965bee97b356ba08a0388c0f",
                "installed": installed, "image": image, "package": package,
                "python": output(python, "--version"), "native_cli": "2.1.301"}
    (build / "runtime.json").write_text(json.dumps(identity, indent=2) + "\n")
    print(json.dumps(identity, indent=2))


if __name__ == "__main__":
    main()
