"""Check packaged source identity and installed native dependency versions."""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path("/opt/native-demo")
REQUIRED = {"bin/admit.py", "bin/control.py", "bin/guard.py", "plugin/.claude-plugin/plugin.json",
            "plugin/skills/order-summary/SKILL.md", "plugin/skills/order-summary/scripts/summarize.py"}


def inventory() -> dict:
    """Hash immutable example files and their native version contract."""
    files = {}
    for folder in ("plugin", "bin"):
        for path in sorted((ROOT / folder).rglob("*")):
            if path.is_file() and not path.is_symlink() and path.suffix != ".pyc":
                files[str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    if missing := REQUIRED - files.keys():
        raise ValueError("required package files are absent: " + ", ".join(sorted(missing)))
    return {"sdk": "0.2.168", "cli": "2.1.301", "files": files}


def main() -> None:
    """Build the manifest or refuse changed files, identity or native versions."""
    manifest = ROOT / "package.json"
    if sys.argv[1:] == ["build"]:
        manifest.write_text(json.dumps(inventory(), sort_keys=True, separators=(",", ":")))
        return
    raw = manifest.read_bytes()
    if hashlib.sha256(raw).hexdigest() != sys.argv[1]:
        raise ValueError("expected package identity differs")
    if json.loads(raw) != inventory():
        raise ValueError("installed package files differ")
    if importlib.metadata.version("claude-agent-sdk") != "0.2.168":
        raise ValueError("native SDK version differs")
    version = subprocess.check_output([str(ROOT / "bin/claude"), "--version"], text=True, timeout=10)
    if version.split()[0] != "2.1.301":
        raise ValueError("native CLI version differs")
    print(json.dumps({"package_sha256": sys.argv[1], "sdk": "0.2.168", "cli": version.strip()}))


if __name__ == "__main__":
    main()
