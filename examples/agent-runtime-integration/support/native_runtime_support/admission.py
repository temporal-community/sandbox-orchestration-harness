"""Verify immutable guest files and the pinned native SDK and CLI."""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
from pathlib import Path
import subprocess
import sys

def inventory(root: Path, folders: tuple[str, ...], required: set[str]) -> dict:
    """Hash immutable example files and their native version contract."""
    files = {}
    for folder in folders:
        for path in sorted((root / folder).rglob("*")):
            if path.is_file() and not path.is_symlink() and path.suffix != ".pyc":
                files[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    if missing := required - files.keys():
        raise ValueError("required package files are absent: " + ", ".join(sorted(missing)))
    return {"sdk": "0.2.168", "cli": "2.1.301", "files": files}


def main(root: Path, folders: tuple[str, ...], required: set[str]) -> None:
    """Build the manifest or refuse changed files, identity or native versions."""
    manifest = root / "package.json"
    if sys.argv[1:] == ["build"]:
        manifest.write_text(json.dumps(inventory(root, folders, required), sort_keys=True, separators=(",", ":")))
        return
    raw = manifest.read_bytes()
    if hashlib.sha256(raw).hexdigest() != sys.argv[1]:
        raise ValueError("expected package identity differs")
    if json.loads(raw) != inventory(root, folders, required):
        raise ValueError("installed package files differ")
    if importlib.metadata.version("claude-agent-sdk") != "0.2.168":
        raise ValueError("native SDK version differs")
    version = subprocess.check_output([str(root / "bin/claude"), "--version"], text=True, timeout=10)
    if version.split()[0] != "2.1.301":
        raise ValueError("native CLI version differs")
    print(json.dumps({"package_sha256": sys.argv[1], "sdk": "0.2.168", "cli": version.strip()}))
