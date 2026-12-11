#!/usr/bin/env python3
"""Refuse one exact synthetic owned deletion in the qualification Go Worker only."""

import json
import os
from pathlib import Path
import sys


def main() -> None:
    """Delegate Docker unchanged unless the test selects this exact rm target."""
    marker = Path(os.environ["AGENT_KIT_DELETE_REFUSAL"])
    args = sys.argv[1:]
    if marker.exists():
        selected = json.loads(marker.read_text())
        if args == ["--host", "unix:///var/run/docker.sock", "rm", "-f", selected["container"]]:
            with marker.with_suffix(".jsonl").open("a") as stream:
                stream.write(json.dumps({"refused": args, "exit_status": 73}) + "\n")
            print("synthetic owned deletion refusal", file=sys.stderr)
            raise SystemExit(73)
    os.execv(os.environ["AGENT_KIT_REAL_DOCKER"], ["docker", *args])


if __name__ == "__main__":
    main()
