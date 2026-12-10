"""Select the immutable files required by this example."""

from pathlib import Path
from native_runtime_support import admission

ROOT = Path("/opt/native-demo")
REQUIRED = {"bin/admit.py", "bin/control.py", "bin/guard.py", "plugin/.claude-plugin/plugin.json",
            "plugin/skills/order-summary/SKILL.md", "plugin/skills/order-summary/scripts/summarize.py"}
REQUIRED |= {"bin/native_runtime_support/contracts.py", "bin/native_runtime_support/docker.py",
             "bin/native_runtime_support/control.py", "bin/native_runtime_support/admission.py",
             "bin/native_runtime_support/guard.py", "bin/native_runtime_support/files.py",
             "bin/native_runtime_support/__init__.py"}


def inventory() -> dict:
    """Hash this example's immutable package through shared admission."""
    return admission.inventory(ROOT, ("plugin", "bin"), REQUIRED)


if __name__ == "__main__":
    admission.main(ROOT, ("plugin", "bin"), REQUIRED)
