"""Select the immutable files required by this example."""

from pathlib import Path
from native_runtime_support import admission

ROOT = Path("/opt/native-demo")
REQUIRED = {"bin/admit.py", "bin/control.py", "bin/guard.py", "bin/job.py"}
REQUIRED |= {"bin/native_runtime_support/contracts.py", "bin/native_runtime_support/docker.py",
             "bin/native_runtime_support/control.py", "bin/native_runtime_support/admission.py",
             "bin/native_runtime_support/guard.py", "bin/native_runtime_support/files.py",
             "bin/native_runtime_support/__init__.py"}


def inventory() -> dict:
    """Hash this example's immutable package through shared admission."""
    return admission.inventory(ROOT, ("bin",), REQUIRED)


if __name__ == "__main__":
    admission.main(ROOT, ("bin",), REQUIRED)
