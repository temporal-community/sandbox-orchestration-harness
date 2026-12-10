"""Supply caller-job admission and environment to the shared native process owner."""

import json
import os
from pathlib import Path

from native_runtime_support.guard import NativeOwner as SharedOwner, Server as SharedServer
from job import admit, inventory, source_identity, validate_environment


class NativeOwner(SharedOwner):
    """Keep caller-specific job admission outside the shared process lifetime."""

    def prepare_launch(self, identity: dict) -> tuple[dict[str, str], str]:
        """Check original input before the first launch and admit explicit runtime variables."""
        manifest = admit(Path('/job'), identity['job_package_sha256'])
        if identity['input_sha256'] != source_identity(manifest):
            raise ValueError('source identity differs from the admitted job')
        if not self.launch_id:
            actual = inventory(Path('/workspace/project'))
            original = {key.removeprefix('source/'): value for key, value in manifest['files'].items() if key.startswith('source/')}
            if actual != original:
                raise ValueError('workspace differs from the admitted input before launch')
        environment = {
            "PATH": "/opt/native-demo/venv/bin:/usr/local/bin:/usr/bin:/bin",
            "HOME": "/workspace/home", "CLAUDE_CONFIG_DIR": "/workspace/home/.claude",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "CLAUDE_CODE_ENTRYPOINT": "sdk-py",
            "CLAUDE_AGENT_SDK_VERSION": "0.2.168", "CLAUDE_CODE_SDK_READS_SESSION_STATE": "1",
            "PYTHONDONTWRITEBYTECODE": "1", "SKILL_RUNNER_JOB_ID": identity['job_id'],
            "SKILL_RUNNER_INPUT_SHA256": identity['input_sha256'],
        }
        environment.update(validate_environment(json.loads(Path('/run/job-env.json').read_text())))
        return environment, "/workspace/project"


class Server(SharedServer):
    """Prepare the caller workspace before the shared guard begins serving."""

    def __init__(self, owner: NativeOwner | None = None) -> None:
        """Set native ownership on staged inputs, credentials and project directories."""
        Path("/workspace/project").mkdir(parents=True, exist_ok=True)
        os.chown("/workspace/project", 1000, 1000)
        for path in Path("/workspace/project").rglob("*"):
            os.chown(path, 1000, 1000)
        credentials = Path("/workspace/home/.claude/.credentials.json")
        if credentials.exists():
            os.chown(credentials, 1000, 1000)
        super().__init__(owner if owner is not None else NativeOwner())


if __name__ == "__main__":
    if os.getpid() != 1:
        raise RuntimeError("run the guard only as the container's PID 1")
    with Server() as server:
        server.serve_forever()
