"""Prepare synthetic caller configurations for actual runner boundary checks."""

import json
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from job import prepare


def prepared(parent: Path, fixture: str = 'orders', **changes) -> dict:
    """Prepare one unique fixture job with explicit source and runtime settings."""
    base = ROOT / 'tests/fixtures' / fixture
    value = json.loads((base / 'job.json').read_text())
    for key in ('workspace', 'plugin', 'runtime_env_file'):
        value[key] = str((base / value[key]).resolve())
    value.update(changes)
    config = parent / ('config-' + uuid.uuid4().hex + '.json')
    config.write_text(json.dumps(value))
    return prepare(config, parent / ('job-' + uuid.uuid4().hex))


def mounts(job: dict) -> list[str]:
    """Build only this test's explicit read-only package and writable workspace binds."""
    root = Path(job['job_root'])
    result = []
    for source, target, readonly in ((root / 'package', '/job', True),
                                     (root / 'workspace', '/workspace', False),
                                     (root / 'runtime-env.json', '/run/job-env.json', True)):
        result += ['--mount', f'type=bind,src={source},dst={target}' + (',readonly' if readonly else '')]
    return result
