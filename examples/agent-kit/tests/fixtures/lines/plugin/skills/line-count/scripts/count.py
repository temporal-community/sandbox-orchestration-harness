"""Compute a distinct synthetic file transformation inside the native runtime."""

import hashlib
import json
from pathlib import Path
import sys


def main() -> None:
    """Write or reread a job-bound report from the supplied notes file."""
    target = Path('artifacts/lines.json')
    if sys.argv[1:] == ['--show']:
        print(target.read_text().strip())
        return
    if sys.argv[1:]:
        raise ValueError('unexpected helper arguments')
    attempts = Path(".attempts")
    attempts.write_text(str(int(attempts.read_text()) + 1) if attempts.exists() else "1")
    effect = Path(".effect")
    if not effect.exists():
        effect.write_text("1")
    import time
    time.sleep(4)
    raw = Path('notes.txt').read_bytes()
    identity = json.loads(Path('/run/runtime-identity.json').read_text())
    lines = [line for line in raw.decode().splitlines() if line.strip()]
    result = {'job_id': identity['job_id'], 'input_sha256': hashlib.sha256(raw).hexdigest(),
              'nonempty_lines': len(lines), 'last_line': lines[-1] if lines else ''}
    target.parent.mkdir(exist_ok=True)
    target.write_text(json.dumps(result, sort_keys=True) + '\n')
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
