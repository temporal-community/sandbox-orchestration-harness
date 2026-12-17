"""Validate declared paths and bounded immutable package trees."""

import hashlib
from pathlib import Path, PurePosixPath
import stat

MAX_FILES = 5000
MAX_BYTES = 64 * 1024 * 1024

def relative_path(value: str) -> str:
    """Require a canonical relative artifact path within the job workspace."""
    path = PurePosixPath(value)
    if value == '.' or not value or path.is_absolute() or str(path) != value or any(part in ('', '.', '..') for part in path.parts):
        raise ValueError('artifact paths must be canonical relative paths')
    return value


def inventory(root: Path) -> dict[str, str]:
    """Hash bounded regular files and refuse symbolic links or special files."""
    result = {}
    total = 0
    if root.is_symlink() or not root.is_dir():
        raise ValueError('source must be a real directory')
    for path in sorted(root.rglob('*')):
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ValueError('source contains a symbolic link or special file')
        total += path.stat().st_size
        if len(result) >= MAX_FILES or total > MAX_BYTES:
            raise ValueError('source exceeds the package file or byte limit')
        result[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result
