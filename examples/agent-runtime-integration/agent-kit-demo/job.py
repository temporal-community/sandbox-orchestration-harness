"""Prepare an explicit local skill package without putting credentials in Workflow input."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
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


def validate_request(request: dict) -> None:
    """Validate the supported caller options without choosing a workload schema."""
    fields = {'skill', 'prompts', 'model', 'tools', 'allowed_tools', 'max_turns', 'timeout_seconds', 'artifacts'}
    if set(request) != fields:
        raise ValueError('job request has unexpected or missing fields')
    for key in ('skill', 'model'):
        if not isinstance(request[key], str) or not request[key] or len(request[key]) > 256:
            raise ValueError('skill and model must be nonempty bounded strings')
    if re.fullmatch(r'[a-zA-Z0-9_-]+:[a-zA-Z0-9_-]+', request['skill']) is None:
        raise ValueError('skill must name a plugin and skill')
    for key in ('prompts', 'tools', 'allowed_tools', 'artifacts'):
        items = request[key]
        if not isinstance(items, list) or not items or len(items) > 100 or not all(isinstance(x, str) and x for x in items):
            raise ValueError('job lists must contain bounded nonempty strings')
    if len(request['prompts']) > 8 or sum(len(p.encode()) for p in request['prompts']) > 128 * 1024:
        raise ValueError('prompt count or size exceeds the job limit')
    if 'Skill' not in request['tools'] or 'Skill' not in request['allowed_tools']:
        raise ValueError('the native Skill tool must be available')
    for key, limit in (('max_turns', 200), ('timeout_seconds', 7200)):
        if type(request[key]) is not int or not 1 <= request[key] <= limit:
            raise ValueError('native job budget is outside the supported range')
    for value in request['artifacts']:
        relative_path(value)


def admit(root: Path, expected: str) -> dict:
    """Check the immutable caller package and return its admitted request."""
    raw = (root / 'manifest.json').read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError('caller package identity differs')
    manifest = json.loads(raw)
    validate_request(manifest['request'])
    actual = inventory(root / 'files')
    if actual != manifest['files']:
        raise ValueError('caller package files differ')
    plugin, skill = manifest['request']['skill'].split(':')
    metadata = json.loads((root / 'files/plugin/.claude-plugin/plugin.json').read_text())
    if metadata.get('name') != plugin or not (root / 'files/plugin/skills' / skill / 'SKILL.md').is_file():
        raise ValueError('caller skill or plugin is missing or mismatched')
    return manifest


def prepare(config: Path, destination: Path) -> dict:
    """Copy caller files to a fresh job directory and keep runtime secrets separate."""
    value = json.loads(config.read_text())
    required = {'workspace', 'plugin', 'skill', 'prompts', 'model', 'tools', 'allowed_tools', 'artifacts'}
    optional = {'max_turns', 'timeout_seconds', 'runtime_env_file', 'credentials_file', 'support_mounts'}
    if not required <= value.keys() or value.keys() - required - optional:
        raise ValueError('job configuration has unexpected or missing fields')
    request = {key: value[key] for key in required - {'workspace', 'plugin'}}
    request.update(max_turns=value.get('max_turns', 32), timeout_seconds=value.get('timeout_seconds', 600))
    validate_request(request)
    base = config.resolve().parent
    source = (base / Path(value['workspace']).expanduser()).resolve()
    plugin = (base / Path(value['plugin']).expanduser()).resolve()
    inventory(source)
    inventory(plugin)
    destination = destination.resolve()
    if destination == source or source in destination.parents or destination == plugin or plugin in destination.parents:
        raise ValueError('job destination must be outside its input trees')
    destination.mkdir(parents=True, exist_ok=False)
    package = destination / 'package'
    shutil.copytree(source, package / 'files/source')
    shutil.copytree(plugin, package / 'files/plugin')
    files = inventory(package / 'files')
    manifest = {'request': request, 'files': files}
    raw = json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()
    (package / 'manifest.json').write_bytes(raw)
    package_sha = hashlib.sha256(raw).hexdigest()
    admit(package, package_sha)
    workspace = destination / 'workspace'
    shutil.copytree(package / 'files/source', workspace / 'project')
    for name in request['artifacts']:
        if (workspace / 'project' / name).exists():
            raise ValueError('declared output already exists in the source workspace')
    home = workspace / 'home/.claude'
    home.mkdir(parents=True)
    if value.get('credentials_file'):
        shutil.copyfile((base / Path(value['credentials_file']).expanduser()).resolve(), home / '.credentials.json')
        (home / '.credentials.json').chmod(0o600)
    environment = {}
    if value.get('runtime_env_file'):
        environment = json.loads((base / Path(value['runtime_env_file']).expanduser()).resolve().read_text())
    environment = validate_environment(environment)
    secret = destination / 'runtime-env.json'
    secret.write_text(json.dumps(environment))
    secret.chmod(0o600)
    mounts = value.get('support_mounts', [])
    if not isinstance(mounts, list) or len(mounts) > 16:
        raise ValueError('support mounts must be a bounded list')
    normalized = []
    for mount in mounts:
        if not isinstance(mount, dict) or set(mount) != {'source', 'target'}:
            raise ValueError('support mounts require source and target')
        host = (base / Path(mount['source']).expanduser()).resolve(strict=True)
        target = mount['target']
        if not isinstance(target, str) or not target.startswith('/run/support/') or '..' in PurePosixPath(target).parts or any(c in str(host) + target for c in ',\n\r'):
            raise ValueError('support mount must use a safe /run/support/ target')
        normalized.append({'source': str(host), 'target': target})
    source_sha = hashlib.sha256(json.dumps(inventory(package / 'files/source'), sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    result = {'job_root': str(destination), 'job_package': package_sha, 'input_sha256': source_sha,
              'request': request, 'support_mounts': normalized}
    (destination / 'run.json').write_text(json.dumps(result, indent=2) + '\n')
    return result


def validate_environment(environment: object) -> dict[str, str]:
    """Validate explicit runtime variables while keeping control credentials outside."""
    if not isinstance(environment, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in environment.items()):
        raise ValueError('runtime environment file must map names to strings')
    if any(not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', k) or k.startswith(('TEMPORAL_', 'DOCKER_', 'AWS_')) or k in {'HOME', 'PATH', 'CLAUDE_CONFIG_DIR', 'CLAUDE_CODE_ENTRYPOINT', 'CLAUDE_AGENT_SDK_VERSION', 'CLAUDE_CODE_SDK_READS_SESSION_STATE', 'SKILL_RUNNER_JOB_ID', 'SKILL_RUNNER_INPUT_SHA256'} for k in environment):
        raise ValueError('runtime environment overrides a control or provider setting')
    return environment


def source_identity(manifest: dict) -> str:
    """Identify the immutable source-file map independently of output creation."""
    files = {key.removeprefix('source/'): value for key, value in manifest['files'].items() if key.startswith('source/')}
    return hashlib.sha256(json.dumps(files, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def main() -> None:
    """Prepare a caller job or inspect the package from the native runtime."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path)
    parser.add_argument('--out', type=Path)
    parser.add_argument('--admit', type=Path)
    parser.add_argument('--expected')
    args = parser.parse_args()
    if args.admit is not None:
        manifest = admit(args.admit, args.expected)
        print(json.dumps({'job_package': args.expected, 'skill': manifest['request']['skill']}))
    elif args.config is not None and args.out is not None:
        print(json.dumps(prepare(args.config, args.out)))
    else:
        parser.error('supply --config/--out or --admit/--expected')


if __name__ == '__main__':
    main()
