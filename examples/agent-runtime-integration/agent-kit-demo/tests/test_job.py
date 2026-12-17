"""Challenge caller package boundaries without assuming a workload result schema."""

import json
from pathlib import Path
import tempfile
import unittest

from support import prepared
from job import admit, relative_path


class JobTests(unittest.TestCase):
    """Require distinct caller skills, immutable input correspondence and secret separation."""

    def test_two_distinct_caller_skills_and_changed_package_refusal(self) -> None:
        """The same preparation path admits different skills and detects byte changes."""
        with tempfile.TemporaryDirectory() as directory:
            jobs = [prepared(Path(directory), fixture) for fixture in ('orders', 'lines')]
            self.assertNotEqual(jobs[0]['request']['skill'], jobs[1]['request']['skill'])
            for job in jobs:
                package = Path(job['job_root']) / 'package'
                self.assertEqual(admit(package, job['job_package'])['request'], job['request'])
                source = next(p for p in (package / 'files/source').rglob('*') if p.is_file())
                source.write_bytes(source.read_bytes() + b'changed')
                with self.assertRaisesRegex(ValueError, 'files differ'):
                    admit(package, job['job_package'])

    def test_credentials_and_environment_do_not_enter_workflow_metadata(self) -> None:
        """Explicit local secret contents stay outside run.json and the caller manifest."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            secret = root / 'env.json'
            secret.write_text(json.dumps({'ANTHROPIC_API_KEY': 'synthetic-secret-boundary-value'}))
            credentials = root / 'credentials.json'
            credentials.write_text(json.dumps({'accessToken': 'synthetic-credential-file-value'}))
            job = prepared(root, runtime_env_file=str(secret), credentials_file=str(credentials))
            package = Path(job['job_root'])
            for path in (package / 'run.json', package / 'package/manifest.json'):
                self.assertNotIn('synthetic-secret-boundary-value', path.read_text())
                self.assertNotIn('synthetic-credential-file-value', path.read_text())
            with self.assertRaisesRegex(ValueError, 'control or provider'):
                secret.write_text(json.dumps({'TEMPORAL_API_KEY': 'forbidden'}))
                prepared(root, runtime_env_file=str(secret))

    def test_existing_outputs_and_symlinks_refuse_before_job_admission(self) -> None:
        """A stale source result or symbolic source cannot be a fresh artifact."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source'
            source.mkdir()
            (source / 'result.json').write_text('{}')
            with self.assertRaisesRegex(ValueError, 'already exists'):
                prepared(root, workspace=str(source))
            (source / 'result.json').unlink()
            (source / 'link').symlink_to('/etc/hostname')
            with self.assertRaisesRegex(ValueError, 'symbolic link'):
                prepared(root, workspace=str(source))

    def test_relative_result_paths_and_control_settings_refuse(self) -> None:
        """Traversal and invalid budgets cannot create a runtime job."""
        for path in ('../result', '/tmp/result', './result', 'a/../result', '.'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                relative_path(path)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for changes in ({'timeout_seconds': 0}, {'max_turns': True}, {'skill': 'missing'}, {'support_mounts': [{'source': str(root), 'target': '/var/run/docker.sock'}]}):
                with self.subTest(changes=changes), self.assertRaises(ValueError):
                    prepared(root, **changes)
