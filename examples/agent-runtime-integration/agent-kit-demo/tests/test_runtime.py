"""Exercise package refusal and process ownership in actual disposable containers."""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
import uuid

from support import mounts, prepared

ROOT = Path(__file__).resolve().parents[1]
DOCKER = ["docker", "--host", "unix:///var/run/docker.sock"]
PYTHON = "/opt/native-demo/venv/bin/python"


def request(op: str, **fields) -> str:
    """Encode a fixed local control message as shell-safe data."""
    return base64.b64encode(json.dumps({"op": op, **fields}).encode()).decode()


class SummaryTests(unittest.TestCase):
    """Check useful input-dependent computation separately from native execution."""

    def test_expected_totals_and_invalid_inputs(self) -> None:
        """Different real inputs change the report; invalid numeric data refuses."""
        path = ROOT / "tests/fixtures/orders/plugin/skills/order-summary/scripts/summarize.py"
        spec = importlib.util.spec_from_file_location("order_summary", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        first = b'{"orders":[{"category":"tools","amount":7},{"category":"tools","amount":4}]}'
        second = b'{"orders":[{"category":"books","amount":-2}]}'
        a, b = module.summarize(first, "job"), module.summarize(second, "job")
        self.assertEqual((a["rows"], a["total"], a["totals_by_category"]), (2, 11, {"tools": 11}))
        self.assertEqual((b["rows"], b["total"], b["totals_by_category"]), (1, -2, {"books": -2}))
        self.assertEqual(a["input_sha256"], hashlib.sha256(first).hexdigest())
        for raw in (b'{"orders":[{"category":"x","amount":true}]}', b"x" * 16385):
            with self.assertRaises(ValueError):
                module.summarize(raw, "job")


@unittest.skipUnless(os.environ.get("NATIVE_DEMO_IMAGE"), "set NATIVE_DEMO_IMAGE to run real Docker checks")
class RuntimeTests(unittest.TestCase):
    """Keep compute alive while proving native process stop and package admission."""

    def setUp(self) -> None:
        """Start only a uniquely named disposable container for this test."""
        self.container = ""
        self.image = os.environ["NATIVE_DEMO_IMAGE"]
        self.temporary = tempfile.TemporaryDirectory(prefix='agent-kit-runtime-')
        self.job = prepared(Path(self.temporary.name))

    def tearDown(self) -> None:
        """Remove the exact fixture resource after assertions, including failures."""
        self.remove_container()
        self.temporary.cleanup()

    def remove_container(self) -> None:
        """Return this fixture's workspace to the caller before deleting compute."""
        if self.container:
            restore = "from pathlib import Path; import os; paths=[Path('/workspace'),*Path('/workspace').rglob('*')]; [os.chown(p," + str(os.getuid()) + "," + str(os.getgid()) + ",follow_symlinks=False) for p in paths]"
            try:
                subprocess.run([*DOCKER, "exec", self.container, PYTHON, "-c", restore], check=True, capture_output=True, timeout=20)
            finally:
                subprocess.run([*DOCKER, "rm", "-f", self.container], capture_output=True, timeout=20)
                self.container = ""

    def start(self, fixture: bool = False, credential_owner: int | None = None) -> dict:
        """Boot the real guard, optionally with a controlled descendant process."""
        args = [*DOCKER, "run", "-d", "--network", "none", "--read-only",
                "--tmpfs", "/run:rw,size=4m", "--tmpfs", "/tmp:rw,size=32m",
                *mounts(self.job)]
        if fixture:
            child = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'],start_new_session=True); print('active',flush=True); time.sleep(60)"
            code = "import sys;sys.path.insert(0,'/opt/native-demo/bin');from guard import Server,NativeOwner;Server(NativeOwner((" + repr(PYTHON) + ",'-c'," + repr(child) + "))).serve_forever()"
            args += ["--entrypoint", PYTHON, self.image, "-c", code]
        elif credential_owner is not None:
            code = "import os,sys; os.chown('/workspace/home/.claude/.credentials.json'," + str(credential_owner) + "," + str(credential_owner) + "); sys.path.insert(0,'/opt/native-demo/bin'); from guard import Server; Server().serve_forever()"
            args += ["--entrypoint", PYTHON, self.image, "-c", code]
        else:
            args += [self.image]
        self.container = subprocess.check_output(args, text=True, timeout=30).strip()
        package = subprocess.check_output([*DOCKER, "exec", self.container, "sha256sum", "/opt/native-demo/package.json"], text=True, timeout=10).split()[0]
        binding = {"container_id": self.container, "job_id": str(uuid.uuid4()), "queue": "fixture",
                   "configuration_digest": "a" * 64, "image_id": self.image, "package_sha256": package,
                   "job_package_sha256": self.job['job_package'], "input_sha256": self.job['input_sha256']}
        deadline = time.monotonic() + 10
        while True:
            try:
                observed = self.control("identity", binding=binding)
                self.assertEqual(observed["container_id"], self.container)
                return binding
            except subprocess.CalledProcessError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.1)

    def control(self, op: str, **fields) -> dict:
        """Read the actual guard acknowledgement through its Docker boundary."""
        raw = subprocess.check_output([*DOCKER, "exec", self.container, PYTHON,
                                       "/opt/native-demo/bin/control.py", request(op, **fields)],
                                      stderr=subprocess.PIPE, timeout=15)
        return json.loads(raw)

    def test_private_credentials_readable_for_different_host_owner(self) -> None:
        """Native UID 1000 reads staged private credentials from either host owner."""
        secret = Path(self.temporary.name) / "credentials.json"
        secret.write_text("synthetic credential marker")
        self.job = prepared(Path(self.temporary.name), credentials_file=str(secret))
        for owner in (1000, 1001):
            with self.subTest(host_uid=owner):
                self.start(credential_owner=owner)
                code = "from pathlib import Path; import json; p=Path('/workspace/home/.claude/.credentials.json'); print(json.dumps({'value':p.read_text(),'uid':p.stat().st_uid,'mode':p.stat().st_mode & 0o777}))"
                value = json.loads(subprocess.check_output([*DOCKER, "exec", "--user", "1000:1000", self.container, PYTHON, "-c", code], timeout=10))
                self.assertEqual(value, {"value": "synthetic credential marker", "uid": 1000, "mode": 0o600})
                self.remove_container()

    def test_package_and_real_cli_version(self) -> None:
        """Reject a wrong package identity and run the admitted bundled CLI."""
        binding = self.start()
        base = [*DOCKER, "exec", self.container, PYTHON, "/opt/native-demo/bin/admit.py"]
        admitted = json.loads(subprocess.check_output([*base, binding["package_sha256"]], timeout=15))
        self.assertEqual(admitted["sdk"], "0.2.168")
        self.assertTrue(admitted["cli"].startswith("2.1.301"))
        refused = subprocess.run([*base, "0" * 64], capture_output=True, timeout=15)
        self.assertNotEqual(refused.returncode, 0)
        raw = subprocess.check_output([*DOCKER, "exec", "-i", self.container, PYTHON,
                                       "/opt/native-demo/bin/control.py",
                                       request("launch", binding=binding, launch_id=str(uuid.uuid4()), args=["--version"])],
                                      timeout=15)
        self.assertTrue(raw.decode().startswith("2.1.301"))
        self.assertEqual(self.control("stop-and-observe")["processes"], [])

    def test_native_exit_failure_reaches_launcher(self) -> None:
        """A real CLI argument error must fail the outside launcher."""
        binding = self.start()
        result = subprocess.run([*DOCKER, "exec", "-i", self.container, PYTHON,
                                 "/opt/native-demo/bin/control.py",
                                 request("launch", binding=binding, launch_id=str(uuid.uuid4()),
                                         args=["--native-demo-invalid-option"])],
                                capture_output=True, timeout=20)
        self.assertNotEqual(result.returncode, 0)
        observed = self.control("stop-and-observe")
        self.assertNotEqual(observed["exit_code"], 0)
        self.assertEqual(observed["processes"], [])

    def test_duplicate_refusal_and_detached_child_shutdown(self) -> None:
        """Refuse another consumer and kill a descendant outside the CLI group."""
        binding = self.start(fixture=True)
        process = subprocess.Popen([*DOCKER, "exec", "-i", self.container, PYTHON,
                                    "/opt/native-demo/bin/control.py",
                                    request("launch", binding=binding, launch_id=str(uuid.uuid4()), args=[])],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            deadline = time.monotonic() + 5
            while len(self.control("status")["processes"]) < 2:
                if time.monotonic() >= deadline:
                    self.fail("the actual child and detached descendant did not start")
                time.sleep(0.05)
            with self.assertRaises(subprocess.CalledProcessError):
                self.control("launch", binding=binding, launch_id=str(uuid.uuid4()), args=[])
            with self.assertRaises(subprocess.CalledProcessError):
                self.control("launch", binding={**binding, "job_id": "wrong"}, launch_id=str(uuid.uuid4()), args=[])
            before = self.control("status")
            with self.assertRaises(subprocess.CalledProcessError):
                self.control("stop-and-observe", expected_launch_id="stale-attachment")
            after = self.control("status")
            self.assertEqual(before["launch_id"], after["launch_id"])
            self.assertTrue(after["processes"])
            stopped = self.control("stop-and-observe")
            self.assertEqual(stopped["processes"], [])
            self.assertEqual(stopped["container_id"], self.container)
            running = subprocess.check_output([*DOCKER, "inspect", "--format", "{{.State.Running}}", self.container], text=True)
            self.assertEqual(running.strip(), "true")
            process.communicate(timeout=5)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)


if __name__ == "__main__":
    unittest.main()
