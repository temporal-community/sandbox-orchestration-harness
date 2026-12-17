"""Prove service opt-in preserves host restrictions and shared payload identity."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import yaml

from runtime import settings

ROOT = Path(__file__).resolve().parents[1]


class ServiceConfigTests(unittest.TestCase):
    """Check endpoints and deployment storage before any Temporal connection."""

    def test_host_and_compose_endpoint_separation(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(settings()[0], "127.0.0.1:7233")
            os.environ["TEMPORAL_ADDRESS"] = "temporal:7233"
            with self.assertRaisesRegex(ValueError, "local Temporal endpoint"):
                settings()
            os.environ["AGENT_KIT_DEPLOYMENT"] = "compose"
            os.environ["TEMPORAL_ADDRESS"] = "example.com:7233"
            with self.assertRaisesRegex(ValueError, "local Temporal endpoint"):
                settings()

    def test_payload_directory_and_marker_must_match(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            payloads = root / "payloads"
            payloads.mkdir()
            marker = payloads / "deployment-id"
            marker.write_text("local-test\n")
            env = {"AGENT_KIT_DEPLOYMENT": "compose", "TEMPORAL_ADDRESS": "temporal:7233",
                   "AGENT_KIT_OUTPUT": raw, "AGENT_KIT_PAYLOAD_DIR": str(payloads), "AGENT_KIT_PROJECT": "local-test"}
            with patch.dict(os.environ, env, clear=True):
                self.assertEqual(settings(), ("temporal:7233", payloads))
                os.environ["AGENT_KIT_PAYLOAD_DIR"] = raw
                with self.assertRaisesRegex(ValueError, "payload directory must match"):
                    settings()
                os.environ["AGENT_KIT_PAYLOAD_DIR"] = str(payloads)
                marker.write_text("different-deployment")
                with self.assertRaisesRegex(ValueError, "deployment identity differs"):
                    settings()
                marker.write_text("local-test")
                with patch("runtime.os.access", return_value=False):
                    with self.assertRaisesRegex(ValueError, "not readable and writable"):
                        settings()

    def test_web_additions_preserve_existing_locked_versions(self):
        def versions(name):
            return dict(line.split("==", 1) for line in (ROOT / name).read_text().splitlines()
                        if "==" in line and not line.lstrip().startswith("#"))
        before = versions("requirements-host.txt")
        after = versions("requirements-web.txt")
        self.assertEqual({key: after[key] for key in before}, before)
        self.assertEqual(set(after) - set(before), {"annotated-doc", "fastapi"})

    def test_terminal_api_uses_only_existing_exact_web_pins(self):
        lock = (ROOT / "terminal/requirements.txt").read_text()
        before = (ROOT / "requirements-host.txt").read_text()
        pins = [line for line in lock.splitlines() if "==" in line]
        self.assertEqual({line.split("==")[0] for line in pins},
                         {"anyio", "click", "h11", "idna", "starlette", "typing-extensions", "uvicorn"})
        for line in pins:
            self.assertIn(line, before)
        for line in lock.splitlines():
            if "--hash=" in line:
                self.assertIn(line, before)
        dockerfile = (ROOT / "terminal/Dockerfile").read_text()
        self.assertIn('--require-hashes', dockerfile)
        self.assertIn('ENTRYPOINT ["python", "-m", "terminal_api"]', dockerfile)
        self.assertNotIn('temporal_agent_kit', dockerfile)

    def test_compose_socket_and_port_boundaries(self):
        config = yaml.safe_load((ROOT / "compose.yaml").read_text())
        services = config["services"]
        self.assertEqual(set(services), {"temporal", "go-worker", "python-worker", "console", "model", "client", "terminal", "architecture"})
        for name, service in services.items():
            sockets = [mount for mount in service.get("volumes", []) if "docker.sock" in json.dumps(mount)]
            self.assertEqual(bool(sockets), name in ("go-worker", "python-worker", "architecture"), name)
            for port in service.get("ports", []):
                self.assertTrue(port.startswith("127.0.0.1:"), name)
            self.assertFalse(any("KEY" in key or "TOKEN" in key for key in service.get("environment", {})), name)
        self.assertTrue(config["networks"]["native"]["internal"])
        self.assertFalse(services["console"].get("privileged", False))
        self.assertEqual(services["architecture"]["profiles"], ["observers"])
        self.assertNotIn("profiles", services["terminal"])
        self.assertNotIn("depends_on", services["terminal"])
        self.assertEqual(services["terminal"]["environment"]["TERM"], "xterm-256color")
        self.assertEqual(services["terminal"]["volumes"], ["native-archive:/archive", "native-receipts:/receipts"])
        self.assertIn("native-outbox:/outbox", services["python-worker"]["volumes"])
        self.assertEqual(set(config["volumes"]), {"native-outbox", "native-archive", "native-receipts"})
        self.assertEqual(services["python-worker"]["environment"]["AGENT_KIT_TERMINAL_URL"], "http://terminal:8002")
        self.assertFalse(any("/archive" in str(mount) for mount in services["console"]["volumes"]))



if __name__ == "__main__":
    unittest.main()
