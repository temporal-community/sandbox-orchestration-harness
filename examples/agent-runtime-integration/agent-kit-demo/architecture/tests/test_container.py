"""Check immutable container authority without granting authority through an HTTP port."""

import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("container_entry", Path(__file__).resolve().parents[1] / "demo.py")
entry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(entry)


class ContainerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name)
        (self.output / "observers").mkdir()
        self.config = {"project": "project", "console_url": "http://127.0.0.1:19031",
                       "url": "http://127.0.0.1:19032", "port": 19032}
        self.cid = "a" * 64
        self.info = {"Id": self.cid, "Image": "sha256:image", "State": {"Running": True},
            "Config": {"Labels": {"com.docker.compose.project": "project",
                "com.docker.compose.service": "architecture", "com.docker.compose.config-hash": "hash"},
                "Cmd": ["python", "/opt/architecture/observer.py", "--project", "project",
                    "--console-url", self.config["console_url"], "--public-origin", self.config["url"],
                    "--console-transport", "http://console:8000", "--listen", "0.0.0.0", "--port", "8001"]},
            "HostConfig": {"PortBindings": {"8001/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19032"}]}}}
        self.snapshot = {"project": "project", "console_url": self.config["console_url"],
            "sources": {"docker": "connected", "events": "connected"},
            "observer": {"id": "instance", "hostname": self.cid[:12], "public_origin": self.config["url"]}}

    def identity(self):
        with patch.object(entry.stack, "run", return_value=json.dumps([self.info])):
            return entry.container_identity(self.cid, self.config)

    def test_inspect_rejects_foreign_project_service_port_and_command(self):
        for mutate in (
            lambda i: i["Config"]["Labels"].update({"com.docker.compose.project": "other"}),
            lambda i: i["Config"]["Labels"].update({"com.docker.compose.service": "console"}),
            lambda i: i["HostConfig"].update(PortBindings={}),
            lambda i: i["Config"].update(Cmd=["python", "foreign.py"]),
            lambda i: i["State"].update(Running=False),
        ):
            info = copy.deepcopy(self.info)
            mutate(info)
            with patch.object(entry.stack, "run", return_value=json.dumps([info])):
                with self.assertRaises(RuntimeError):
                    entry.container_identity(self.cid, self.config)
        with self.assertRaisesRegex(RuntimeError, "immutable Docker ID"):
            entry.container_identity("architecture", self.config)

    def test_start_only_observer_and_bind_actual_http_source(self):
        identity = self.identity()
        with patch.object(entry, "probe", side_effect=[None, self.snapshot]), \
             patch.object(entry.stack, "run", side_effect=["", "", self.cid]) as run, \
             patch.object(entry, "container_identity", return_value=identity):
            _, state = entry.collector(self.output, self.config)
        self.assertEqual(state["identity"], identity)
        self.assertEqual(state["observer_id"], "instance")
        self.assertEqual(run.call_args_list[1].args[0][-4:], ["up", "--detach", "--no-deps", "architecture"])
        self.assertEqual(run.call_args_list[1].kwargs["environment"]["AGENT_KIT_ARCHITECTURE_PORT"], "19032")

    def test_unresponsive_existing_container_is_not_adopted(self):
        with patch.object(entry, "probe", return_value=None), patch.object(entry.stack, "run", return_value=self.cid) as run:
            with self.assertRaisesRegex(RuntimeError, "no container was adopted or stopped"):
                entry.collector(self.output, self.config)
        self.assertEqual(run.call_count, 1)

    def test_checked_stop_targets_only_receipted_id_and_refuses_drift(self):
        identity = self.identity()
        receipt = self.output / "observers/architecture-19032.json"
        receipt.write_text(json.dumps({**self.config, "identity": identity, "observer_id": "instance"}))
        for current in ({**identity, "id": "b" * 64}, {**identity, "image_id": "other"},
                        {**identity, "configuration_sha256": "other"}):
            with patch.object(entry, "container_identity", return_value=current), patch.object(entry.stack, "run") as run:
                with self.assertRaisesRegex(RuntimeError, "identity is stale"):
                    entry.stop_observer(self.output, self.config)
            run.assert_not_called()
        with patch.object(entry, "container_identity", return_value=identity), \
             patch.object(entry, "probe", return_value=self.snapshot), patch.object(entry.stack, "run") as run:
            entry.stop_observer(self.output, self.config)
        self.assertEqual(run.call_args.args[0][-4:], ["stop", "--time", "5", self.cid])

    def test_restart_cannot_inherit_retained_http_authority(self):
        identity = self.identity()
        receipt = self.output / "observers/architecture-19032.json"
        receipt.write_text(json.dumps({**self.config, "identity": identity, "observer_id": "old-instance"}))
        with patch.object(entry, "container_identity", return_value=identity), \
             patch.object(entry, "probe", return_value=self.snapshot), patch.object(entry.stack, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "HTTP instance differs"):
                entry.stop_observer(self.output, self.config)
        run.assert_not_called()
