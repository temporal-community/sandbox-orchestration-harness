"""Check stock HTTP membership cannot become guessed Temporal transport evidence."""

import copy
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("workflow_stream_observer", Path(__file__).resolve().parents[1] / "observer.py")
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class WorkflowStreamTests(unittest.TestCase):
    def fixture(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.sources.update(docker="connected", application="connected")
        observer.admissions = [{"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"}]
        observer.node("console", "container", "Console", "running", service="console", address_observed_at=100,
                      container_created_at="1970-01-01T00:00:10Z")
        row = {"subscription_id": "subscription", "workflow_id": "workflow", "run_id": "run", "job_id": "job",
               "response_open": True, "opened_at": 90, "body_generation": 2, "last_body_at": 99}
        batch = {"source": "workflow-stream-http-v1", "instance_id": "process", "hostname": "console",
                 "observed_at": 100, "complete": True, "subscriptions": [row]}
        return observer, batch, row

    def test_membership_activity_recovery_and_close_have_distinct_meanings(self):
        observer, batch, row = self.fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
            self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 0)
            observer.accept_workflow_stream(batch)
            self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 0)
            row.update(body_generation=3, last_body_at=100)
            observer.accept_workflow_stream(batch)
            self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 100)
            batch["instance_id"] = "replacement-process"
            observer.accept_workflow_stream(batch)
            self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 0)
            batch["subscriptions"] = []
            observer.accept_workflow_stream(batch)
            self.assertTrue(observer.workflow_stream["available"])
            self.assertEqual(observer.workflow_stream["subscriptions"], [])
            self.assertEqual(observer.workflow_stream_generations, {})

    def test_foreign_stale_incomplete_replaced_and_regressed_sources_are_refused(self):
        changes = [lambda o, b, r: b.update(source="native-subscriptions-v1"),
                   lambda o, b, r: b.update(complete=False),
                   lambda o, b, r: b.update(observed_at=94),
                   lambda o, b, r: b.update(observed_at=float("nan")),
                   lambda o, b, r: b.update(hostname="other"),
                   lambda o, b, r: r.update(run_id="other"),
                   lambda o, b, r: r.update(job_id="other"),
                   lambda o, b, r: r.update(response_open=False),
                   lambda o, b, r: r.update(body_generation=True),
                   lambda o, b, r: r.update(body_generation=2**53),
                   lambda o, b, r: b["subscriptions"].append(dict(r)),
                   lambda o, b, r: o.sources.update(application="disconnected"),
                   lambda o, b, r: o.sources.update(docker="disconnected"),
                   lambda o, b, r: o.nodes["console"].update(address_observed_at=94),
                   lambda o, b, r: o.nodes["console"].update(status="exited"),
                   lambda o, b, r: o.nodes["console"].update(container_created_at="1970-01-01T00:01:35Z")]
        for change in changes:
            with self.subTest(change=change):
                observer, batch, row = self.fixture()
                change(observer, batch, row)
                with patch.object(module.time, "time", return_value=100), self.assertRaises(ValueError):
                    observer.accept_workflow_stream(batch)
                self.assertFalse(observer.workflow_stream["available"])
        observer, batch, row = self.fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
            row["body_generation"] = 1
            with self.assertRaisesRegex(ValueError, "regressed"):
                observer.accept_workflow_stream(batch)

    def test_snapshot_exports_only_bounded_metadata_and_admitted_relationship(self):
        observer, batch, row = self.fixture()
        row["payload"] = "must not escape"
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
        value = observer.snapshot()["workflow_stream"]
        self.assertNotIn("payload", value["subscriptions"][0])
        self.assertEqual(value["server_container_id"], "console")
        self.assertNotIn("poll_run_id", value["subscriptions"][0])
        copied = copy.deepcopy(value)
        value["subscriptions"].clear()
        self.assertEqual(len(observer.snapshot()["workflow_stream"]["subscriptions"]), 1)
        self.assertEqual(len(copied["subscriptions"]), 1)

    def test_fresh_http_preserves_bound_process_across_slow_topology_cycle(self):
        observer, batch, row = self.fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
        original = copy.deepcopy(observer.workflow_stream["binding"])
        for now in (106, 111, 122):
            with self.subTest(now=now), patch.object(module.time, "time", return_value=now):
                batch["observed_at"] = now
                row.update(body_generation=row["body_generation"] + 1, last_body_at=now)
                observer.accept_workflow_stream(batch)
                self.assertEqual(observer.workflow_stream["binding"], original)
                self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], now)
                self.assertEqual(observer.nodes["console"]["address_observed_at"], 100)
        batch["subscriptions"] = []
        with patch.object(module.time, "time", return_value=122):
            observer.accept_workflow_stream(batch)
        self.assertEqual(observer.workflow_stream["subscriptions"], [])

    def test_process_change_requires_new_actual_container_inspection(self):
        observer, batch, row = self.fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
        batch.update(instance_id="new-process", observed_at=111)
        with patch.object(module.time, "time", return_value=111):
            with self.assertRaisesRegex(ValueError, "initial container observation unavailable"):
                observer.accept_workflow_stream(batch)
            observer.nodes["console"]["address_observed_at"] = 111
            observer.accept_workflow_stream(batch)
        self.assertEqual(observer.workflow_stream["binding"]["instance_id"], "new-process")
        self.assertEqual(observer.workflow_stream["binding"]["docker_observed_at"], 111)
        self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 0)

    def test_bound_process_does_not_override_actual_source_or_container_loss(self):
        changes = [lambda o, b: o.sources.update(docker="disconnected"),
                   lambda o, b: o.sources.update(application="disconnected"),
                   lambda o, b: o.nodes["console"].update(status="exited"),
                   lambda o, b: o.nodes["console"].update(status="destroy observed"),
                   lambda o, b: o.nodes["console"].update(id="replacement"),
                   lambda o, b: o.nodes["console"].update(container_created_at="1970-01-01T00:01:50Z"),
                   lambda o, b: b.update(observed_at=100)]
        for change in changes:
            with self.subTest(change=change):
                observer, batch, row = self.fixture()
                with patch.object(module.time, "time", return_value=100):
                    observer.accept_workflow_stream(batch)
                batch["observed_at"] = 111
                change(observer, batch)
                with patch.object(module.time, "time", return_value=111), self.assertRaises(ValueError):
                    observer.accept_workflow_stream(batch)

    def test_http_failure_clears_binding_and_recovery_revalidates_topology(self):
        observer, batch, row = self.fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_workflow_stream(batch)
        class EndLoop(Exception):
            pass
        with patch.object(module, "urlopen", side_effect=OSError("receiver unavailable")), \
                patch.object(module.time, "sleep", side_effect=EndLoop):
            with self.assertRaises(EndLoop):
                observer.workflow_stream_observations()
        self.assertFalse(observer.workflow_stream["available"])
        self.assertEqual(observer.workflow_stream_generations, {})
        batch["observed_at"] = 111
        with patch.object(module.time, "time", return_value=111):
            with self.assertRaisesRegex(ValueError, "initial container observation unavailable"):
                observer.accept_workflow_stream(batch)
            observer.nodes["console"]["address_observed_at"] = 111
            observer.accept_workflow_stream(batch)
        self.assertEqual(observer.workflow_stream["subscriptions"][0]["received_at"], 0)


if __name__ == "__main__":
    unittest.main()
