"""Check deployment isolation and native correlation at the observation boundary."""

import importlib.util
import base64
import io
import http.client
import json
from pathlib import Path
import tempfile
import sys
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("architecture_observer", Path(__file__).resolve().parents[1] / "observer.py")
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class StopLoop(Exception):
    pass


class ObserverTests(unittest.TestCase):
    def test_exec_inspection_requires_running_exact_transport_and_job_binding(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.node("abc", "sandbox", "job", "running", container_id="abc", job_id="job")
        observer.node("exec:def", "transport", "SDK exec", "exec_start", exec_id="def", container_id="abc", job_id="job")
        labels = {"native-demo.job": "job"}
        networks = {"agent-kit-project": {"NetworkID": "network"}}
        payload = base64.b64encode(json.dumps({"op": "launch", "binding": {"container_id": "abc", "job_id": "job"}}).encode()).decode()
        detail = {"ContainerID": "abc", "Running": True, "ProcessConfig": {
            "entrypoint": "/opt/native-demo/venv/bin/python", "arguments": ["/opt/native-demo/bin/control.py", payload]}}
        def read(path):
            if path == "/networks": return []
            if path == "/containers/json?all=1": return [{"Id": "abc", "Labels": labels, "NetworkSettings": {"Networks": networks}}]
            if path == "/containers/abc/json": return {"Name": "/job", "Created": "2026-12-12T23:33:47.935462246Z", "Config": {"Labels": labels, "Image": "image"},
                "State": {"Status": "running", "Running": True}, "NetworkSettings": {"Networks": networks}}
            if "/top?" in path: return {"Processes": []}
            if path == "/exec/def/json": return detail
            raise AssertionError(path)
        for container, expected in (("abc", True), ("foreign", None)):
            detail["ContainerID"] = container
            with patch.object(observer, "read_docker", side_effect=read), patch.object(module.time, "sleep", side_effect=StopLoop):
                with self.assertRaises(StopLoop): observer.reconcile()
            self.assertIs(observer.nodes["exec:def"]["exec_running"], expected)
            self.assertEqual(observer.nodes["abc"]["container_created_at"], "2026-12-12T23:33:47.935462246Z")

    def reconcile_once(self, observer, rows=(), inspect=None):
        """Supply one successful Docker snapshot without a real socket or loop."""
        def read(path):
            if path == "/networks":
                return []
            if path == "/containers/json?all=1":
                return list(rows)
            return inspect
        with patch.object(observer, "read_docker", side_effect=read), patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.reconcile()

    def test_snapshot_absence_does_not_claim_destroy(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.node("abc", "sandbox", "job", "running", container_id="abc", source="Docker inspect")
        self.reconcile_once(observer)
        self.assertEqual(observer.nodes["abc"]["status"], "absent at reconciliation")
        self.assertNotIn("destroy_observation", observer.nodes["abc"])
        self.assertFalse(any(e["action"] == "destroy" for e in observer.events))

    def test_captured_destroy_survives_absence_and_event_eviction(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.node("abc", "sandbox", "job", "running", container_id="abc")
        event = {"Type": "container", "Action": "destroy", "time": 1, "timeNano": 2,
                 "Actor": {"ID": "abc", "Attributes": {"native-demo.job": "job", "name": "job"}}}
        connection = unittest.mock.MagicMock()
        connection.get.return_value = io.BytesIO((json.dumps(event) + "\n").encode())
        with patch.object(module, "Docker", return_value=connection), patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.docker_events()
        for _ in range(100):
            observer.publish("test", "later observation", "test")
        self.reconcile_once(observer)
        self.assertEqual(observer.nodes["abc"]["status"], "destroy observed")
        self.assertEqual(observer.nodes["abc"]["destroy_observation"]["time_nano"], 2)
        self.assertFalse(any(e["action"] == "destroy" for e in observer.events))

    def test_reappearance_reports_present_inspect_state(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.node("abc", "container", "service", "absent at reconciliation")
        labels = {"com.docker.compose.project": "project"}
        info = {"Name": "/service", "Config": {"Labels": labels, "Image": "image"},
                "State": {"Status": "exited"}, "NetworkSettings": {"Networks": {}}}
        self.reconcile_once(observer, [{"Id": "abc", "Labels": labels}], info)
        self.assertEqual(observer.nodes["abc"]["status"], "exited")
        self.assertEqual(observer.nodes["abc"]["source"], "Docker inspect")

    def test_docker_allowlist_rejects_execution_and_proxy_routes(self):
        docker = module.Docker("/unused")
        for route in ("/containers/create", "/containers/abc/exec", "/images/json", "/containers/abc/archive"):
            with self.assertRaises(ValueError):
                docker.get(route)

    def test_session_label_and_exact_native_run_are_retained(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "agent_run_id": "run", "label": "Fixture", "execution_status": "RUNNING"}
        with patch.object(observer, "app_json", return_value={"sessions": [row]}), patch.object(module.threading.Thread, "start"), patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.application()
        self.assertEqual(observer.nodes["workflow"]["label"], "Fixture")
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection", "kind": "output", "sequence": 0}
        data = io.BytesIO((json.dumps({"source": "capture-v1", "workflow_id": "workflow", "run_id": "run", "offset": 0, "record": record}) + "\n").encode())
        with patch.object(module, "urlopen", return_value=data):
            observer.native(row)
        self.assertEqual(observer.offsets[("workflow", "run")], 1)
        self.assertEqual(observer.nodes["stream:workflow"]["run_id"], "run")

    def test_cross_run_native_record_never_animates(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        record = {"workflow_id": "workflow", "run_id": "wrong", "connection_id": "connection", "kind": "output"}
        data = io.BytesIO((json.dumps({"offset": 7, "record": record}) + "\n").encode())
        with patch.object(module, "urlopen", return_value=data):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertEqual(observer.edges, {})
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "disconnected")
        self.assertFalse(observer.nodes["stream:workflow"]["source_open"])

    def test_unmarked_eof_preserves_offset_and_retries_closed_owner(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "agent_run_id": "run", "label": "Fixture", "execution_status": "COMPLETED", "closed": True}
        observer.node("workflow", "workflow", "Fixture", "RUNNING")
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection", "kind": "output", "sequence": 0}
        data = io.BytesIO((json.dumps({"source": "capture-v1", "workflow_id": "workflow", "run_id": "run", "offset": 0, "record": record}) + "\n").encode())
        with patch.object(module, "urlopen", return_value=data):
            observer.native(row)
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "disconnected")
        self.assertIn("without a source boundary", observer.nodes["stream:workflow"]["error"])
        self.assertEqual(observer.offsets[("workflow", "run")], 1)
        with patch.object(observer, "app_json", return_value={"sessions": [row]}), patch.object(module.threading.Thread, "start") as start, patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.application()
        start.assert_called_once()
        terminal = {"source": "capture-v1", "state": "source-ended", "workflow_id": "workflow", "run_id": "run", "capture_state": "sealed", "gap": False, "next_offset": 1}
        with patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(terminal) + "\n").encode())) as opened:
            observer.native(row)
        self.assertIn("source=capture-v1&from_offset=1", opened.call_args.args[0])
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "source-ended")
        self.assertEqual(observer.nodes["stream:workflow"]["job_id"], "job")
        with patch.object(observer, "app_json", return_value={"sessions": [row]}), patch.object(module.threading.Thread, "start") as start, patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.application()
        start.assert_not_called()

    def test_explicit_incomplete_is_retained(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        with patch.object(module, "urlopen", return_value=io.BytesIO(b'{"source":"capture-v1","workflow_id":"workflow","run_id":"run","state":"incomplete","error":"source failure"}\n')):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "incomplete")
        self.assertEqual(observer.events[-1]["action"], "incomplete")

    def test_http_incomplete_read_is_disconnected(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        class BrokenResponse(io.BytesIO):
            def __next__(self):
                raise http.client.IncompleteRead(b"partial")
        with patch.object(module, "urlopen", return_value=BrokenResponse()):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "disconnected")

    def test_recording_retains_independent_snapshot_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            observer = module.Observer("project", "http://127.0.0.1", "/unused", path)
            observer.node("sandbox", "sandbox", "job", "running")
            observer.publish("docker", "start", "sandbox")
            observer.nodes["sandbox"]["status"] = "removed"
            observer.record.close()
            self.assertEqual(json.loads(path.read_text())["snapshot"]["nodes"][0]["status"], "running")

    def history_fact(self, event_id, when=100):
        return {"event_id": event_id, "event_time": when, "event_type": "workflow_execution_signaled_event_attributes",
                "primitive": "Signal", "phase": "received", "name": "native-completion", "activity_id": "",
                "scheduled_event_id": 0, "task_queue": "", "update_id": "", "association": "known"}

    def history_batch(self, source, events, cursor, caught_up=True):
        return {**source.snapshot(), "after_event_id": source.cursor, "next_event_id": cursor,
                "caught_up": caught_up, "reason": "" if caught_up else "history-scan-limit", "events": events}

    def test_history_backfill_reconnect_and_partial_sources_never_pulse(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        source = module.HistoryCursor("workflow", "run", "agent", "job")
        observer.history_sources[("workflow", "run")] = source
        with patch.object(module.time, "time", return_value=100):
            observer.accept_history(source, self.history_batch(source, [self.history_fact(1)], 1))
        self.assertEqual(observer.primitive_events[-1]["received_at"], 0)
        self.assertTrue(observer.primitive_events[-1]["historical"])
        with patch.object(module.time, "time", return_value=100):
            observer.accept_history(source, self.history_batch(source, [self.history_fact(2)], 2))
        self.assertEqual(observer.primitive_events[-1]["received_at"], 100)
        observer.accept_history(source, self.history_batch(source, [self.history_fact(3)], 3, caught_up=False))
        self.assertFalse(source.available)
        self.assertEqual(observer.primitive_events[-1]["received_at"], 0)
        with patch.object(module.time, "time", return_value=100):
            observer.accept_history(source, self.history_batch(source, [self.history_fact(4)], 4))
        self.assertEqual(observer.primitive_events[-1]["received_at"], 0)
        observer.node("workflow", "workflow", "admitted", "RUNNING", workflow_id="workflow", agent_run_id="run", job_id="job", created_at=1)
        with patch.object(observer, "app_json", side_effect=OSError("history unavailable")), \
             patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.primitive_history()
        self.assertFalse(source.available)
        self.assertFalse(source.primed)
        self.assertIn("unavailable", source.reason)

    def test_history_source_identity_order_and_duplicate_contract(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        source = module.HistoryCursor("workflow", "run", "agent", "job")
        valid = self.history_batch(source, [self.history_fact(1)], 1)
        for change in ({"run_id": "other"}, {"source": "other"}, {"job_id": "other"},
                       {"next_event_id": True}, {"caught_up": "true"}):
            with self.assertRaises(ValueError):
                observer.accept_history(source, {**valid, **change})
        self.assertEqual(source.cursor, 0)
        observer.accept_history(source, valid)
        observer.accept_history(source, self.history_batch(source, [self.history_fact(1)], 1))
        self.assertEqual(len(observer.primitive_events), 1)
        conflicting = {**self.history_fact(1), "name": "different"}
        with self.assertRaisesRegex(ValueError, "conflicting duplicate"):
            observer.accept_history(source, self.history_batch(source, [conflicting], 1))
        self.assertEqual(source.cursor, 1)

    def test_internal_console_transport_preserves_public_identity(self):
        observer = module.Observer("project", "http://127.0.0.1:19031", "/unused", None,
                                   console_transport="http://console:8000")
        with patch.object(module, "urlopen", return_value=io.BytesIO(b'{}')) as opened:
            observer.app_json("/api/sessions")
        self.assertEqual(opened.call_args.args[0], "http://console:8000/api/sessions")
        self.assertEqual(observer.snapshot()["console_url"], "http://127.0.0.1:19031")

    def test_capture_identity_cursor_gap_and_unsealed_end_fail_closed(self):
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "c", "kind": "output", "sequence": 1}
        for change, message in (({"source": "other"}, "source or exact-run"),
                                ({"run_id": "other"}, "source or exact-run"),
                                ({"offset": 2}, "cursor gap"), ({"offset": True}, "invalid native capture cursor")):
            observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
            item = {**base, "offset": 0, "record": record, **change}
            with patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(item)+"\n").encode())):
                observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
            self.assertIn(message, observer.nodes["stream:workflow"]["error"])
            self.assertFalse(observer.edges)
        for change in ({"capture_state": "open", "gap": False}, {"capture_state": "sealed", "gap": True}):
            observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
            item = {**base, "state": "source-ended", **change}
            with patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(item)+"\n").encode())):
                observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
            self.assertIn("gap-free seal", observer.nodes["stream:workflow"]["error"])

    def test_capture_status_is_not_completion_and_duplicate_content_is_not_reanimated(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "c", "kind": "output", "sequence": 1}
        rows = [{**base, "state": "capture-status", "capture_state": "incomplete", "mirror_state": "caught-up", "gap": True},
                {**base, "offset": 0, "record": record}, {**base, "offset": 1, "record": record}]
        with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows))+"\n").encode())):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertEqual(observer.offsets[("workflow", "run")], 2)
        self.assertEqual(sum(e["action"] == "output" for e in observer.events), 1)
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "disconnected")
        self.assertTrue(observer.nodes["stream:workflow"]["gap"])

    def test_conflicting_duplicate_record_is_visible_as_disconnection(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "c", "kind": "output", "sequence": 1}
        rows = [{"source": "capture-v1", "workflow_id": "workflow", "run_id": "run", "offset": offset,
                 "record": {**record, "message": message}} for offset, message in enumerate(("first", "different"))]
        with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows))+"\n").encode())):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertIn("conflicting native observation", observer.nodes["stream:workflow"]["error"])

    def test_native_end_requires_declared_committed_tail_and_disabled_mirror_is_valid(self):
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        for tail, expected in (({}, "disconnected"), ({"next_offset": 2}, "disconnected"),
                               ({"next_offset": True}, "disconnected"), ({"next_offset": 1}, "source-ended")):
            observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
            record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "c", "kind": "output", "sequence": 0}
            rows = [{**base, "state": "capture-status", "capture_state": "open", "mirror_state": "disabled", "gap": False},
                    {**base, "offset": 0, "record": record},
                    {**base, "state": "source-ended", "capture_state": "sealed", "mirror_state": "disabled", "gap": False, **tail}]
            with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows))+"\n").encode())):
                observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
            self.assertEqual(observer.nodes["stream:workflow"]["status"], expected)
            self.assertEqual(observer.offsets[("workflow", "run")], 1)
            if expected == "disconnected":
                self.assertIn("committed tail", observer.nodes["stream:workflow"]["error"])

    def test_ahead_capture_status_does_not_advance_delivered_cursor(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        rows = [{**base, "state": "capture-status", "capture_state": "open", "mirror_state": "disabled", "gap": False, "next_offset": 2}]
        rows += [{**base, "offset": offset, "record": {"workflow_id": "workflow", "run_id": "run",
                  "connection_id": "c", "kind": "output", "sequence": offset}} for offset in range(2)]
        rows += [{**base, "state": "source-ended", "capture_state": "sealed", "gap": False, "next_offset": 2}]
        with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows))+"\n").encode())):
            observer.native({"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"})
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "source-ended")
        self.assertEqual(sum(event["action"] == "output" for event in observer.events), 2)

    def test_raw_payload_is_recorded_once_outside_snapshot_summaries(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            observer = module.Observer("project", "http://127.0.0.1", "/unused", path)
            observer.publish("native stream", "output", "stream", {"message": "original payload"})
            observer.record.close()
            text = path.read_text()
            self.assertEqual(text.count("original payload"), 1)
            self.assertEqual(json.loads(text)["event"]["detail"], {"message": "original payload"})
            self.assertNotIn("detail", observer.snapshot()["events"][0])


if __name__ == "__main__":
    unittest.main()
