"""Check deployment isolation and native correlation at the observation boundary."""

import importlib.util
import base64
import io
import http.client
import json
from pathlib import Path
import tempfile
import sys
import subprocess
import threading
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("architecture_observer", Path(__file__).resolve().parents[1] / "observer.py")
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class StopLoop(Exception):
    pass


class ObserverTests(unittest.TestCase):
    def test_admission_feed_applies_full_snapshots_without_periodic_session_listing(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "agent_run_id": "run",
               "execution_status": "RUNNING", "closed": False, "label": "Original"}
        complete = {**row, "closed": True, "execution_status": "COMPLETED"}
        frames = b": keepalive\n\nevent: sessions\ndata: " + json.dumps({"sessions": [row]}).encode() + b"\n\n"
        frames += b"event: sessions\ndata: " + json.dumps({"sessions": [complete]}).encode() + b"\n\n"
        with patch.object(module.threading.Thread, "start") as started, patch.object(observer, "app_json") as listing:
            with self.assertRaisesRegex(OSError, "feed ended"):
                observer.read_admission_events(io.BytesIO(frames))
        self.assertEqual(observer.nodes["workflow"]["execution_status"], "COMPLETED")
        self.assertEqual(observer.sources["application"], "connected")
        started.assert_called_once()
        listing.assert_not_called()
        self.assertTrue(all(event["action"] != "sessions reconciled" for event in observer.events))
        with patch.object(module, "urlopen", return_value=io.BytesIO(frames)) as opened, \
                patch.object(module.threading.Thread, "start"), patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.application()
        self.assertEqual(opened.call_args.args[0], "http://127.0.0.1/demo/admissions/events")
        self.assertIn("disconnected", observer.sources["application"])
        self.assertIn("workflow", observer.nodes)

    def test_bad_or_oversized_admission_frames_keep_known_evidence(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "agent_run_id": "run", "execution_status": "RUNNING"}
        with patch.object(module.threading.Thread, "start"):
            observer.accept_sessions({"sessions": [row]})
        for frame in (b'event: sessions\ndata: {"sessions":null}\n\n',
                      b'event: error\ndata: {}\n\n', b'data: ' + b'x' * (1024 * 1024) + b'\n\n'):
            with self.assertRaises(ValueError):
                observer.read_admission_events(io.BytesIO(frame))
            self.assertEqual(observer.nodes["workflow"]["execution_status"], "RUNNING")

    def test_partial_admission_waits_for_actual_child_run_and_full_snapshot_withdraws_it(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "execution_status": "RUNNING", "closed": False}
        with patch.object(module.threading.Thread, "start") as started:
            for run in (None, ""):
                observer.accept_sessions({"sessions": [{**row, "agent_run_id": run}]})
            started.assert_not_called()
            observer.accept_sessions({"sessions": [{**row, "agent_run_id": "actual-run"}]})
            started.assert_called_once()
            observer.accept_sessions({"sessions": []})
        self.assertFalse(observer.nodes["workflow"]["admission_available"])
        self.assertEqual(observer.nodes["workflow"]["agent_run_id"], "actual-run")

    def ingress_fixture(self):
        """Use actual POST metadata and independently inspected producer/server endpoints."""
        observer, admission, _, batch = self.subscription_fixture()
        observer.node("python", "container", "Python", "running", service="python-worker", address_observed_at=100,
                      container_created_at="1970-01-01T00:00:10Z",
                      endpoint_addresses=[{"address": "172.20.0.10", "network_id": "network"}])
        request = {"request_id": "post", "job_id": "job", "workflow_id": "workflow", "run_id": "run",
                   "peer_host": "172.20.0.10", "direct_peer": True, "open": True, "generation": 0,
                   "opened_at": 90, "updated_at": 100, "last_record_at": 0}
        batch["ingress"] = [request]
        return observer, admission, request, batch

    def test_ingress_post_lifetime_and_generation_are_independent_of_replay_and_checkpoint(self):
        observer, admission, request, batch = self.ingress_fixture()
        key = "ingress:api:post"
        with patch.object(module.time, "time", return_value=100):
            observer.accept_ingress(batch, [admission])
            self.assertEqual(observer.nodes[key]["client_container_id"], "python")
            self.assertEqual(observer.nodes[key]["server_container_id"], "terminal")
            self.assertTrue(observer.nodes[key]["source_open"])
            self.assertEqual(observer.nodes[key]["last_activity_at"], 0)
            request.update(open=False, generation=1, last_record_at=100)
            observer.accept_ingress(batch, [admission])
            self.assertEqual(observer.nodes[key]["last_activity_at"], 100)
            self.assertFalse(observer.nodes[key]["source_open"])
        with patch.object(module.time, "time", return_value=101):
            batch["observed_at"] = 101
            observer.accept_ingress(batch, [admission])
            self.assertEqual(observer.nodes[key]["last_activity_at"], 100)
            batch["instance_id"] = "restarted"
            observer.accept_ingress(batch, [admission])
            self.assertEqual(observer.nodes["ingress:restarted:post"]["last_activity_at"], 0)
            batch["ingress"] = [{**request, "request_id": "checkpoint", "generation": 0, "last_record_at": 0}]
            observer.accept_ingress(batch, [admission])
            self.assertEqual(observer.nodes["ingress:restarted:checkpoint"]["last_activity_at"], 0)

    def test_ingress_peer_join_refuses_ambiguous_stale_replaced_wrong_network_or_wrong_role(self):
        for change in ("ambiguous", "stale", "replacement", "server-replacement", "network", "role", "proxy", "docker-gap"):
            with self.subTest(change=change):
                observer, admission, request, batch = self.ingress_fixture()
                if change == "ambiguous": observer.node("duplicate", "container", "duplicate", "running", **{
                    key: value for key, value in observer.nodes["python"].items() if key not in ("id", "kind", "label", "status")})
                if change == "stale": observer.nodes["python"]["address_observed_at"] = 94
                if change == "replacement": observer.nodes["python"]["container_created_at"] = "1970-01-01T00:01:35Z"
                if change == "server-replacement": observer.nodes["terminal"]["container_created_at"] = "1970-01-01T00:01:35Z"
                if change == "network": observer.nodes["python"]["endpoint_addresses"][0]["network_id"] = "other"
                if change == "role": observer.nodes["python"]["service"] = "console"
                if change == "proxy": request["direct_peer"] = False
                if change == "docker-gap": observer.sources["docker"] = "disconnected"
                with patch.object(module.time, "time", return_value=100):
                    observer.accept_ingress(batch, [admission])
                self.assertIsNone(observer.nodes["ingress:api:post"]["client_container_id"])
                self.assertIsNone(observer.nodes["ingress:api:post"]["server_container_id"])

    def test_ingress_rejects_wrong_admission_or_incomplete_snapshot(self):
        for change in ("run", "job", "stale", "future", "duplicate", "incomplete"):
            observer, admission, request, batch = self.ingress_fixture()
            if change == "run": request["run_id"] = "other"
            if change == "job": request["job_id"] = "other"
            if change == "stale": batch["observed_at"] = 94
            if change == "future": batch["observed_at"] = 101
            if change == "duplicate": batch["ingress"].append(dict(request))
            if change == "incomplete": batch["complete"] = False
            with patch.object(module.time, "time", return_value=100), self.assertRaises(ValueError):
                observer.accept_ingress(batch, [admission])

    def test_terminal_metadata_loop_retries_native_from_retained_admission_without_console_listing(self):
        observer, admission, request, batch = self.ingress_fixture()
        observer.admissions = [admission]
        with patch.object(module.time, "time", return_value=100), \
                patch.object(module, "urlopen", return_value=io.BytesIO(json.dumps(batch).encode())) as opened, \
                patch.object(observer, "app_json") as listing, patch.object(module.threading.Thread, "start") as started, \
                patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop): observer.terminal_observations()
        self.assertEqual(opened.call_args.args[0], "http://127.0.0.1:18033/demo/native-subscriptions")
        listing.assert_not_called()
        started.assert_called_once()
        self.assertEqual(observer.sources["native ingress"], "connected")

    def test_terminal_native_reconnect_binds_source_identity_and_exact_run(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None, terminal_transport="http://terminal:8002")
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run", "source_id": "archive"}
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection", "kind": "output", "sequence": 0}
        rows = [{**base, "offset": 0, "record": record}, {**base, "source_id": "replacement", "state": "source-ended"}]
        row = {"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"}
        with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows)) + "\n").encode())) as opened:
            observer.native(row)
        self.assertTrue(opened.call_args.args[0].startswith("http://terminal:8002/demo/native/workflow?"))
        self.assertIn("run_id=run", opened.call_args.args[0])
        self.assertIn("archive identity changed", observer.nodes["stream:workflow"]["error"])
        self.assertEqual(observer.native_sources[("workflow", "run")], "archive")
        with patch.object(module, "urlopen", return_value=io.BytesIO()) as opened:
            observer.native(row)
        self.assertIn("source_id=archive", opened.call_args.args[0])
        self.assertIn("from_offset=1", opened.call_args.args[0])

    def model_fixture(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.sources.update(docker="connected", application="connected")
        for identity, service, address in (("a" * 64, "model", "172.20.0.2"), ("console", "console", "172.20.0.3")):
            observer.node(identity, "container", service, "running", service=service, address_observed_at=100,
                          endpoint_addresses=[{"network_id": "network", "address": address}])
        observer.node("sandbox", "sandbox", "job", "running", job_id="job", address_observed_at=100,
                      container_created_at="1970-01-01T00:00:10Z",
                      endpoint_addresses=[{"network_id": "network", "address": "172.20.0.9"}])
        observer.node("workflow", "workflow", "job", "RUNNING", job_id="job", workflow_id="workflow", agent_run_id="run")
        row = dict(request_id="request", endpoint="messages", peer_host="172.20.0.9", peer_port=1234,
                   response_id="msg_response", started_at=90, response_started_at=91, last_send_at=92,
                   send_generation=2, ended_at=0, outcome="open")
        batch = dict(source=module.MODEL_SOURCE, instance_id="instance", hostname="a" * 12,
                     observed_at=100, complete=True, requests=[row])
        return observer, row, batch

    def test_model_facts_bind_exact_admission_and_only_new_server_facts_pulse(self):
        observer, row, batch = self.model_fixture()
        key = "model-request:instance:request"
        with patch.object(module.time, "time", return_value=100):
            self.assertEqual(observer.model_provider()[1], "http://172.20.0.2:8080/demo/model-observations")
            observer.accept_model_observations(batch, "a" * 64)
            self.assertEqual(observer.nodes[key]["client_container_id"], "sandbox")
            self.assertEqual(observer.nodes[key]["run_id"], "run")
            self.assertEqual(observer.nodes[key]["response_activity_at"], 0)
            row.update(send_generation=3, last_send_at=100.5);batch["observed_at"] = 101
        with patch.object(module.time, "time", return_value=101):
            observer.accept_model_observations(batch, "a" * 64)
            self.assertEqual(observer.nodes[key]["response_activity_at"], 101)
            observer.accept_model_observations(batch, "a" * 64)
            self.assertEqual(observer.nodes[key]["response_activity_at"], 101)
            row.update(ended_at=101, outcome="complete")
            observer.accept_model_observations(batch, "a" * 64)
            self.assertEqual(observer.nodes[key]["outcome"], "complete")
            observer.invalidate_model("unavailable")
            self.assertFalse(observer.nodes[key]["source_available"])
            self.assertEqual(observer.sources["application"], "connected")
            observer.accept_model_observations(batch, "a" * 64)
            self.assertEqual(observer.nodes[key]["response_activity_at"], 0)
        # A completed request first seen between successful polls still has two fresh facts.
        row.update(request_id="fast", response_id="msg_fast", started_at=101.1, response_started_at=101.2,
                   last_send_at=101.3, ended_at=101.4, send_generation=1)
        batch["observed_at"] = 102
        with patch.object(module.time, "time", return_value=102):
            observer.accept_model_observations(batch, "a" * 64)
        self.assertEqual(observer.nodes["model-request:instance:fast"]["request_activity_at"], 102)
        self.assertEqual(observer.nodes["model-request:instance:fast"]["response_activity_at"], 102)

    def test_model_snapshot_and_peer_failures_never_invent_role_or_boundary(self):
        for change in ("hostname", "incomplete", "stale", "future", "generation", "duplicate-model",
                       "ambiguous-peer", "wrong-network", "replaced", "no-admission", "docker-gap"):
            observer, row, batch = self.model_fixture()
            if change == "hostname": batch["hostname"] = "foreign"
            if change == "incomplete": batch["complete"] = False
            if change == "stale": batch["observed_at"] = 94
            if change == "future": batch["observed_at"] = 101
            if change == "generation": row["send_generation"] = 0
            if change == "duplicate-model": observer.node("b" * 64, "container", "model", "running", service="model", address_observed_at=94)
            if change == "ambiguous-peer": observer.node("other", "container", "other", "running", address_observed_at=100, endpoint_addresses=observer.nodes["sandbox"]["endpoint_addresses"])
            if change == "wrong-network": observer.nodes["sandbox"]["endpoint_addresses"][0]["network_id"] = "other"
            if change == "replaced": observer.nodes["sandbox"]["container_created_at"] = "1970-01-01T00:01:35Z"
            if change == "no-admission": del observer.nodes["workflow"]
            if change == "docker-gap": observer.sources["docker"] = "disconnected"
            with patch.object(module.time, "time", return_value=100):
                if change in ("ambiguous-peer", "wrong-network", "replaced", "no-admission"):
                    observer.accept_model_observations(batch, "a" * 64)
                    self.assertIsNone(observer.nodes["model-request:instance:request"]["client_container_id"], change)
                else:
                    with self.assertRaises(ValueError, msg=change):
                        observer.accept_model_observations(batch, "a" * 64)

    def test_model_native_ids_are_allowlisted_ambiguous_bounded_and_used_by_real_parser(self):
        observer, _, _ = self.model_fixture()
        record = dict(kind="output", workflow_id="workflow", run_id="run", connection_id="connection", sequence=0,
                      message_json=json.dumps({"type": "stream_event", "event": {"type": "message_start", "message": {"id": "msg_response"}}}))
        envelope = dict(source="capture-v1", workflow_id="workflow", run_id="run")
        lines = [{**envelope, "offset": 0, "record": record}, {**envelope, "state": "source-ended", "capture_state": "sealed", "gap": False, "next_offset": 1}]
        with patch.object(module, "urlopen", return_value=io.BytesIO("".join(json.dumps(line) + "\n" for line in lines).encode())):
            observer.native(dict(workflow_id="workflow", agent_run_id="run", job_id="job"))
        self.assertEqual(observer.model_response_ids["msg_response"], ("workflow", "run", "connection"))
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "source-ended")
        observer.remember_model_response({**record, "connection_id": "other"})
        observer.remember_model_response(record)
        self.assertIsNone(observer.model_response_ids["msg_response"])
        observer.remember_model_response({**record, "message_json": json.dumps({"type": "tool_result", "message": {"id": "ignored"}})})
        self.assertNotIn("ignored", observer.model_response_ids)
        for index in range(260):
            observer.remember_model_response({**record, "message_json": json.dumps({"type": "assistant", "message": {"id": str(index)}})})
        self.assertEqual(len(observer.model_response_ids), 256)

    def test_model_provider_is_revalidated_after_actual_endpoint_publication(self):
        for change in ("unchanged", "replacement", "stale", "unavailable", "network", "lifetime"):
            with self.subTest(change=change):
                observer, row, batch = self.model_fixture()
                original_provider = observer.model_provider
                containers = [node for node in observer.snapshot()["nodes"] if node["kind"] in ("container", "sandbox")]
                projection = (Path(__file__).resolve().parents[1] / "src/projection.js").as_uri()

                def model_edges(now=100):
                    script = (f"import {{project}} from '{projection}';"
                              "let data=''; for await (const chunk of process.stdin) data+=chunk;"
                              f"console.log(JSON.stringify(project(JSON.parse(data),{{now:{now}}}).edges"
                              ".filter(edge=>edge.ariaLabel.startsWith('model HTTP')).map(edge=>edge.ariaLabel)));")
                    result = subprocess.run(["node", "--input-type=module", "-e", script],
                                            input=json.dumps(observer.snapshot()), text=True, capture_output=True, check=True)
                    return json.loads(result.stdout)

                def read(path):
                    if path == "/networks":
                        return [{"Id": "network", "Name": "agent-kit-project", "Labels": {}}]
                    if path == "/containers/json?all=1":
                        return [{"Id": "b" * 64 if change == "replacement" and node.get("service") == "model" else node["id"],
                                 "Labels": {"com.docker.compose.project": "project"}} for node in containers]
                    if "/top?" in path:
                        return {"Processes": []}
                    node = next(node for node in containers if path == f"/containers/{node['id']}/json"
                                or change == "replacement" and node.get("service") == "model" and path == f"/containers/{'b' * 64}/json")
                    labels = {"com.docker.compose.service": node.get("service", "")}
                    if node.get("job_id"):
                        labels["native-demo.job"] = node["job_id"]
                    return {"Name": "/" + node["id"],
                            "Created": "1970-01-01T00:01:35Z" if change == "lifetime" and node["kind"] == "sandbox" else "1970-01-01T00:00:10Z",
                            "Config": {"Labels": labels, "Image": "image"}, "State": {"Status": "running", "Running": True},
                            "NetworkSettings": {"Networks": {"agent-kit-project": {
                                "NetworkID": "other" if change == "network" and node["kind"] == "sandbox" else "network",
                                "IPAddress": node["endpoint_addresses"][0]["address"]}}}}

                refreshed = False

                def provider_spanning_refresh():
                    nonlocal refreshed
                    result = original_provider()
                    if not refreshed:
                        refreshed = True
                        with patch.object(observer, "read_docker", side_effect=read), \
                                patch.object(module.time, "sleep", side_effect=StopLoop):
                            with self.assertRaises(StopLoop):
                                observer.reconcile()
                        if change == "stale":
                            clock.return_value = 106
                        if change == "unavailable":
                            observer.sources["docker"] = "disconnected: observed failure"
                    return result

                with patch.object(module.time, "time", return_value=100) as clock:
                    observer.accept_model_observations(batch, "a" * 64)
                    before = model_edges()
                    self.assertEqual(sorted(before), ["model HTTP request accepted", "model HTTP response send"])
                    with patch.object(observer, "model_provider", side_effect=provider_spanning_refresh):
                        if change in ("replacement", "stale", "unavailable"):
                            with self.assertRaises(ValueError):
                                observer.accept_model_observations(batch, "a" * 64)
                            # The real polling caller withdraws optional metadata on acceptance failure.
                            observer.invalidate_model("current provider rejected")
                        else:
                            observer.accept_model_observations(batch, "a" * 64)
                    during = model_edges(106 if change == "stale" else 100)
                    if change == "unchanged":
                        self.assertEqual(observer.nodes["model-request:instance:request"]["client_container_id"], "sandbox")
                        self.assertEqual(during, before)
                        observer.accept_model_observations(batch, "a" * 64)
                        self.assertEqual(model_edges(), before)
                        self.assertEqual(observer.nodes["model-request:instance:request"]["request_activity_at"], 0)
                        self.assertEqual(observer.nodes["model-request:instance:request"]["response_activity_at"], 0)
                    else:
                        self.assertEqual(during, [])
                        if change in ("network", "lifetime"):
                            self.assertIsNone(observer.nodes["model-request:instance:request"]["client_container_id"])

    def test_model_duplicate_response_ids_and_poll_failure_are_metadata_only(self):
        observer, row, batch = self.model_fixture()
        batch["requests"].append({**row, "request_id": "other"})
        with patch.object(module.time, "time", return_value=100):
            observer.accept_model_observations(batch, "a" * 64)
        self.assertFalse(any(node["response_unique"] for node in observer.nodes.values() if node["kind"] == "model-request"))
        with patch.object(observer, "model_provider", side_effect=ValueError("unavailable")), patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop): observer.model_observations()
        self.assertFalse(any(node["source_available"] for node in observer.nodes.values() if node["kind"] == "model-request"))
        self.assertEqual(observer.sources["application"], "connected")
        for group in range(3):
            batch["requests"] = [{**row, "request_id": f"{group}-{index}", "response_id": f"msg_{group}-{index}",
                                  "outcome": "complete", "ended_at": 94} for index in range(128)]
            with patch.object(module.time, "time", return_value=100), patch.object(module, "urlopen", return_value=io.BytesIO(json.dumps(batch).encode())) as request, patch.object(module.time, "sleep", side_effect=StopLoop):
                with self.assertRaises(StopLoop): observer.model_observations()
            self.assertEqual(request.call_args.args[0], "http://172.20.0.2:8080/demo/model-observations")
        self.assertEqual(len(observer.model_counters), 128)
        self.assertEqual(len(observer.model_response_owners), 256)
        self.assertEqual(sum(node["kind"] == "model-request" for node in observer.nodes.values()), 256)

    def subscription_fixture(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        observer.sources["docker"] = "connected"
        observer.node("terminal", "container", "terminal", "running", service="terminal", address_observed_at=100,
                      container_created_at="1970-01-01T00:00:10Z",
                      endpoint_addresses=[{"address": "172.20.0.9", "network_id": "network"}])
        admission = {"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job",
                     "execution_status": "RUNNING", "closed": False, "created_at": 100}
        observer.sources["application"] = "connected"
        observer.node("workflow", "workflow", "job", "RUNNING", **admission)
        observer.node("console", "container", "console", "running", service="console", address_observed_at=100,
                      endpoint_addresses=[])
        row = {"subscription_id": "subscription", "job_id": "job", "workflow_id": "workflow", "run_id": "run",
               "native_source": "capture-v1", "response_open": True, "peer_host": "172.20.0.9", "peer_port": 1234,
               "direct_peer": True, "opened_at": 90, "record_generation": 0, "last_record_at": 0}
        batch = {"source": module.SUBSCRIPTION_SOURCE, "instance_id": "api", "observed_at": 100,
                 "complete": True, "subscriptions": [row]}
        return observer, admission, row, batch

    def test_subscription_membership_activity_restart_and_recovery_are_independent(self):
        observer, admission, row, batch = self.subscription_fixture()
        key = "subscription:api:subscription"
        with patch.object(module.time, "time", return_value=100):
            observer.accept_subscriptions(batch, [admission])
        self.assertEqual(observer.nodes[key]["client_container_id"], "terminal")
        self.assertEqual(observer.nodes[key]["last_activity_at"], 0)
        row.update(record_generation=1, last_record_at=101);batch["observed_at"] = 101
        with patch.object(module.time, "time", return_value=101):
            observer.accept_subscriptions(batch, [admission])
        self.assertEqual(observer.nodes[key]["last_activity_at"], 101)
        batch["observed_at"] = 102
        with patch.object(module.time, "time", return_value=102):
            observer.accept_subscriptions(batch, [admission])
        self.assertEqual(observer.nodes[key]["last_activity_at"], 101)
        observer.node("stream:workflow", "transport", "collector", "record observed", source_open=True)
        observer.invalidate_subscriptions("API read failed")
        self.assertFalse(observer.nodes[key]["source_open"])
        self.assertTrue(observer.nodes["stream:workflow"]["source_open"])
        with patch.object(module.time, "time", return_value=102):
            observer.accept_subscriptions(batch, [admission])
        self.assertEqual(observer.nodes[key]["last_activity_at"], 0)
        batch["instance_id"] = "restarted-api"
        with patch.object(module.time, "time", return_value=102):
            observer.accept_subscriptions(batch, [admission])
        self.assertFalse(observer.nodes[key]["source_open"])
        self.assertEqual(observer.nodes["subscription:restarted-api:subscription"]["last_activity_at"], 0)
        batch["subscriptions"] = []
        with patch.object(module.time, "time", return_value=102):
            observer.accept_subscriptions(batch, [admission])
        self.assertFalse(any(node.get("source_open") for node in observer.nodes.values() if node["kind"] == "subscription"))

    def test_subscription_peer_requires_unique_fresh_running_direct_endpoint(self):
        for change in ("missing", "ambiguous", "stopped", "stale", "future", "docker-gap", "forwarded", "ipv6"):
            observer, admission, row, batch = self.subscription_fixture()
            terminal = observer.nodes["terminal"]
            if change == "missing": row["peer_host"] = None
            if change == "ambiguous": observer.node("other", "container", "other", "running", address_observed_at=100, endpoint_addresses=terminal["endpoint_addresses"])
            if change == "stopped": terminal["status"] = "exited"
            if change == "stale": terminal["address_observed_at"] = 94
            if change == "future": terminal["address_observed_at"] = 101
            if change == "docker-gap": observer.sources["docker"] = "disconnected"
            if change == "forwarded": row["direct_peer"] = False
            if change == "ipv6":
                terminal["endpoint_addresses"][0]["address"] = "fd00::9"
                row["peer_host"] = "fd00:0000::9"
            with patch.object(module.time, "time", return_value=100):
                observer.accept_subscriptions(batch, [admission])
            node = observer.nodes["subscription:api:subscription"]
            self.assertTrue(node["source_open"])
            self.assertEqual(node["client_container_id"], "terminal" if change == "ipv6" else None, change)

    def test_subscription_clock_identity_and_incomplete_snapshots_fail_closed(self):
        for change in ("run", "job", "incomplete", "stale", "future", "future-activity", "duplicate"):
            observer, admission, row, batch = self.subscription_fixture()
            if change == "run": row["run_id"] = "another-run"
            if change == "job": row["job_id"] = "another-job"
            if change == "incomplete": batch["complete"] = False
            if change == "stale": batch["observed_at"] = 94
            if change == "future": batch["observed_at"] = 101
            if change == "future-activity": row.update(record_generation=1, last_record_at=101)
            if change == "duplicate": batch["subscriptions"].append(dict(row))
            with patch.object(module.time, "time", return_value=100), self.assertRaises(ValueError):
                observer.accept_subscriptions(batch, [admission])
            self.assertFalse(any(node["kind"] == "subscription" for node in observer.nodes.values()))
        observer, admission, row, batch = self.subscription_fixture()
        row.update(record_generation=1, last_record_at=90)
        with patch.object(module.time, "time", return_value=100):
            observer.accept_subscriptions(batch, [admission])
            row.update(record_generation=2, last_record_at=91)
            observer.accept_subscriptions(batch, [admission])
        self.assertEqual(observer.nodes["subscription:api:subscription"]["last_activity_at"], 0)

    def test_subscription_placement_requires_the_response_container_lifetime(self):
        for created, expected in (("1970-01-01T00:01:29Z", "terminal"),
                                  ("1970-01-01T00:01:30Z", "terminal"),
                                  ("1970-01-01T00:01:35Z", None),
                                  (None, None), ("unknown", None),
                                  ("1970-01-01T00:01:00", None)):
            with self.subTest(created=created):
                observer, admission, row, batch = self.subscription_fixture()
                observer.nodes["terminal"]["container_created_at"] = created
                with patch.object(module.time, "time", return_value=100):
                    observer.accept_subscriptions(batch, [admission])
                node = observer.nodes["subscription:api:subscription"]
                self.assertTrue(node["source_open"])
                self.assertEqual(node["client_container_id"], expected)
                self.assertEqual(self.projected_terminal_targets(observer, 100), [])

    def projected_terminal_targets(self, observer, now):
        """Exercise the actual projection on the collector's public JSON snapshot."""
        projection = (Path(__file__).resolve().parents[1] / "src/projection.js").as_uri()
        script = (f"import {{project}} from '{projection}';"
                  "let data=''; for await (const chunk of process.stdin) data+=chunk;"
                  f"const graph=project(JSON.parse(data),{{now:{now}}});"
                  "console.log(JSON.stringify(graph.edges.filter(edge=>"
                  "edge.ariaLabel==='API native response open').map(edge=>edge.target)));")
        result = subprocess.run(["node", "--input-type=module", "-e", script],
                                input=json.dumps(observer.snapshot()), text=True, capture_output=True, check=True)
        return json.loads(result.stdout)

    def test_reconciliation_keeps_fresh_peers_coherent_during_inspection(self):
        observer, model_row, model_batch = self.model_fixture()
        _, admission, row, batch = self.subscription_fixture()
        row["peer_host"] = "172.20.0.8"
        observer.node("terminal", "container", "terminal", "running", service="terminal", address_observed_at=100,
                      container_created_at="1970-01-01T00:00:10Z",
                      endpoint_addresses=[{"address": row["peer_host"], "network_id": "network"}])
        containers = [node for node in observer.snapshot()["nodes"] if node["kind"] in ("container", "sandbox")]
        paused, resume = threading.Event(), threading.Event()
        errors = []

        def read(path):
            if path == "/networks":
                return [{"Id": "network", "Name": "agent-kit-project", "Labels": {}}]
            if path == "/containers/json?all=1":
                return [{"Id": node["id"], "Labels": {"com.docker.compose.project": "project"}} for node in containers]
            if "/top?" in path:
                return {"Processes": []}
            node = next(node for node in containers if path == f"/containers/{node['id']}/json")
            if node["id"] == "terminal":
                paused.set()
                if not resume.wait(5):
                    raise AssertionError("inspection was not resumed")
            labels = {"com.docker.compose.service": node.get("service", "")}
            if node.get("job_id"):
                labels["native-demo.job"] = node["job_id"]
            return {"Name": "/" + node["id"], "Created": "1970-01-01T00:00:10Z",
                    "Config": {"Labels": labels, "Image": "image"}, "State": {"Status": "running", "Running": True},
                    "NetworkSettings": {"Networks": {"agent-kit-project": {"NetworkID": "network",
                        "IPAddress": node["endpoint_addresses"][0]["address"]}}}}

        def reconcile():
            try:
                observer.reconcile()
            except StopLoop:
                pass
            except BaseException as error:
                errors.append(error)

        def poll():
            try:
                before = observer.snapshot()
                self.assertTrue(all(node["address_observed_at"] == 100 for node in before["nodes"]
                                    if node["kind"] in ("container", "sandbox")))
                observer.accept_subscriptions(batch, [admission])
                observer.accept_model_observations(model_batch, "a" * 64)
                self.assertEqual(observer.nodes["subscription:api:subscription"]["client_container_id"], "terminal")
                self.assertEqual(observer.nodes["model-request:instance:request"]["client_container_id"], "sandbox")
                self.assertEqual(self.projected_terminal_targets(observer, 101), [])
            except BaseException as error:
                errors.append(error)

        with patch.object(observer, "read_docker", side_effect=read), \
                patch.object(module.time, "time", return_value=101), \
                patch.object(module.time, "sleep", side_effect=StopLoop):
            worker = threading.Thread(target=reconcile, daemon=True)
            worker.start()
            try:
                self.assertTrue(paused.wait(2), "actual reconciliation did not reach inspection")
                reader = threading.Thread(target=poll, daemon=True)
                reader.start()
                reader.join(2)
                self.assertFalse(reader.is_alive(), "Docker I/O held the state lock")
            finally:
                resume.set()
                worker.join(2)
            self.assertFalse(worker.is_alive())
            if errors:
                raise errors[0]
            observer.accept_subscriptions(batch, [admission])
            observer.accept_model_observations(model_batch, "a" * 64)
            self.assertEqual(self.projected_terminal_targets(observer, 101), [])
            self.assertEqual(observer.sources["docker"], "connected")
            self.assertTrue(all(node["address_observed_at"] == 101 for node in observer.snapshot()["nodes"]
                                if node["kind"] in ("container", "sandbox")))

    def test_reconciliation_failure_absence_and_expiry_withdraw_peer_placement(self):
        for failure in ("inspect", "absent", "source", "expired"):
            with self.subTest(failure=failure):
                observer, admission, row, batch = self.subscription_fixture()
                def read(path):
                    if failure == "source":
                        raise OSError("Docker unavailable")
                    if path == "/networks":
                        return []
                    if path == "/containers/json?all=1":
                        return [] if failure == "absent" else [{"Id": "terminal", "Labels": {"com.docker.compose.project": "project"}}]
                    raise OSError("inspect unavailable")
                with patch.object(module.time, "time", return_value=100), \
                        patch.object(module.time, "sleep", side_effect=StopLoop), \
                        patch.object(observer, "read_docker", side_effect=read):
                    observer.accept_subscriptions(batch, [admission])
                    if failure != "expired":
                        with self.assertRaises(StopLoop):
                            observer.reconcile()
                now = 106 if failure == "expired" else 100
                batch["observed_at"] = now
                with patch.object(module.time, "time", return_value=now):
                    observer.accept_subscriptions(batch, [admission])
                self.assertIsNone(observer.nodes["subscription:api:subscription"]["client_container_id"])
                self.assertEqual(self.projected_terminal_targets(observer, now), [])

    def test_subscription_source_failure_reconciles_full_membership_without_native_control(self):
        observer, admission, row, batch = self.subscription_fixture()
        with patch.object(module.time, "time", return_value=100):
            observer.accept_subscriptions(batch, [admission])
        observer.following.add("workflow")
        observer.admissions = [admission]
        with patch.object(module, "urlopen", side_effect=OSError("optional read failed")), \
                patch.object(module.time, "sleep", side_effect=StopLoop):
            with self.assertRaises(StopLoop):
                observer.terminal_observations()
        self.assertEqual(observer.sources["application"], "connected")
        self.assertIn("optional read failed", observer.sources["subscriptions"])
        self.assertFalse(observer.nodes["subscription:api:subscription"]["source_open"])

    def test_subscription_reconnect_history_is_bounded(self):
        observer, admission, row, batch = self.subscription_fixture()
        with patch.object(module.time, "time", return_value=100):
            for index in range(300):
                row["subscription_id"] = str(index)
                observer.accept_subscriptions(batch, [admission])
        self.assertEqual(sum(node["kind"] == "subscription" for node in observer.nodes.values()), 256)
        self.assertEqual(len(observer.subscription_generations), 1)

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

    def test_actual_top_failure_withdraws_only_its_container_and_recovers(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        tops = {"abc": {"Processes": [["10", "1", "claude"]]},
                "def": {"Processes": [["20", "1", "claude"]]}}
        labels = {"com.docker.compose.project": "project", "native-demo.job": "job"}

        def read(path):
            if path == "/networks": return []
            if path == "/containers/json?all=1":
                return [{"Id": identity, "Labels": labels} for identity in tops]
            identity = path.split("/")[2]
            if "/top?" in path:
                if isinstance(tops[identity], Exception): raise tops[identity]
                return tops[identity]
            return {"Name": "/" + identity, "Config": {"Labels": labels, "Image": "image"},
                    "State": {"Status": "running", "Running": True}, "NetworkSettings": {"Networks": {}}}

        def poll():
            with patch.object(observer, "read_docker", side_effect=read), \
                    patch.object(module.time, "sleep", side_effect=StopLoop):
                with self.assertRaises(StopLoop): observer.reconcile()

        poll()
        self.assertIs(observer.nodes["process:abc:10"]["process_available"], True)
        self.assertIs(observer.nodes["process:def:20"]["process_available"], True)
        for failure in (OSError("top unavailable"), ValueError("invalid top JSON"), http.client.IncompleteRead(b"")):
            with self.subTest(failure=type(failure).__name__):
                tops["abc"] = failure
                poll()
                self.assertIs(observer.nodes["process:abc:10"]["process_available"], False)
                self.assertIs(observer.nodes["process:def:20"]["process_available"], True)
                self.assertEqual(observer.sources["docker"], "connected")
                tops["abc"] = {"Processes": [["10", "1", "claude"]]}
                poll()
                self.assertIs(observer.nodes["process:abc:10"]["process_available"], True)
        tops["abc"] = {"Processes": [["11", "1", "claude"]]}
        poll()
        self.assertIs(observer.nodes["process:abc:10"]["process_available"], False)
        self.assertEqual(observer.nodes["process:abc:10"]["status"], "no longer observed")
        self.assertIs(observer.nodes["process:abc:11"]["process_available"], True)
        tops["abc"] = {"Processes": []}
        poll()
        self.assertIs(observer.nodes["process:abc:11"]["process_available"], False)

    def test_process_proof_is_withdrawn_on_container_or_docker_observation_loss(self):
        labels = {"com.docker.compose.project": "project", "native-demo.job": "job"}
        for failure in ("absent", "inspect", "stopped", "docker"):
            with self.subTest(failure=failure):
                observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
                observer.node("abc", "sandbox", "job", "running", container_id="abc", job_id="job")
                observer.node("process:abc:10", "process", "claude", "observed",
                              container_id="abc", job_id="job", process_available=True)
                observer.node("process:abc:9", "process", "legacy", "observed", container_id="abc")
                def read(path):
                    if failure == "docker": raise OSError("Docker unavailable")
                    if path == "/networks": return []
                    if path == "/containers/json?all=1":
                        return [] if failure == "absent" else [{"Id": "abc", "Labels": labels}]
                    if failure == "inspect": raise OSError("inspect unavailable")
                    if "/top?" in path: raise AssertionError("stopped container must not be polled")
                    return {"Name": "/job", "Config": {"Labels": labels, "Image": "image"},
                            "State": {"Status": "exited", "Running": False}, "NetworkSettings": {"Networks": {}}}
                with patch.object(observer, "read_docker", side_effect=read), \
                        patch.object(module.time, "sleep", side_effect=StopLoop):
                    with self.assertRaises(StopLoop): observer.reconcile()
                for key in ("process:abc:10", "process:abc:9"):
                    self.assertIs(observer.nodes[key]["process_available"], False)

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
        with patch.object(module.threading.Thread, "start"):
            observer.accept_sessions({"sessions": [row]})
        self.assertEqual(observer.nodes["workflow"]["label"], "Fixture")
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection", "kind": "output", "sequence": 0}
        data = io.BytesIO((json.dumps({"source": "capture-v1", "workflow_id": "workflow", "run_id": "run", "offset": 0, "record": record}) + "\n").encode())
        with patch.object(module, "urlopen", return_value=data):
            observer.native(row)
        self.assertEqual(observer.offsets[("workflow", "run")], 1)
        self.assertEqual(observer.nodes["stream:workflow"]["run_id"], "run")

    def test_native_output_activity_only_advances_for_new_validated_output(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        row = {"workflow_id": "workflow", "job_id": "job", "agent_run_id": "run"}
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection"}

        def receive(offset, kind, sequence, when, **changes):
            item = {**base, "offset": offset, "record": {**record, "kind": kind, "sequence": sequence, **changes}}
            with patch.object(module.time, "time", return_value=when), \
                    patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(item) + "\n").encode())):
                observer.native(row)

        receive(0, "input", 0, 100)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 0)
        self.assertEqual(observer.nodes["stream:workflow"]["last_record_at"], 100)
        receive(1, "output", 0, 101)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 101)
        receive(2, "input", 1, 102)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 101)
        self.assertEqual(observer.nodes["stream:workflow"]["last_record_at"], 102)
        # Reopening the source can replay an old cursor or repeat content at a new cursor.
        receive(1, "output", 0, 103)
        receive(3, "output", 0, 104)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 101)
        self.assertEqual(observer.nodes["stream:workflow"]["last_record_at"], 102)
        self.assertEqual(observer.offsets[("workflow", "run")], 4)
        receive(5, "output", 1, 105)  # Cursor gap is not accepted output.
        receive(4, "output", 1, 106, run_id="foreign")
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 101)
        receive(4, "output", 1, 107)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 107)
        self.assertEqual(observer.nodes["stream:workflow"]["last_record_at"], 107)
        self.assertEqual(sum(event["action"] == "output" for event in observer.events), 2)
        # Reusing the workflow's node for a replacement run cannot inherit activity.
        row["agent_run_id"] = base["run_id"] = record["run_id"] = "replacement"
        receive(0, "input", 0, 108)
        self.assertEqual(observer.nodes["stream:workflow"]["last_output_at"], 0)
        self.assertEqual(observer.nodes["stream:workflow"]["last_record_at"], 108)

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
        with patch.object(module.threading.Thread, "start") as start:
            observer.accept_sessions({"sessions": [row]})
        start.assert_called_once()
        terminal = {"source": "capture-v1", "state": "source-ended", "workflow_id": "workflow", "run_id": "run", "capture_state": "sealed", "gap": False, "next_offset": 1}
        with patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(terminal) + "\n").encode())) as opened:
            observer.native(row)
        self.assertIn("source=capture-v1&from_offset=1", opened.call_args.args[0])
        self.assertEqual(observer.nodes["stream:workflow"]["status"], "source-ended")
        self.assertEqual(observer.nodes["stream:workflow"]["job_id"], "job")
        with patch.object(module.threading.Thread, "start") as start:
            observer.accept_sessions({"sessions": [row]})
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

    def test_history_workflow_task_metadata_is_bounded_before_cursor_commit(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        source = module.HistoryCursor("workflow", "run", "agent", "job")
        fact = {**self.history_fact(1), "primitive": "WorkflowTask", "phase": "completed",
                "event_type": "workflow_task_completed_event_attributes", "task_queue": "agent-kit-python",
                "scheduled_task_queue": "sticky", "scheduled_event_id": 2, "started_event_id": 3, "worker_identity": "worker"}
        for change in ({"worker_identity": "x"*257}, {"scheduled_task_queue": 3}, {"started_event_id": -1}, {"started_event_id": True}):
            with self.assertRaises(ValueError):
                observer.accept_history(source, self.history_batch(source, [{**fact, **change}], 1))
            self.assertEqual(source.cursor, 0)
        observer.accept_history(source, self.history_batch(source, [fact], 1))
        self.assertEqual(observer.primitive_events[-1]["worker_identity"], "worker")
        self.assertEqual(observer.primitive_events[-1]["received_at"], 0)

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

    def test_unknown_availability_does_not_poison_later_proven_gap_free_seal(self):
        observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
        base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
        row = {"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job", "closed": True, "execution_status": "COMPLETED"}
        observer.node("workflow", "workflow", "admitted", "COMPLETED")
        record = {"workflow_id": "workflow", "run_id": "run", "connection_id": "connection", "kind": "output", "sequence": 1}
        rows = [{**base, "state": "capture-status", "capture_state": "unknown", "gap": True, "mirror_state": "caught-up", "next_offset": 0},
                {**base, "offset": 0, "record": record},
                {**base, "state": "capture-status", "capture_state": "open", "gap": False, "mirror_state": "disabled", "next_offset": 1},
                {**base, "state": "capture-status", "capture_state": "sealed", "gap": False, "mirror_state": "disabled", "next_offset": 1},
                {**base, "state": "source-ended", "capture_state": "sealed", "gap": False, "mirror_state": "disabled", "next_offset": 1}]
        with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows)) + "\n").encode())):
            observer.native(row)
        stream = observer.nodes["stream:workflow"]
        self.assertEqual(stream["status"], "source-ended")
        self.assertFalse(stream["source_open"])
        self.assertFalse(stream["gap"])
        self.assertFalse(stream["proven_gap"])
        self.assertEqual(observer.offsets[("workflow", "run")], 1)
        with patch.object(module.threading.Thread, "start") as start:
            observer.accept_sessions({"sessions": [row]})
        start.assert_not_called()

    def test_proven_gap_stays_sticky_through_unknown_status_and_reconnect(self):
        for capture_state in ("open", "incomplete", "sealed"):
            observer = module.Observer("project", "http://127.0.0.1", "/unused", None)
            base = {"source": "capture-v1", "workflow_id": "workflow", "run_id": "run"}
            row = {"workflow_id": "workflow", "agent_run_id": "run", "job_id": "job"}
            first = {**base, "state": "capture-status", "capture_state": capture_state, "gap": True, "mirror_state": "disabled"}
            with patch.object(module, "urlopen", return_value=io.BytesIO((json.dumps(first) + "\n").encode())):
                observer.native(row)
            self.assertTrue(observer.nodes["stream:workflow"]["proven_gap"])
            rows = [{**base, "state": "capture-status", "capture_state": "unknown", "gap": True, "mirror_state": "pending"},
                    {**base, "state": "capture-status", "capture_state": "sealed", "gap": False, "mirror_state": "disabled"},
                    {**base, "state": "source-ended", "capture_state": "sealed", "gap": False, "next_offset": 0}]
            with patch.object(module, "urlopen", return_value=io.BytesIO(("\n".join(map(json.dumps, rows)) + "\n").encode())):
                observer.native(row)
            stream = observer.nodes["stream:workflow"]
            self.assertEqual(stream["status"], "disconnected")
            self.assertIn("gap-free seal", stream["error"])
            self.assertTrue(stream["gap"])
            self.assertTrue(stream["proven_gap"])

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
