"""Prove durable ingress and exact-run replay at the actual ASGI boundary."""
import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from native_archive import CaptureStore
from native_capture import PendingOutbox
from native_records import NativeRecord
from terminal.api import BODY_BYTES, create_app


class TerminalAPITests(unittest.IsolatedAsyncioTestCase):
    """Exercise bounded HTTP envelopes without Temporal or Docker services."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "archive.jsonl"
        self.store = CaptureStore(self.path)
        self.record = NativeRecord("output", "w", "r", "c", 1, "null", '{"type":"system","subtype":"init"}')
        self.app = create_app(self.store, deployment_id="d", admission=self.admission)

    def admission(self, workflow, run):
        if workflow != "w" or run not in (None, "r"):
            raise ValueError("wrong admission")
        return {"job_id": "j", "workflow_id": "w", "run_id": "r"}

    async def call(self, path, value=None, *, query="", fail_body=False):
        body = b"" if value is None else json.dumps(value).encode()
        events = []
        delivered = False

        async def receive():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": body, "more_body": False}
            await asyncio.Future()

        async def send(event):
            if fail_body and event["type"] == "http.response.body":
                raise OSError("viewer closed")
            events.append(event)

        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1", "method": "GET" if value is None else "POST", "scheme": "http",
            "path": path, "raw_path": path.encode(), "query_string": query.encode(),
            "headers": [(b"content-length", str(len(body)).encode()), (b"content-type", b"application/json")],
            "client": ("172.23.0.4", 4567), "server": ("terminal", 8002)}
        await asyncio.wait_for(self.app(scope, receive, send), timeout=5)
        status = next(event["status"] for event in events if event["type"] == "http.response.start")
        payload = b"".join(event.get("body", b"") for event in events)
        return status, payload

    def envelope(self, **fields):
        return {"type": "record", "record": asdict(self.record), "deployment_id": "d", "envelope_id": "record-1", **fields}

    async def post_record(self):
        status, body = await self.call("/ingest", self.envelope())
        self.assertEqual(status, 200)
        return json.loads(body)

    async def test_real_pending_outbox_envelopes_preserve_integer_ack_identity(self):
        outbox = PendingOutbox(Path(self.temp.name) / "pending.jsonl", "d")
        outbox.add({"type": "record", "record": asdict(self.record), "mirror_state": "disabled"})
        record = outbox.entries[0]
        self.assertIs(type(record["envelope_id"]), int)
        status, body = await self.call("/ingest", record)
        ack = json.loads(body)
        self.assertEqual(status, 200)
        self.assertIs(type(ack["envelope_id"]), int)
        self.assertEqual(ack["envelope_id"], record["envelope_id"])
        outbox.add({"type": "checkpoint", "workflow_id": "w", "run_id": "r", "complete": True,
                    "expected_records": 1, "mirror_state": "disabled"})
        checkpoint = outbox.entries[1]
        status, body = await self.call("/ingest", checkpoint)
        ack = json.loads(body)
        self.assertEqual(status, 200)
        self.assertIs(type(ack["envelope_id"]), int)
        self.assertEqual(ack["envelope_id"], checkpoint["envelope_id"])
        for invalid in (True, False, -1, 1.5, None, "", "x" * 1025):
            with self.subTest(invalid=invalid):
                status, _ = await self.call("/ingest", self.envelope(envelope_id=invalid))
                self.assertEqual(status, 400)

    async def test_lost_ack_retry_keeps_offset_conflict_and_exact_run_rejected(self):
        first = await self.post_record()
        self.assertEqual(await self.post_record(), first)
        self.assertEqual(first["offset"], 0)
        self.assertEqual(first["envelope_id"], "record-1")
        self.assertEqual(first["deployment_id"], "d")
        self.assertTrue(first["source_id"])
        conflict = self.envelope(record={**asdict(self.record), "message_json": "different"})
        self.assertEqual((await self.call("/ingest", conflict))[0], 409)
        self.assertEqual((await self.call("/ingest", self.envelope(deployment_id="other")))[0], 409)
        self.assertEqual((await self.call("/ingest", self.envelope(record={**asdict(self.record), "run_id": "wrong"})))[0], 409)
        self.assertEqual(self.store.status("w", "r")["next_offset"], 1)

    async def test_body_bound_and_archive_failure_are_explicit(self):
        self.assertEqual((await self.call("/ingest", {"padding": "x" * BODY_BYTES}))[0], 413)
        with patch.object(self.store, "append", side_effect=OSError("full")):
            self.assertEqual((await self.call("/ingest", self.envelope()))[0], 507)
        self.assertEqual((await self.call("/health"))[0], 200)

    async def test_checkpoint_replay_recreation_and_payload_free_peer_metadata(self):
        await self.post_record()
        status, body = await self.call("/ingest", {"type": "checkpoint", "workflow_id": "w", "run_id": "r",
            "complete": True, "expected_records": 1, "deployment_id": "d", "envelope_id": "seal-1"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["expected_records"], 1)
        self.app = create_app(CaptureStore(self.path), deployment_id="d", admission=self.admission)
        status, body = await self.call("/demo/native/w", query="source=capture-v1&run_id=r&from_offset=0")
        rows = [json.loads(line) for line in body.splitlines()]
        self.assertEqual(status, 200)
        self.assertEqual(rows[1]["record"], asdict(self.record))
        self.assertEqual(rows[-1]["state"], "source-ended")
        self.assertEqual((await self.call("/demo/native/w", query="run_id=wrong"))[0], 409)
        self.assertEqual((await self.call("/demo/native/w", query="run_id=r&from_offset=2"))[0], 409)
        self.assertEqual((await self.call("/demo/native/w", query="run_id=r&source_id=wrong"))[0], 409)
        self.assertEqual((await self.call("/demo/native/w", query="run_id=r&from_offset=1"))[0], 409)
        _, resumed = await self.call("/demo/native/w", query="run_id=r&from_offset=1&source_id=" + rows[0]["source_id"])
        self.assertNotIn(b'"record"', resumed)
        self.assertEqual(json.loads(resumed.splitlines()[-1])["state"], "source-ended")

    async def test_viewer_disconnect_keeps_ingress_alive_and_reports_real_post_peer(self):
        await self.post_record()
        with self.assertRaises(Exception):
            await self.call("/demo/native/w", query="run_id=r", fail_body=True)
        status, body = await self.call("/demo/native-subscriptions")
        metadata = json.loads(body)
        self.assertEqual(status, 200)
        self.assertEqual(metadata["subscriptions"], [])
        self.assertEqual(metadata["ingress"][0]["peer_host"], "172.23.0.4")
        self.assertEqual(metadata["ingress"][0]["accepted_records"], 1)
        self.assertFalse(metadata["ingress"][0]["open"])
        self.assertNotIn("message_json", body.decode())
        self.assertNotIn("query_context_json", body.decode())
        await self.post_record()
        self.assertEqual((await self.call("/health"))[0], 200)

    async def test_incomplete_checkpoint_never_claims_complete(self):
        await self.post_record()
        await self.call("/ingest", {"type": "checkpoint", "workflow_id": "w", "run_id": "r",
            "complete": True, "expected_records": 2, "deployment_id": "d", "envelope_id": "seal-2"})
        _, body = await self.call("/demo/native/w", query="run_id=r")
        self.assertEqual(json.loads(body.splitlines()[-1])["state"], "incomplete")

    async def test_expired_archive_tombstone_ends_incomplete_without_waiting_for_removed_records(self):
        await self.post_record()
        expired = {**self.store.status("w", "r"), "capture_state": "incomplete", "gap": True, "expired": True}
        with patch.object(self.store, "status", return_value=expired), patch.object(self.store, "rows", return_value=[]):
            _, body = await self.call("/demo/native/w", query="run_id=r")
        self.assertEqual(json.loads(body.splitlines()[-1])["state"], "incomplete")

    async def test_append_and_seal_after_page_are_drained_before_eof(self):
        for initial_count in (0, 1, 127, 128):
            with self.subTest(initial_count=initial_count):
                path = Path(self.temp.name) / f"race-{initial_count}.jsonl"
                self.store = CaptureStore(path)
                for index in range(initial_count):
                    self.store.append(NativeRecord("output", "w", "r", "c", index + 1, "null", "{}"))
                original = self.store.rows
                appended = False

                def page(*args, **kwargs):
                    nonlocal appended
                    rows = original(*args, **kwargs)
                    if not appended:
                        appended = True
                        self.store.append(NativeRecord("output", "w", "r", "c", initial_count + 1, "null", "{}"))
                        self.store.finish("w", "r", complete=True, expected_records=initial_count + 1)
                    return rows

                self.app = create_app(self.store, deployment_id="d", admission=self.admission)
                with patch.object(self.store, "rows", side_effect=page):
                    _, body = await self.call("/demo/native/w", query="run_id=r")
                rows = [json.loads(line) for line in body.splitlines()]
                self.assertEqual([row["offset"] for row in rows if "record" in row], list(range(initial_count + 1)))
                self.assertEqual(rows[-1]["state"], "source-ended")
