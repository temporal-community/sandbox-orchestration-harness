"""Check the public versioned HTTP replay boundary and terminal proof."""

import asyncio
import base64
from dataclasses import asdict, replace
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
import unittest

from temporalio.client import WorkflowExecutionStatus
from temporalio.api.common.v1 import Payload
from temporalio.contrib.workflow_streams import PublishInput
from temporalio.converter import DataConverter

from native_capture import CaptureService, CaptureStore, capture_path
from native_observer import NativeRecord
from test_browser_readiness import BrowserReadinessTests

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
from claude_terminal.transcript import Transcript


class RequiredMirrorDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_overlapping_sdk_publications_replay_as_one_legacy_observation(self):
        """Independent publishers may acknowledge the same committed observation."""
        with tempfile.TemporaryDirectory() as directory:
            service = CaptureService(Path(directory) / "capture", "required")
            handle = Mock()
            handle.id = "workflow"
            handle.describe = AsyncMock(return_value=SimpleNamespace(status=WorkflowExecutionStatus.RUNNING))
            publications: list[PublishInput] = []
            both = asyncio.Event()

            async def signal(name, batch):
                publications.append(batch)
                if len(publications) == 1:
                    await both.wait()
                else:
                    both.set()

            handle.signal = AsyncMock(side_effect=signal)
            client = Mock()
            client.get_workflow_handle.return_value = handle
            client.data_converter = DataConverter.default
            message = {"type": "assistant", "message": {"id": "message-1",
                       "content": [{"type": "text", "text": "same text"}]}}
            original = NativeRecord("output", "workflow", "run", "connection", 1,
                                    "null", json.dumps(message))
            service.start(client)
            try:
                await service.capture(original)
                await asyncio.wait_for(both.wait(), 2)
            finally:
                await service.close()
            self.assertEqual(len(publications), 2)
            self.assertEqual(len({batch.publisher_id for batch in publications}), 2)
            self.assertEqual(len(service.store.rows("workflow", "run", 0)), 1)
            self.assertEqual(service.store.status("workflow", "run")["mirror_state"], "caught-up")

            rows = []
            for offset, batch in zip((17, 19), publications):
                self.assertEqual(len(batch.items), 1)
                # PublishEntry documents base64(Payload.SerializeToString()).
                # Decode the real SDK-produced wire bytes, without substituting a record.
                payload = Payload.FromString(base64.b64decode(batch.items[0].data))
                decoded = DataConverter.default.payload_converter.from_payloads([payload], [NativeRecord])[0]
                self.assertEqual(decoded, original)
                rows.append({"offset": offset, "record": asdict(decoded)})
            live = Transcript()
            for row in rows:
                live.accept(row)
            self.assertEqual(list(live.records), [17, 19])
            self.assertEqual(len(live.blocks), 1)
            self.assertEqual(json.loads(live.protocol_json()), rows)

            saved = Path(directory) / "legacy.jsonl"
            saved.write_bytes(b"".join((json.dumps(row) + "\n").encode() for row in rows))
            replay = Transcript()
            with saved.open("rb") as stream:
                for line in stream:
                    replay.accept(json.loads(line))
            self.assertEqual(replay.records, live.records)
            self.assertEqual(max(replay.records) + 1, 20)
            message["message"]["id"] = "message-2"
            distinct = replace(original, sequence=2, message_json=json.dumps(message))
            replay.accept({"offset": 23, "record": asdict(distinct)})
            self.assertEqual(list(replay.records), [17, 19, 23])
            self.assertEqual(len(replay.blocks), 2)
            self.assertEqual(max(replay.records) + 1, 24)
            with self.assertRaisesRegex(ValueError, "conflicting native observation replay"):
                replay.accept({"offset": 25, "record": asdict(replace(original, message_json='{"type":"future"}'))})
            with self.assertRaisesRegex(ValueError, "native observation sequence is incomplete"):
                replay.accept({"offset": 26, "record": asdict(replace(distinct, sequence=4))})
            self.assertEqual(list(replay.records), [17, 19, 23])


class NativeDeliveryTests(unittest.TestCase):
    setUp = BrowserReadinessTests.setUp

    def rows(self, offset=0, source="capture-v1"):
        response = self.client.get("/demo/native/" + self.child,
                                   params={"source": source, "from_offset": offset})
        self.assertEqual(response.status_code, 200)
        return [json.loads(line) for line in response.text.splitlines()]

    def test_sealed_exact_run_replay_and_resume(self):
        store = CaptureStore(capture_path())
        value = NativeRecord("output", self.child, "child-run", "connection", 1, "null", '{"type":"future"}')
        store.append(value)
        store.append(replace(value, sequence=2))
        store.finish(self.child, "child-run", True)
        rows = self.rows(1)
        self.assertEqual([row["offset"] for row in rows if "record" in row], [1])
        self.assertEqual(rows[-1]["state"], "source-ended")
        self.assertEqual(rows[-1]["mirror_state"], "pending")
        self.assertTrue(all(row["source"] == "capture-v1" and row["run_id"] == "child-run" for row in rows))
        self.assertEqual(self.rows(3)[-1]["state"], "incomplete")

    def test_closed_unsealed_missing_disabled_and_storage_failure_are_incomplete(self):
        self.description.status = WorkflowExecutionStatus.COMPLETED
        self.assertEqual(self.rows()[-1]["state"], "incomplete")
        store = CaptureStore(capture_path())
        self.assertEqual(self.rows()[-1]["capture_state"], "unknown")
        with patch.dict("os.environ", {"AGENT_KIT_NATIVE_TELEMETRY_POLICY": "disabled"}):
            self.assertEqual(self.rows()[-1]["capture_state"], "disabled")
            self.assertEqual(self.rows()[-1]["mirror_state"], "disabled")
        with patch.object(CaptureStore, "rows", side_effect=OSError("storage failed")):
            self.assertEqual(self.rows()[-1]["state"], "incomplete")

    def test_unknown_source_rejected(self):
        response = self.client.get("/demo/native/" + self.child, params={"source": "wrong"})
        self.assertEqual(response.status_code, 400)

    def mirrored_source(self, count, *, first_offset=0):
        stream = Mock()
        async def subscribed(*args, **kwargs):
            for index in range(count):
                yield SimpleNamespace(offset=first_offset + index * 2,
                    data=NativeRecord("output", self.child, "child-run", "connection", index + 1, "null", '{"type":"future"}'))
        stream.subscribe.side_effect = subscribed
        return stream

    def test_legacy_187_mirror_rows_cannot_complete_203_canonical_rows(self):
        self.description.status = WorkflowExecutionStatus.COMPLETED
        store = CaptureStore(capture_path())
        for sequence in range(1, 204):
            store.append(NativeRecord("output", self.child, "child-run", "connection", sequence, "null", '{"type":"future"}'))
        store.finish(self.child, "child-run", True)
        for offset in range(203):
            store.mirrored(self.child, "child-run", offset, "accepted" if offset < 187 else "undeliverable")
        stream = self.mirrored_source(187)
        with patch("console.WorkflowStreamClient", return_value=stream):
            response = self.client.get("/demo/native/" + self.child, params={"from_offset": 0})
        rows = [json.loads(line) for line in response.text.splitlines()]
        self.assertEqual(len([row for row in rows if "record" in row]), 187)
        self.assertEqual(rows[-1]["state"], "incomplete")
        self.assertIn("source=capture-v1", rows[-1]["error"])
        self.assertEqual(rows[1]["offset"], 2)
        self.assertNotIn("source", rows[0])
        stream.subscribe.assert_called_once_with("native_claude_records_v1", from_offset=0, result_type=NativeRecord)

    def test_legacy_caught_up_sealed_mirror_preserves_global_resume(self):
        store = CaptureStore(capture_path())
        for sequence in (1, 2):
            store.append(NativeRecord("output", self.child, "child-run", "connection", sequence, "null", '{"type":"future"}'))
            store.mirrored(self.child, "child-run", sequence - 1, "accepted")
        store.finish(self.child, "child-run", True)
        stream = self.mirrored_source(2, first_offset=17)
        with patch("console.WorkflowStreamClient", return_value=stream):
            rows = self.rows(17, "workflow-stream-v1")
        self.assertEqual([row["offset"] for row in rows if "record" in row], [17, 19])
        self.assertEqual(rows[-1]["state"], "source-ended")
        stream.subscribe.assert_called_once_with("native_claude_records_v1", from_offset=17, result_type=NativeRecord)

    def test_legacy_missing_unknown_pending_gap_and_unavailable_capture_are_incomplete(self):
        with patch("console.WorkflowStreamClient", return_value=self.mirrored_source(0)):
            self.assertEqual(self.rows(0, "workflow-stream-v1")[-1]["state"], "incomplete")
        store = CaptureStore(capture_path())
        status = store.status(self.child, "child-run")
        variants = (status,
                    {**status, "capture_state": "sealed", "gap": False, "mirror_state": "pending"},
                    {**status, "capture_state": "sealed", "gap": False, "mirror_state": "disabled"},
                    {**status, "capture_state": "sealed", "gap": True, "mirror_state": "caught-up"})
        for value in variants:
            with self.subTest(status=value), patch("console.WorkflowStreamClient", return_value=self.mirrored_source(0)), patch.object(CaptureStore, "status", return_value=value):
                self.assertEqual(self.rows(0, "workflow-stream-v1")[-1]["state"], "incomplete")
        with patch("console.WorkflowStreamClient", return_value=self.mirrored_source(0)), patch.object(CaptureStore, "status", side_effect=OSError("capture unavailable")):
            self.assertEqual(self.rows(0, "workflow-stream-v1")[-1]["state"], "incomplete")

    def test_concurrent_append_and_seal_drains_final_tail_before_actual_consumer_end(self):
        for initial_count in (0, 1, 127, 128):
            for execution_status in (WorkflowExecutionStatus.RUNNING, WorkflowExecutionStatus.COMPLETED):
                with self.subTest(initial_count=initial_count, execution_status=execution_status):
                    capture_path().unlink(missing_ok=True)
                    store = CaptureStore(capture_path())
                    self.description.status = execution_status
                    value = NativeRecord("output", self.child, "child-run", "connection", 1, "null", '{"type":"future"}')
                    for sequence in range(1, initial_count + 1):
                        store.append(replace(value, sequence=sequence), mirror="disabled")
                    original_rows = CaptureStore.rows
                    fired = False
                    def append_and_seal_after_read(current_store, workflow, run, offset):
                        nonlocal fired
                        rows = original_rows(current_store, workflow, run, offset)
                        if not fired:
                            fired = True
                            store.append(replace(value, sequence=initial_count + 1), mirror="disabled")
                            store.finish(self.child, "child-run", True)
                        return rows
                    with patch.object(CaptureStore, "rows", append_and_seal_after_read):
                        rows = self.rows()
                    records = [row for row in rows if "record" in row]
                    self.assertEqual([row["offset"] for row in records], list(range(initial_count + 1)))
                    self.assertEqual(rows[-1]["next_offset"], initial_count + 1)
                    self.assertEqual(rows[-1]["state"], "source-ended")
                    self.assertEqual(rows[-1]["mirror_state"], "disabled")
                    transcript = Transcript()
                    for row in rows:
                        transcript.accept(row)
                    self.assertEqual(len(transcript.records), initial_count + 1)
                    self.assertTrue(transcript.source_ended)
                    self.assertEqual(transcript.errors, [])
