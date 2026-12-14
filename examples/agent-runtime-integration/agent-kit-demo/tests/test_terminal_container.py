"""Check the passive viewer's capture protocol without display dependencies."""

import json
from pathlib import Path
import sys
import unittest

SUPPORT = Path(__file__).resolve().parents[2] / "support"
sys.path.insert(0, str(SUPPORT))
from claude_terminal.transcript import Transcript


class CaptureSourceTests(unittest.TestCase):
    """Keep committed capture cursors separate from legacy stream offsets."""

    def row(self, offset=0, sequence=1, text="hello"):
        return {"source": "capture-v1", "offset": offset, "workflow_id": "w", "run_id": "r",
                "record": {"workflow_id": "w", "run_id": "r", "connection_id": "c", "kind": "output", "sequence": sequence,
                           "message_json": json.dumps({"type": "assistant", "message": {"id": str(sequence), "content": [{"type": "text", "text": text}]}})}}

    def status(self, **changes):
        return {"source": "capture-v1", "workflow_id": "w", "run_id": "r", "state": "capture-status",
                "capture_state": "open", "mirror_state": "caught-up", "gap": False, **changes}

    def test_capture_deduplicates_stable_identity_and_retains_commit_cursor(self):
        transcript = Transcript()
        transcript.accept(self.status())
        transcript.accept(self.row())
        transcript.accept(self.row(offset=1))
        transcript.accept(self.row(offset=2, sequence=2))
        self.assertEqual(len(transcript.blocks), 2)
        self.assertEqual(max(transcript.records), 2)
        self.assertFalse(transcript.source_ended)
        transcript.accept(self.status(state="source-ended", capture_state="sealed", next_offset=3))
        self.assertTrue(transcript.source_ended)
        self.assertIn("capture-status", transcript.protocol_json())

    def test_capture_rejects_gaps_conflicts_source_mixing_and_false_seals(self):
        for bad in (self.row(offset=2, sequence=2), self.row(offset=1, text="conflict"),
                    {**self.row(offset=1, sequence=2), "run_id": "other"},
                    {key: value for key, value in self.row(offset=1, sequence=2).items() if key != "source"},
                    self.status(state="source-ended")):
            with self.subTest(bad=bad):
                transcript = Transcript()
                transcript.accept(self.row())
                with self.assertRaises(ValueError):
                    transcript.accept(bad)

    def test_gap_and_unknown_tail_never_report_complete(self):
        transcript = Transcript()
        transcript.accept(self.status(capture_state="unknown", gap=True))
        self.assertTrue(transcript.errors)
        self.assertFalse(transcript.source_ended)
        transcript.accept(self.status(state="incomplete", capture_state="incomplete", gap=True))
        self.assertFalse(transcript.source_ended)


if __name__ == "__main__":
    unittest.main()
