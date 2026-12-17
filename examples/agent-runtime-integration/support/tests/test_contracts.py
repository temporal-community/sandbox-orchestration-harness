"""Read the common Go/Python values and exercise external refusal boundaries."""

import base64
from dataclasses import asdict
import json
from pathlib import Path
import unittest

from native_runtime_support.contracts import Binding, JobBinding, Identity, Launch, Status, Stop
from native_runtime_support.docker import encoded, stopped


class ContractTests(unittest.TestCase):
    """Keep common serialization and distinct process observations explicit."""

    def setUp(self) -> None:
        """Load the fixture also consumed by the Go suite."""
        self.values = json.loads((Path(__file__).resolve().parents[1] / "testdata/wire.json").read_text())
        self.binding = Binding.decode(json.dumps(self.values["binding"]))

    def test_flat_wire_values_and_typed_operations(self) -> None:
        """Preserve the fixed and prepared caller binding shapes."""
        self.assertEqual(asdict(self.binding), self.values["binding"])
        job = JobBinding.decode(json.dumps(self.values["job_binding"]))
        self.assertEqual(asdict(job), self.values["job_binding"])
        for request, op in ((Identity(self.binding), "identity"), (Launch(job, "launch", []), "launch"),
                            (Status(), "status"), (Stop("launch"), "stop-and-observe")):
            self.assertEqual(json.loads(base64.b64decode(encoded(request)))["op"], op)
        with self.assertRaisesRegex(ValueError, "wrong fields"):
            Binding.decode(json.dumps(self.values["job_binding"]))
        with self.assertRaisesRegex(ValueError, "wrong fields"):
            JobBinding.decode(json.dumps(self.values["binding"]))

    def test_identity_and_native_stop_refusals(self) -> None:
        """Reject invalid external values and stale or unproved native stop."""
        for key in self.values["binding"]:
            for value in (None, ""):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    Binding.decode(json.dumps({**self.values["binding"], key: value}))
        with self.assertRaisesRegex(ValueError, "invalid digest"):
            Binding.decode(json.dumps({**self.values["binding"], "container_id": "invalid"}))
        with self.assertRaisesRegex(ValueError, "unsupported"):
            encoded("unsupported")  # type: ignore[arg-type]
        for observation in ({}, {"launch_id": "stale", "processes": []},
                            {"launch_id": "launch", "processes": [1]},
                            {"launch_id": "launch", "processes": None}):
            with self.assertRaisesRegex(RuntimeError, "stop is unproved"):
                stopped(self.binding, "launch", observation)
        self.assertEqual(stopped(self.binding, "launch", {"launch_id": "launch", "processes": []}).binding, self.binding)
