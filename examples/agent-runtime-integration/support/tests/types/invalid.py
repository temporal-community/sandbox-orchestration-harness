"""These four diagnostics are the intended negative static contract."""

from native_runtime_support.contracts import Artifact, Binding, JobBinding, ProcessStop
from native_runtime_support.docker import encoded

binding = Binding("a", "b", "c", "d", "e", "f")
job: JobBinding = binding
artifact: Artifact = {"path": "result.json", "sha256": "a", "bytes": "invalid"}
stop = ProcessStop(artifact, "launch")
encoded("delete-compute")
