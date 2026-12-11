"""Exercise the shared static contract without a native SDK dependency."""

from native_runtime_support.contracts import Binding, JobBinding, Identity, Launch, Status, Stop, Artifact, ProcessStop
from native_runtime_support.docker import encoded

binding = Binding("a" * 64, "00000000-0000-4000-8000-000000000000", "q", "b" * 64, "sha256:" + "c" * 64, "d" * 64)
job = JobBinding(binding.container_id, binding.job_id, binding.queue, binding.configuration_digest, binding.image_id, binding.package_sha256, "e" * 64, "f" * 64)
artifact: Artifact = {"path": "result.json", "sha256": "a" * 64, "bytes": 42}
stop = ProcessStop(binding, "launch")
encoded(Identity(binding))
encoded(Launch(job, "launch", []))
encoded(Status())
encoded(Stop("launch"))
