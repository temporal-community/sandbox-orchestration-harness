"""Provider-independent wire identities for the two admitted package forms."""

from dataclasses import dataclass, fields
import json
import re
from typing import ClassVar, Literal, Self, TypedDict
import uuid

@dataclass(frozen=True)
class Binding:
    """Identify the exact resource and immutable package admitted by its owner."""

    extra_digests: ClassVar[tuple[str, ...]] = ()

    container_id: str
    job_id: str
    queue: str
    configuration_digest: str
    image_id: str
    package_sha256: str

    @classmethod
    def decode(cls, raw: str) -> Self:
        """Refuse unknown fields, invalid IDs and non-string external values."""
        value = json.loads(raw)
        if not isinstance(value, dict) or set(value) != {field.name for field in fields(cls)}:
            raise ValueError("runtime binding has the wrong fields")
        if not all(isinstance(item, str) and item for item in value.values()):
            raise ValueError("runtime binding values must be nonempty strings")
        result = cls(**value)
        for item in (getattr(result, name) for name in ("container_id", "configuration_digest", "package_sha256", *cls.extra_digests)):
            if re.fullmatch(r"[a-f0-9]{64}", item) is None:
                raise ValueError("runtime binding contains an invalid digest")
        if str(uuid.UUID(result.job_id)) != result.job_id or re.fullmatch(r"sha256:[a-f0-9]{64}", result.image_id) is None:
            raise ValueError("runtime binding contains an invalid job or image")
        return result



@dataclass(frozen=True)
class JobBinding(Binding):
    """Add the caller package and original input identity."""

    extra_digests: ClassVar[tuple[str, ...]] = ("job_package_sha256", "input_sha256")
    job_package_sha256: str
    input_sha256: str


ControlOperation = Literal["identity", "status", "launch", "stop-and-observe"]


class Artifact(TypedDict):
    """Describe a declared regular output without carrying its bytes."""

    path: str
    sha256: str
    bytes: int


@dataclass(frozen=True)
class ProcessStop:
    """Record native process absence separately from compute deletion."""

    binding: Binding
    launch_id: str


@dataclass(frozen=True)
class Identity:
    """Assign one admitted compute binding to the guest owner."""

    binding: Binding


@dataclass(frozen=True)
class Launch:
    """Attach a unique native launch to its admitted resource."""

    binding: Binding
    launch_id: str
    args: list[str]


@dataclass(frozen=True)
class Status:
    """Read native state without changing process or compute lifetime."""


@dataclass(frozen=True)
class Stop:
    """Stop the selected launch; None selects the owner's current launch."""

    expected_launch_id: str | None = None


ControlRequest = Identity | Launch | Status | Stop


class GuardObservation(TypedDict):
    """Expose validated native state after exact binding admission."""

    launch_id: str
    processes: list[int]
    exit_code: int | None
