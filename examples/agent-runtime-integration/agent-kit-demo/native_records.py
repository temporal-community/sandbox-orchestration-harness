"""Original native observations shared by the worker and passive archive."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class NativeRecord:
    """Preserve native JSON strings and immutable connection observation identity."""

    kind: Literal["input", "output"]
    workflow_id: str
    run_id: str
    connection_id: str
    sequence: int
    query_context_json: str
    message_json: str

    def __post_init__(self) -> None:
        """Reject invalid identity, sequence and JSON string field types at construction."""
        if self.kind not in ("input", "output"):
            raise ValueError("invalid native record kind")
        if type(self.sequence) is not int or self.sequence < 1:
            raise ValueError("invalid native record sequence")
        for value in (self.workflow_id, self.run_id, self.connection_id):
            if not isinstance(value, str) or not value or len(value) > 1024:
                raise ValueError("invalid native record identity")
        if not isinstance(self.query_context_json, str) or not isinstance(self.message_json, str):
            raise ValueError("native JSON content must be a string")
