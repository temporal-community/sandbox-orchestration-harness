"""Reconstruct native blocks by source identity and retain every protocol record."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from typing import Any


@dataclass
class Block:
    """Hold one native content block and its associated original tool result."""

    kind: str
    value: dict[str, Any]
    session: str
    parent: str
    result: dict[str, Any] | None = None
    final: bool = False
    interrupted: bool = False


@dataclass
class Transcript:
    """Preserve source records and ordered native content, failing on replay conflicts.

    Sequence validation applies per publication connection. Global topic offsets
    can skip stock Agent Kit events. Native UUIDs remove repeated observations;
    text equality never establishes identity. Unknown blocks remain inspectable.
    """

    records: dict[int, dict] = field(default_factory=dict)
    sequences: dict[str, int] = field(default_factory=dict)
    blocks: dict[tuple, Block] = field(default_factory=dict)
    order: list[tuple] = field(default_factory=list)
    seen_native: dict[tuple, dict] = field(default_factory=dict)
    active: dict[tuple, str] = field(default_factory=dict)
    final_indices: dict[tuple, int] = field(default_factory=dict)
    init: dict = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    source_ended: bool = False
    identity: tuple[str, str] | None = None
    tasks: dict[tuple[str, str], str] = field(default_factory=dict)

    def _put(self, key: tuple, value: Block) -> None:
        if key not in self.blocks:
            self.order.append(key)
        self.blocks[key] = value

    def accept(self, row: dict) -> None:
        """Apply one delivered envelope; preserve unknown values outside conversation.

        Raise ValueError for invalid identity, conflicting replay or sequence gaps.
        The caller must report this as incomplete rather than skip the record.
        """
        if "record" not in row:
            if row.get("state") == "source-ended":
                if self.identity is None or (row.get("workflow_id"), row.get("run_id")) != self.identity:
                    raise ValueError("source end has no matching Workflow run")
                self.source_ended = True
            elif row.get("state") == "incomplete":
                self.errors.append(str(row.get("error", "source incomplete")))
            else:
                raise ValueError("unknown delivery state")
            return
        offset, record = row["offset"], row["record"]
        if type(offset) is not int or offset < 0:
            raise ValueError("invalid source offset")
        if offset in self.records:
            if self.records[offset] != record:
                raise ValueError("conflicting source replay")
            return
        identity = record["workflow_id"], record["run_id"]
        if self.identity is not None and self.identity != identity:
            raise ValueError("source Workflow run changed")
        self.identity = identity
        self.source_ended = False
        connection, sequence = record["connection_id"], record["sequence"]
        if type(sequence) is not int or sequence != self.sequences.get(connection, 0) + 1:
            raise ValueError("native observation sequence is incomplete")
        self.sequences[connection] = sequence
        self.records[offset] = record
        message = json.loads(record["message_json"])
        if not isinstance(message, dict):
            raise ValueError("native message is not an object")
        if record["kind"] == "input":
            self._put(("input", connection, sequence), Block("prompt", message["message"], "", "", final=True))
            return
        if record["kind"] != "output":
            raise ValueError("unsupported observation kind")
        session = message.get("session_id", "")
        parent = message.get("parent_tool_use_id") or ""
        native_id = message.get("uuid")
        if native_id:
            key = (session, native_id)
            if key in self.seen_native:
                if self.seen_native[key] != message:
                    raise ValueError("conflicting native UUID replay")
                return
            self.seen_native[key] = message
        kind = message.get("type")
        if kind == "system" and message.get("subtype") == "init":
            self.init = message
            if message.get("claude_code_version") != "2.1.301":
                self.errors.append("unqualified Claude Code version")
        elif kind == "stream_event":
            self._stream(message, session, parent)
        elif kind == "assistant":
            self._assistant(message, session, parent)
        elif kind == "user":
            self._user(message, session, parent, offset)
        elif kind == "result":
            self._put(("result", offset), Block("result", message, session, parent, final=True))
        elif kind == "system" and message.get("subtype") == "task_notification" and message.get("tool_use_id"):
            self.tasks[(session, message["tool_use_id"])] = message.get("status", "unknown")

    def _stream(self, message: dict, session: str, parent: str) -> None:
        event = message["event"]
        scope = (session, parent)
        kind = event["type"]
        if kind == "message_start":
            previous = self.active.get(scope)
            if previous is not None:
                for key, block in self.blocks.items():
                    if key[:3] == (*scope, previous) and not block.final:
                        block.interrupted = True
            self.active[scope] = event["message"]["id"]
            return
        if kind == "message_stop":
            self.active.pop(scope, None)
            return
        if kind not in ("content_block_start", "content_block_delta", "content_block_stop"):
            return
        if scope not in self.active:
            raise ValueError("native block has no message start")
        key = (*scope, self.active[scope], event["index"])
        if kind == "content_block_start":
            value = dict(event["content_block"])
            self._put(key, Block(value["type"], value, session, parent))
        elif kind == "content_block_delta":
            block = self.blocks[key]
            if block.final:
                raise ValueError("delta follows final native block")
            delta = event["delta"]
            match delta["type"]:
                case "text_delta":
                    block.value["text"] = block.value.get("text", "") + delta["text"]
                case "thinking_delta":
                    block.value["thinking"] = block.value.get("thinking", "") + delta["thinking"]
                case "input_json_delta":
                    block.value["partial_json"] = block.value.get("partial_json", "") + delta["partial_json"]
                case "signature_delta":
                    block.value["signature"] = block.value.get("signature", "") + delta["signature"]

    def _assistant(self, message: dict, session: str, parent: str) -> None:
        native = message["message"]
        scope = (session, parent, native["id"])
        content = native["content"]
        start = self.final_indices.get(scope, 0)
        for index, value in enumerate(content, start=start):
            self._put((*scope, index), Block(value["type"], dict(value), session, parent, final=True))
        self.final_indices[scope] = start + len(content)

    def _user(self, message: dict, session: str, parent: str, offset: int) -> None:
        content = message["message"]["content"]
        if isinstance(content, str):
            self._put(("user", offset), Block("prompt", {"content": content}, session, parent, final=True))
            return
        for index, value in enumerate(content):
            if value.get("type") == "tool_result":
                matches = [block for block in self.blocks.values()
                           if block.kind == "tool_use" and block.session == session and block.parent == parent
                           and block.value.get("id") == value["tool_use_id"]]
                if len(matches) != 1:
                    raise ValueError("native tool result has ambiguous or missing request")
                matches[0].result = {"content": value, "native": message.get("tool_use_result")}
            else:
                self._put(("context", offset, index), Block("context", dict(value), session, parent, final=True))

    def protocol_json(self) -> str:
        """Return all original envelopes, including unrendered and unknown records."""
        return json.dumps([{"offset": offset, "record": record} for offset, record in self.records.items()], ensure_ascii=False, indent=2)
