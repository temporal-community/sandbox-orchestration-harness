"""Render native Claude stream-json messages without Temporal or Agent Kit.

Run this file directly, or pipe native JSONL into
``python -m native_runtime_support.claude_transcript``. Text block contents are
preserved. Labels and JSON formatting belong to this adapter, not Claude's
interactive terminal interface. Partial stream events are omitted because the
completed assistant messages contain their text. Unknown records remain visible.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from typing import Any, TextIO


def _content(value: Any) -> str:
    """Extract native content blocks; retain unsupported values as JSON."""
    if isinstance(value, str):
        return value
    if not isinstance(value, list):
        return json.dumps(value, ensure_ascii=False, indent=2)
    parts: list[str] = []
    for block in value:
        if not isinstance(block, dict):
            parts.append(json.dumps(block, ensure_ascii=False))
        elif block.get("type") == "text":
            parts.append(block["text"])
        elif block.get("type") == "thinking":
            parts.append("[Thinking]\n" + block["thinking"])
        elif block.get("type") in ("tool_use", "server_tool_use"):
            parts.append(f"[Tool: {block['name']} ({block['id']})]\n" +
                         json.dumps(block["input"], ensure_ascii=False, indent=2))
        elif block.get("type") == "tool_result":
            status = ", error" if block.get("is_error") else ""
            parts.append(f"[Tool result: {block['tool_use_id']}{status}]\n" +
                         _content(block.get("content", "")))
        else:
            parts.append(json.dumps(block, ensure_ascii=False, indent=2))
    return "\n".join(parts)


def render_message(message: Mapping[str, Any]) -> str:
    """Map one native record to text, refusing non-native event envelopes.

    Assistant/user content is rendered in order. Result text is retained even
    when it repeats an assistant reply. Stream events are represented by their
    completed messages. Other records use a label and their full JSON value.
    Missing native type or malformed known content raises ValueError/KeyError.
    """
    kind = message.get("type")
    if not isinstance(kind, str):
        raise ValueError("expected a native Claude stream-json record with a type")
    if kind == "stream_event":
        return ""
    if kind in ("assistant", "user"):
        return f"\n[{kind.capitalize()}]\n" + _content(message["message"]["content"]) + "\n"
    if kind == "result":
        status = "error" if message.get("is_error") else message.get("subtype", "complete")
        body = message.get("result", message.get("errors", ""))
        return f"\n[Native result: {status}]\n" + _content(body) + "\n"
    return f"\n[Native {kind}]\n" + json.dumps(dict(message), ensure_ascii=False, indent=2) + "\n"


def record_message(message: Mapping[str, Any], raw: TextIO, transcript: TextIO) -> None:
    """Flush the original native record and rendered text before delivery.

    The caller owns file paths, permissions and lifetime. JSON values are
    preserved; original wire whitespace is not. I/O and mapping errors propagate
    to the caller. This function supplies no resume cursor or deduplication.
    """
    raw.write(json.dumps(dict(message), ensure_ascii=False) + "\n")
    raw.flush()
    transcript.write(render_message(message))
    transcript.flush()


def main() -> None:
    """Read native JSONL from stdin and flush readable output to stdout.

    Invalid input exits nonzero with its line number. Input and output are UTF-8
    when the calling shell uses UTF-8. Redirect stdout to save a transcript.
    """
    for number, line in enumerate(sys.stdin, 1):
        try:
            message = json.loads(line)
            if not isinstance(message, dict):
                raise ValueError("expected an object")
            sys.stdout.write(render_message(message))
            sys.stdout.flush()
        except (ValueError, KeyError, TypeError) as error:
            raise SystemExit(f"native transcript line {number}: {error}") from error


if __name__ == "__main__":
    main()
