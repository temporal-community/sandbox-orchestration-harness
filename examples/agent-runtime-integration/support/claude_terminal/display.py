"""Present original Claude content with concise tool captions and folded detail."""

from __future__ import annotations

import json
import re

from rich.console import Console
from rich.text import Text

from .transcript import Block, Transcript


def content_text(value: object) -> str:
    """Preserve native text and expose structured content without response narration."""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "\n".join(content_text(item) for item in value)
    if isinstance(value, dict) and value.get("type") in ("text", "thinking"):
        return str(value.get("text", value.get("thinking", "")))
    return json.dumps(value, ensure_ascii=False, indent=2)


def depth(transcript: Transcript, block: Block) -> int:
    """Follow native parent tool identity, refusing cycles and ambiguous ancestry."""
    parent, seen = block.parent, set()
    while parent:
        if parent in seen:
            raise ValueError("cyclic native parent identity")
        seen.add(parent)
        matches = [item for item in transcript.blocks.values() if item.session == block.session
                   and item.kind == "tool_use" and item.value.get("id") == parent]
        if len(matches) != 1:
            raise ValueError("ambiguous or unavailable native parent")
        parent = matches[0].parent
    return len(seen)


def tool_failed(block: Block) -> bool:
    """Return the native result's explicit failure state."""
    return bool(block.result and block.result["content"].get("is_error"))


def tool_caption(block: Block) -> str:
    """Use a supplied native argument as caption; retain all arguments in details."""
    value = block.value
    inputs = value.get("input", {})
    if not inputs and value.get("partial_json"):
        try:
            inputs = json.loads(value["partial_json"])
        except ValueError:
            inputs = {}
    fields = {"Skill": "skill", "Agent": "description", "Read": "file_path", "Write": "file_path",
              "Edit": "file_path", "Grep": "pattern", "Glob": "pattern", "Bash": "command"}
    argument = inputs.get(fields.get(value["name"], "description"))
    return value["name"] + ("(" + str(argument) + ")" if argument is not None else "")


def lines(transcript: Transcript, *, expanded: bool = False) -> list[tuple[str, str]]:
    """Render supplied conversation content; folds retain original content in detail.

    Styles describe presentation only. A native result is not an owner success
    assertion. Unknown blocks remain visible as JSON in the expanded view and all
    original envelopes remain available through the separate protocol view.
    """
    output: list[tuple[str, str]] = []

    def add(text: str, style: str = "text", indent: str = "") -> None:
        output.extend((indent + line, style) for line in text.split("\n"))

    init = transcript.init
    if init:
        model = init.get("model", "")
        pretty = re.fullmatch(r"claude-(sonnet|opus|haiku)-(\d+)-(\d+)", model)
        if pretty:
            model = f"{pretty[1].title()} {pretty[2]}.{pretty[3]}"
        add(" ▐▛███▜▌   Claude Code v" + init["claude_code_version"], "accent")
        add("▝▜█████▛▘  " + model, "dim")
        add("  ▘▘ ▝▝    " + init.get("cwd", ""), "dim")
        add("")
    shell_count, shell_scope, shell_indent = 0, None, ""

    def shells() -> None:
        nonlocal shell_count
        if shell_count:
            add(f"  Ran {shell_count} shell command" + ("s" if shell_count != 1 else ""), "dim", shell_indent)
            add("")
            shell_count = 0

    for key in transcript.order:
        block = transcript.blocks[key]
        value = block.value
        indent = "  " * depth(transcript, block)
        scope = block.session, block.parent
        if block.kind == "tool_use" and value.get("name") == "Bash" and not expanded and block.result and not tool_failed(block):
            if shell_scope != scope:
                shells()
            shell_count, shell_scope, shell_indent = shell_count + 1, scope, indent
            continue
        shells()
        match block.kind:
            case "prompt":
                add("❯ " + content_text(value["content"]), "prompt", indent)
                add("")
            case "text" | "thinking":
                text = value.get("text", value.get("thinking", ""))
                try:
                    json.loads(text)
                    style = "dim"
                except (ValueError, TypeError):
                    style = "dim" if block.kind == "thinking" else "text"
                add("● " + text, style, indent)
                add("")
            case "tool_use":
                failed = tool_failed(block)
                native = block.result.get("native") if block.result else None
                pending = isinstance(native, dict) and native.get("isAsync") and transcript.tasks.get((block.session, value.get("id", ""))) != "completed"
                style = "error" if failed else "success" if block.result and not pending else "pending"
                add("● " + tool_caption(block), style, indent)
                if block.result:
                    if value["name"] == "Skill" and isinstance(native, dict) and native.get("success") is True:
                        add("  ⎿  Successfully loaded skill", "dim", indent)
                    if expanded or failed:
                        add("  ⎿  " + content_text(block.result["content"].get("content", "")), "error" if failed else "dim", indent)
                if expanded:
                    add(json.dumps(value.get("input", {"partial_json": value.get("partial_json", "")}), ensure_ascii=False, indent=2), "dim", indent + "     ")
                add("")
            case "result":
                if value.get("is_error"):
                    add(content_text(value.get("result") or value.get("errors", "")), "error", indent)
                add("✻ Worked for " + str(round(value.get("duration_ms", 0) / 1000)) + "s", "dim", indent)
                add("")
            case "context":
                if expanded:
                    add(content_text(value), "dim", indent)
                    add("")
            case _:
                add(json.dumps(value, ensure_ascii=False, indent=2) if expanded else "● " + block.kind, "dim", indent)
    shells()
    return output


def wrap_rows(rows: list[tuple[str, str]], width: int) -> list[tuple[str, str]]:
    """Wrap words and wide Unicode with Rich's established terminal cell layout."""
    console = Console(width=max(width, 4), force_terminal=True)
    output = []
    for text, style in rows:
        wrapped = Text(text, overflow="fold").wrap(console, max(width, 4), overflow="fold")
        output.extend((line.plain, style) for line in wrapped)
    return output
