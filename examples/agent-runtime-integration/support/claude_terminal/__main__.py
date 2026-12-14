"""Observe an admitted local Agent Kit session; never start or control a job."""

from __future__ import annotations

import argparse
import curses
import json
from pathlib import Path
import queue
import threading
import urllib.parse
import urllib.request

from .display import lines, wrap_rows
from .transcript import Transcript


def read_lines(stream, deliver) -> None:
    """Read complete JSONL records and reject an incomplete final receiver line."""
    for raw in stream:
        if not raw.endswith(b"\n"):
            raise ValueError("incomplete native delivery tail")
        row = json.loads(raw)
        if not isinstance(row, dict):
            raise ValueError("native delivery record is not an object")
        deliver(row)


def main() -> None:
    """Open a saved observation or attach to the admitted local HTTP extension.

    Ctrl+O toggles detail, P toggles protocol, F follows latest, arrows scroll and
    Q exits only this observer. Reopen the same capture to reconstruct and tail.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18019")
    parser.add_argument("--compose-console", action="store_true",
                        help="use only the internal Compose console at http://console:8000")
    parser.add_argument("--session")
    parser.add_argument("--source", choices=("legacy", "capture-v1"), default="legacy",
                        help="select the cursor source for a live observation")
    parser.add_argument("--capture", type=Path)
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    if bool(args.replay) == bool(args.session) or (args.session and args.capture is None):
        parser.error("use --replay FILE, or --session ID --capture FILE")
    url = urllib.parse.urlparse(args.url)
    if args.compose_console and args.url != "http://console:8000":
        parser.error("Compose observation requires http://console:8000")
    if not args.compose_console and (url.scheme != "http" or url.hostname not in ("127.0.0.1", "localhost") or url.username or url.password or url.path not in ("", "/") or url.query or url.fragment):
        parser.error("the observer requires a local HTTP endpoint")
    if args.session and ("/" in args.session or "?" in args.session or "#" in args.session):
        parser.error("invalid session identity")
    incoming: queue.Queue[dict] = queue.Queue(maxsize=256)
    transcript = Transcript()
    path = args.replay or args.capture
    if path.exists():
        try:
            with path.open("rb") as saved:
                read_lines(saved, transcript.accept)
        except (OSError, ValueError, KeyError, TypeError) as error:
            parser.error("invalid saved observation: " + str(error))
    elif args.replay:
        parser.error("replay file does not exist")
    if args.replay and not transcript.source_ended and not transcript.errors:
        transcript.errors.append("incomplete saved capture: missing source boundary")
    if args.session and transcript.identity and transcript.identity[0] != args.session:
        parser.error("capture belongs to another session")
    if args.session and transcript.source and transcript.source != args.source:
        parser.error("capture belongs to another delivery source")

    def receive() -> None:
        try:
            offset = max(transcript.records, default=-1) + 1
            endpoint = args.url.rstrip("/") + "/demo/native/" + urllib.parse.quote(args.session, safe="")
            ended = False

            def deliver(row):
                nonlocal ended
                if row.get("source", "legacy") != args.source:
                    raise ValueError("response belongs to another delivery source")
                ended = row.get("state") in ("source-ended", "incomplete")
                incoming.put(row)

            query = {"from_offset": str(offset)}
            if args.source != "legacy":
                query["source"] = args.source
            with urllib.request.urlopen(endpoint + "?" + urllib.parse.urlencode(query), timeout=180) as stream:
                read_lines(stream, deliver)
            if not ended:
                raise ValueError("native delivery ended without a source boundary")
        except Exception as error:
            incoming.put({"state": "incomplete", "error": str(error)})

    if args.session:
        threading.Thread(target=receive, daemon=True).start()

    def screen(window) -> None:
        curses.start_color()
        curses.use_default_colors()
        curses.init_pair(1, curses.COLOR_GREEN, -1)
        curses.init_pair(2, curses.COLOR_RED, -1)
        curses.init_pair(3, curses.COLOR_YELLOW, -1)
        window.timeout(100)
        expanded = protocol = False
        follow, top = True, 0
        while True:
            while not incoming.empty():
                row = incoming.get_nowait()
                try:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("a", encoding="utf-8") as capture:
                        path.chmod(0o600)
                        capture.write(json.dumps(row, ensure_ascii=False) + "\n")
                        capture.flush()
                    transcript.accept(row)
                except (ValueError, KeyError, TypeError, OSError) as error:
                    transcript.errors.append(str(error))
            height, width = window.getmaxyx()
            if height < 7 or width < 20:
                raise ValueError("terminal must provide at least 20 columns and 7 rows")
            try:
                rows = [(line, "dim") for line in transcript.protocol_json().splitlines()] if protocol else lines(transcript, expanded=expanded)
                wrapped = wrap_rows(rows, width - 1)
            except (ValueError, KeyError, TypeError) as error:
                transcript.errors.append(str(error))
                protocol = True
                wrapped = wrap_rows([(line, "dim") for line in transcript.protocol_json().splitlines()], width - 1)
            visible = height - 4
            top = max(0, len(wrapped) - visible) if follow else min(top, max(0, len(wrapped) - visible))
            window.erase()
            for y, (text, style) in enumerate(wrapped[top:top + visible]):
                attr = {"dim": curses.A_DIM, "error": curses.color_pair(2)}.get(style, 0)
                try:
                    stripped = text.lstrip()
                    if stripped.startswith("● ") and style in ("success", "error", "pending"):
                        marker = len(text) - len(stripped)
                        window.addstr(y, 0, text[:marker])
                        window.addstr("●", curses.color_pair(2 if style == "error" else 1 if style == "success" else 3))
                        window.addstr(text[marker + 1:])
                    elif style == "accent" and "Claude Code" in text:
                        marker = text.index("Claude Code")
                        window.addstr(y, 0, text[:marker], curses.color_pair(3))
                        window.addstr(text[marker:], curses.A_BOLD)
                    else:
                        window.addstr(y, 0, text, attr)
                except curses.error as error:
                    transcript.errors.append("terminal draw failed: " + str(error))
            unfinished = transcript.source_ended and any(not item.final or item.interrupted for item in transcript.blocks.values())
            if transcript.errors:
                detail = "; ".join(dict.fromkeys(transcript.errors))
                status = "error: " + (detail if detail.strip() else "incomplete native delivery")
            else:
                status = "incomplete native reply" if unfinished else "source " + ("ended" if transcript.source_ended else "following")
                if transcript.capture_status:
                    status += " · capture " + transcript.capture_status["capture_state"] + " · mirror " + transcript.capture_status["mirror_state"]
            window.addstr(height - 4, 0, "─" * (width - 1), curses.A_DIM)
            window.addstr(height - 3, 0, "❯ ")
            window.addstr(height - 2, 0, "─" * (width - 1), curses.A_DIM)
            footer = status + " · read only · ctrl+o details · p protocol · q quit"
            window.addnstr(height - 1, 0, footer, width - 1, curses.A_DIM | (curses.color_pair(2) if transcript.errors or unfinished else 0))
            window.move(height - 3, 2)
            window.refresh()
            key = window.getch()
            if key in (ord("q"), ord("Q")):
                return
            if key == 15:
                expanded = not expanded
            elif key in (ord("p"), ord("P")):
                protocol = not protocol
            elif key in (ord("f"), ord("F")):
                follow = True
            elif key == curses.KEY_HOME:
                top, follow = 0, False
            elif key == curses.KEY_END:
                follow = True
            elif key in (curses.KEY_UP, curses.KEY_PPAGE):
                top, follow = max(0, top - (height // 2 if key == curses.KEY_PPAGE else 1)), False
            elif key in (curses.KEY_DOWN, curses.KEY_NPAGE):
                top, follow = top + (height // 2 if key == curses.KEY_NPAGE else 1), False

    curses.wrapper(screen)


if __name__ == "__main__":
    main()
