"""Check the passive viewer's explicit container endpoint boundary."""

from contextlib import ExitStack
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from claude_terminal.__main__ import main


class TerminalContainerTests(unittest.TestCase):
    """Keep Compose endpoint admission separate from host diagnostics."""

    def invoke(self, *arguments):
        """Parse arguments and replay without starting a receiver or curses UI."""
        with TemporaryDirectory() as directory, ExitStack() as stack:
            saved = Path(directory) / "capture.jsonl"
            saved.write_text(json.dumps({"state": "incomplete", "error": "fixture"}) + "\n")
            stack.enter_context(patch.object(sys, "argv", ["claude_terminal", "--replay", str(saved), *arguments]))
            screen = stack.enter_context(patch("claude_terminal.__main__.curses.wrapper"))
            stack.enter_context(patch("sys.stderr", new_callable=io.StringIO))
            main()
            screen.assert_called_once()

    def test_host_defaults_and_loopback_endpoints_remain_supported(self):
        self.invoke()
        self.invoke("--url", "http://localhost:18019/")
        self.invoke("--url", "http://127.0.0.1:19000")

    def test_compose_requires_explicit_mode_and_exact_endpoint(self):
        self.invoke("--compose-console", "--url", "http://console:8000")
        for arguments in (
            ("--url", "http://console:8000"),
            ("--compose-console",),
            *(("--compose-console", "--url", url) for url in (
                "http://console:8000/", "http://console:8001", "https://console:8000",
                "http://user@console:8000", "http://console:8000?x=1", "http://example.com:8000",
                "http://127.0.0.1:8000", "http://console:8000#fragment",
            )),
        ):
            with self.subTest(arguments=arguments), self.assertRaises(SystemExit) as error:
                self.invoke(*arguments)
            self.assertEqual(error.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
