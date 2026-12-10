"""Check attachment refusal and overlapping process lifetime calls."""

import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from claude_agent_sdk import CLIConnectionError
from temporalio.claude_agent_sdk import ConnectActivityInput
from connector import Binding, HarnessClaudeProcess, HarnessConnector, METADATA

BINDING = Binding("a" * 64, "00000000-0000-4000-8000-000000000000", "fixture", "b" * 64, "sha256:" + "c" * 64, "d" * 64)


class BindingTests(unittest.TestCase):
    """Treat the history payload as an external typed boundary."""

    def test_exact_binding_and_negative_fields(self) -> None:
        """Refuse absent, unknown, wrong-type and invalid identity values."""
        valid = asdict(BINDING)
        self.assertEqual(Binding.decode(json.dumps(valid)), BINDING)
        for key in valid:
            for value in (None, "", "wrong"):
                if key == "queue" and value == "wrong":
                    continue
                with self.assertRaises((CLIConnectionError, ValueError)):
                    Binding.decode(json.dumps({**valid, key: value}))
        with self.assertRaises(CLIConnectionError):
            Binding.decode(json.dumps({**valid, "extra": "value"}))


class ProcessTests(unittest.IsolatedAsyncioTestCase):
    """Verify adapter serialization without replacing actual Docker qualification."""

    async def test_overlapping_close_and_write_and_repeated_close(self) -> None:
        """Finish the in-flight write before close and refuse a later write."""
        events = []
        delegate = AsyncMock()

        async def write(data):
            events.append("write-start")
            await asyncio.sleep(0)
            events.append("write-end")

        async def close():
            events.append("close")

        delegate.write.side_effect, delegate.close.side_effect = write, close
        process = HarnessClaudeProcess(delegate, BINDING, "launch")
        with patch("connector.control", AsyncMock(return_value={"launch_id": "launch", "processes": []})) as observe:
            await asyncio.gather(process.write("data"), process.close(), process.end_input())
            await process.close()
            with self.assertRaisesRegex(CLIConnectionError, "input is closed"):
                await process.write("late")
            observe.assert_awaited_with(BINDING, "stop-and-observe", expected_launch_id="launch")
        self.assertEqual(events[:3], ["write-start", "write-end", "close"])
        delegate.end_input.assert_not_called()

    async def test_failed_guard_acknowledgement_is_not_close_success(self) -> None:
        """A disconnected communication handle does not establish remote exit."""
        process = HarnessClaudeProcess(AsyncMock(), BINDING, "launch")
        with patch("connector.control", AsyncMock(return_value={"launch_id": "other", "processes": []})):
            with self.assertRaisesRegex(CLIConnectionError, "stop is unproved"):
                await process.close()

    async def test_connector_rejects_override_before_docker(self) -> None:
        """Unknown environment or executable selection cannot reach attachment."""
        env = {METADATA: json.dumps(asdict(BINDING)), "CLAUDE_CODE_ENTRYPOINT": "sdk-py",
               "CLAUDE_AGENT_SDK_VERSION": "0.2.168", "CLAUDE_CODE_SDK_READS_SESSION_STATE": "1"}
        with patch("connector.admit", AsyncMock()) as admission:
            for request in (ConnectActivityInput([], {**env, "ANTHROPIC_API_KEY": "forbidden"}, cwd="/workspace"),
                            ConnectActivityInput([], env, cli_path="another-cli", cwd="/workspace"),
                            ConnectActivityInput([], env, user="root", cwd="/workspace"),
                            ConnectActivityInput([], env, cwd="/other")):
                with self.assertRaises(CLIConnectionError):
                    await HarnessConnector().connect(request)
            admission.assert_not_called()
