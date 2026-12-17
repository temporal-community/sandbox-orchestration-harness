"""Check external binding refusal and the independent native-stop contract."""

from dataclasses import asdict
import json
import unittest
from unittest.mock import AsyncMock, patch

from claude_agent_sdk import CLIConnectionError
from temporalio.claude_agent_sdk import ConnectActivityInput
from connector import Binding, HarnessTransport, HarnessConnector, METADATA

BINDING = Binding("a" * 64, "00000000-0000-4000-8000-000000000000", "fixture", "b" * 64,
                  "sha256:" + "c" * 64, "d" * 64, "e" * 64, "f" * 64)


class BindingTests(unittest.TestCase):
    """Require exact external identity fields before attachment."""

    def test_unknown_missing_and_stale_identity(self) -> None:
        """Reject malformed bindings while preserving the exact valid record."""
        value = asdict(BINDING)
        self.assertEqual(Binding.decode(json.dumps(value)), BINDING)
        for key in value:
            with self.subTest(key=key), self.assertRaises((ValueError, CLIConnectionError)):
                Binding.decode(json.dumps({k: v for k, v in value.items() if k != key}))
        for change in ({"extra": "x"}, {"container_id": "stale"}, {"job_id": "stale"}, {"image_id": "tag"}, {"queue": None}):
            with self.subTest(change=change), self.assertRaises((ValueError, CLIConnectionError)):
                Binding.decode(json.dumps({**value, **change}))


class TransportTests(unittest.IsolatedAsyncioTestCase):
    """Keep delegated protocol behavior distinct from remote process observations."""

    async def test_stop_refusal_survives_delegated_close(self) -> None:
        """A closed local transport cannot hide stale or failed remote stop proof."""
        for observation in ({"launch_id": "other", "processes": []}, {"launch_id": "launch", "processes": [1]}):
            delegate = AsyncMock()
            process = HarnessTransport(delegate, BINDING, "launch")
            with patch("connector.control", AsyncMock(return_value=observation)):
                with self.assertRaisesRegex(CLIConnectionError, "stop is unproved"):
                    await process.close()
            delegate.close.assert_awaited_once()
        with patch("connector.control", AsyncMock(side_effect=CLIConnectionError("stop unavailable"))):
            with self.assertRaisesRegex(CLIConnectionError, "stop unavailable"):
                await HarnessTransport(AsyncMock(), BINDING, "launch").close()

    async def test_connector_rejects_environment_and_execution_overrides(self) -> None:
        """A credential in Activity environment cannot reach Docker attachment."""
        env = {METADATA: json.dumps(asdict(BINDING)), "CLAUDE_CODE_ENTRYPOINT": "sdk-py",
               "CLAUDE_AGENT_SDK_VERSION": "0.2.168", "CLAUDE_CODE_SDK_READS_SESSION_STATE": "1"}
        with patch("connector.admit", AsyncMock()) as admission:
            for request in (ConnectActivityInput([], {**env, "ANTHROPIC_API_KEY": "refused"}, cli_path=None, cwd="/workspace/project"),
                            ConnectActivityInput([], env, cli_path="other", cwd="/workspace/project"),
                            ConnectActivityInput([], env, cli_path=None, user="root", cwd="/workspace/project"),
                            ConnectActivityInput([], env, cli_path=None, cwd="/other")):
                with self.assertRaises(CLIConnectionError):
                    await HarnessConnector().connect(request)
            admission.assert_not_called()
