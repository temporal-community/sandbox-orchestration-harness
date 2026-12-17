"""These three assignments must fail the actual integration type contracts."""

from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin, ClaudeCodeProcess, ConnectActivityInput, Connector


class WrongConnector:
    """Return a number where the native process protocol is required."""

    async def connect(self, request: ConnectActivityInput) -> int:
        """Provide a deliberate incompatible result for the negative probe."""
        return 1


wrong_connector: Connector = WrongConnector()
wrong_process: ClaudeCodeProcess = object()
wrong_injection = ClaudeAgentSDKPlugin(connector=WrongConnector())
