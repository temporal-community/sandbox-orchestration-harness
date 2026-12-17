"""These three assignments must fail the installed integration's native types."""

from claude_agent_sdk import Transport
from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin, ConnectActivityInput, Connector


class WrongConnector:
    """Return a number where the SDK Transport is required."""

    async def connect(self, request: ConnectActivityInput) -> int:
        """Supply the deliberately incompatible result."""
        return 1


wrong_connector: Connector = WrongConnector()
wrong_transport: Transport = object()
wrong_plugin = ClaudeAgentSDKPlugin(connector=WrongConnector())
