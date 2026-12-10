"""Check the actual native transport, plugin injection and typed operation contracts."""

from claude_agent_sdk import Transport
from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin, Connector
from temporal_agent_kit.ai_sdks.claude_agent_sdk import AgentKitConnectionHooks
from connector import HarnessConnector, HarnessTransport
from native_workflow import ExecuteSkill

connector: Connector = HarnessConnector()
plugin = ClaudeAgentSDKPlugin(connector=connector, connection_hooks=AgentKitConnectionHooks)
operation = ExecuteSkill(job_id="00000000-0000-4000-8000-000000000000")


def transport_contract(value: HarnessTransport) -> Transport:
    """Require the application's delegator to satisfy the installed SDK transport."""
    return value
