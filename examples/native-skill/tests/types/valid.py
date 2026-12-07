"""Check the imported protocols and the actual plugin injection contract."""

from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin, ClaudeCodeProcess, Connector
from connector import HarnessClaudeProcess, HarnessConnector

connector: Connector = HarnessConnector()
plugin = ClaudeAgentSDKPlugin(connector=connector)


def process_contract(value: HarnessClaudeProcess) -> ClaudeCodeProcess:
    """Require every process method to satisfy the imported protocol."""
    return value
