"""Configure the same Python converter and local payload storage for every participant."""

import os
from pathlib import Path

from temporalio.client import Client
from temporal_agent_kit.ai_sdks.claude_agent_sdk import AgentKitConnectionHooks, ClaudeAgentSDKPlugin
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.utils.large_payload import local_payload_storage

from connector import HarnessConnector


async def connect() -> Client:
    """Connect only to local Temporal; share an explicit single-host payload directory."""
    address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    if not address.startswith(("127.0.0.1:", "localhost:")):
        raise ValueError("this example requires a local Temporal endpoint")
    storage = local_payload_storage(base_dir=Path(os.environ.get("AGENT_KIT_PAYLOAD_DIR", "/tmp/agent-kit-skills-payloads")))
    return await Client.connect(address, plugins=[
        ClaudeAgentSDKPlugin(connector=HarnessConnector(), connection_hooks=AgentKitConnectionHooks),
        AgentKitPlugin(large_payload_offload=storage),
    ])
