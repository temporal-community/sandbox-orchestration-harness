"""Configure the same Python converter and local payload storage for every participant."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from native_capture import CaptureService

from temporalio.client import Client
from temporal_agent_kit.ai_sdks.claude_agent_sdk import ClaudeAgentSDKPlugin
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.utils.large_payload import local_payload_storage

from connector import HarnessConnector
from native_observer import observer_hooks


def settings() -> tuple[str, Path]:
    """Validate host or explicit Compose endpoints and readable shared payload storage."""
    address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    compose = os.environ.get("AGENT_KIT_DEPLOYMENT") == "compose"
    if not address.startswith(("127.0.0.1:", "localhost:")) and not (compose and address == "temporal:7233"):
        raise ValueError("this example requires a local Temporal endpoint or the explicit Compose service")
    directory = Path(os.environ.get("AGENT_KIT_PAYLOAD_DIR", "/tmp/agent-kit-skills-payloads"))
    if compose:
        root = Path(os.environ["AGENT_KIT_OUTPUT"])
        if not root.is_absolute() or directory != root / "payloads":
            raise ValueError("Compose payload directory must match the shared output/payloads path")
        marker = directory / "deployment-id"
        if marker.read_text().strip() != os.environ["AGENT_KIT_PROJECT"]:
            raise ValueError("shared payload deployment identity differs")
        if not os.access(directory, os.R_OK | os.W_OK | os.X_OK):
            raise ValueError("shared payload directory is not readable and writable")
    return address, directory


async def connect(capture_service: CaptureService | None = None) -> Client:
    """Connect only to local Temporal; share an explicit single-host payload directory."""
    address, directory = settings()
    storage = local_payload_storage(base_dir=directory)
    return await Client.connect(address, plugins=[
        ClaudeAgentSDKPlugin(connector=HarnessConnector(capture_service), connection_hooks=observer_hooks(capture_service)),
        AgentKitPlugin(large_payload_offload=storage),
    ])
