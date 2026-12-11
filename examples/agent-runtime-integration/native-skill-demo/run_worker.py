"""Run the Python child and inject the admitted local Connector."""

import asyncio
import os

from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin
from temporalio.client import Client
from temporalio.worker import Worker

from connector import HarnessConnector
from native_workflow import NativeSkillWorkflow


async def main() -> None:
    """Poll local Temporal with no Cloud credentials or fallback endpoint."""
    address = os.environ.get("TEMPORAL_ADDRESS", "127.0.0.1:7233")
    if not address.startswith(("127.0.0.1:", "localhost:")):
        raise ValueError("this example requires a local Temporal endpoint")
    client = await Client.connect(address)
    worker = Worker(client, task_queue="native-skill-python", workflows=[NativeSkillWorkflow],
                    plugins=[ClaudeAgentSDKPlugin(connector=HarnessConnector())])
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
