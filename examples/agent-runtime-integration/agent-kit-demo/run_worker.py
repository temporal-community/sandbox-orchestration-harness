"""Run the native client and Agent Kit Activities outside owned compute."""

import asyncio
from temporalio.worker import Worker
from native_workflow import PortableSkillAgent
from runtime import connect


async def main() -> None:
    """Register the typed agent and both plugins through the configured client."""
    client = await connect()
    await Worker(client, task_queue="agent-kit-python", workflows=[PortableSkillAgent]).run()


if __name__ == "__main__":
    asyncio.run(main())
