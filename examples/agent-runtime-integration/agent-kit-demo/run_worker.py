"""Run the native client and Agent Kit Activities outside owned compute."""

import asyncio
from temporalio.worker import Worker
from native_workflow import PortableSkillAgent
from runtime import connect
from native_capture import CaptureService, capture_path, policy


async def main() -> None:
    """Register the typed agent and both plugins through the configured client."""
    capture = CaptureService(capture_path(), policy())
    client = await connect(capture)
    capture.start(client)
    worker = asyncio.create_task(Worker(client, task_queue="agent-kit-python", workflows=[PortableSkillAgent]).run())
    try:
        tasks = [worker, capture.task] if capture.task and capture.policy == "required" else [worker]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            await task
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        await capture.close()


if __name__ == "__main__":
    asyncio.run(main())
