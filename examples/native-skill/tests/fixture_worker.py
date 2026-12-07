"""Drop a real connect result after the plugin retains its actual native process."""

import asyncio
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from temporalio import activity
from temporalio.claude_agent_sdk import ClaudeAgentSDKPlugin
from temporalio.client import Client
from temporalio.worker import ActivityInboundInterceptor, ExecuteActivityInput, Interceptor, Worker

from connector import Binding, HarnessConnector, METADATA, control
from native_workflow import NativeSkillWorkflow


class LostReply(ActivityInboundInterceptor):
    """Fail the first Activity reply after the real connector has returned."""

    async def execute_activity(self, input: ExecuteActivityInput):
        """Retain evidence that the retry uses the same handle and native launch."""
        result = await self.next.execute_activity(input)
        info = activity.info()
        if info.activity_type == "claude-agent-sdk-connect":
            binding = Binding.decode(input.args[0].env[METADATA])
            async with asyncio.timeout(20):
                while not ((observed := await control(binding, "status"))["launch_id"] and observed["processes"]):
                    await asyncio.sleep(0.05)
            print(json.dumps({"connect_reply": info.attempt, "activity_id": info.activity_id,
                              "workflow_id": info.workflow_id, "workflow_run_id": info.workflow_run_id,
                              "handle": result.handle, "launch_id": observed["launch_id"]}), flush=True)
            if info.attempt == 1:
                raise RuntimeError("deliberate connect reply loss after native launch")
        return result


class DropConnectReply(Interceptor):
    """Use the public Activity interceptor without modifying the integration."""

    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        """Wrap actual Activity execution at the Worker boundary."""
        return LostReply(next)


async def main() -> None:
    """Run the real child and plugin with one explicit failure-injection hook."""
    address = os.environ["TEMPORAL_ADDRESS"]
    if not address.startswith(("127.0.0.1:", "localhost:")):
        raise ValueError("fixture requires local Temporal")
    client = await Client.connect(address)
    worker = Worker(client, task_queue="native-skill-python", workflows=[NativeSkillWorkflow],
                    interceptors=[DropConnectReply()],
                    plugins=[ClaudeAgentSDKPlugin(connector=HarnessConnector())])
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
