"""Run the admitted native skill without taking compute ownership."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import timedelta
import json

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, ResultMessage, SystemMessage
    from temporalio.claude_agent_sdk import TemporalTransport, TransportActivityOptions
    from connector import Binding, METADATA

SKILL = "order-demo:order-summary"
HELPER = "python /opt/native-demo/plugin/skills/order-summary/scripts/summarize.py"


@dataclass
class NativeInput:
    """Decode the ordinary JSON object submitted by the owning Go parent."""

    binding: Binding
    input_sha256: str


def activity_options() -> TransportActivityOptions:
    """Apply finite communication budgets while retaining Worker affinity."""
    def budget(start: int, schedule: int) -> workflow.ActivityConfig:
        return {"start_to_close_timeout": timedelta(seconds=start),
                "schedule_to_close_timeout": timedelta(seconds=schedule),
                "schedule_to_start_timeout": timedelta(seconds=10),
                "heartbeat_timeout": timedelta(seconds=5),
                "retry_policy": RetryPolicy(maximum_attempts=2)}
    return {"connect": budget(45, 60), "write": budget(15, 20),
            "end_input": budget(15, 20), "close": budget(15, 20), "read": budget(150, 160)}


@workflow.defn(name="NativeSkillWorkflow")
class NativeSkillWorkflow:
    """Admit native capability, execute one skill and verify a harmless reconnect."""

    @workflow.run
    async def run(self, job: NativeInput) -> dict:
        """Return only a successful actual native report with the submitted identity."""
        try:
            return await asyncio.wait_for(self.execute(job), timeout=420)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            raise ApplicationError(str(error), non_retryable=True) from error

    async def execute(self, job: NativeInput) -> dict:
        """Keep one session in the same compute across two separate native launches."""
        first, session = await self.connection(job, None)
        second, resumed = await self.connection(job, session)
        if first != second or resumed != session:
            raise ValueError("reconnected native result or session differs")
        return first

    async def connection(self, job: NativeInput, session: str | None) -> tuple[dict, str]:
        """Require a native init observation before sending the user job turn."""
        options = ClaudeAgentOptions(
            cwd="/workspace", setting_sources=[],
            plugins=[{"type": "local", "path": "/opt/native-demo/plugin"}],
            skills=[SKILL], tools=["Skill", "Bash"],
            max_turns=8,
            allowed_tools=["Skill", f"Bash({HELPER}*)"],
            env={METADATA: json.dumps(asdict(job.binding), sort_keys=True)},
            resume=session,
        )
        transport = TemporalTransport(options, activity_options=activity_options())
        client = ClaudeSDKClient(options=options, transport=transport)
        try:
            async def admission() -> str:
                await client.connect()
                await client.query("ADMISSION_PROBE")
                observed_session = ""
                ready = False
                async for message in client.receive_response():
                    if isinstance(message, SystemMessage) and message.subtype == "init":
                        data = message.data
                        skills = data.get("skills", [])
                        plugins = data.get("plugins", [])
                        if SKILL not in skills or not any(isinstance(p, dict) and p.get("name") == "order-demo" for p in plugins):
                            raise ValueError("native init lacks the admitted skill or plugin")
                        if data.get("plugin_errors"):
                            raise ValueError("native init reports plugin errors")
                        observed_session = data["session_id"]
                        ready = True
                    elif isinstance(message, ResultMessage):
                        if message.is_error or message.result != "ADMISSION_READY" or not ready:
                            raise ValueError("native admission probe failed")
                        return observed_session
                raise ValueError("native admission ended without a result")

            observed_session = await asyncio.wait_for(admission(), timeout=90)
            prompt = "READ_EXISTING_REPORT" if session else "RUN_ORDER_SUMMARY"

            async def turn() -> dict:
                await client.query(prompt)
                async for message in client.receive_response():
                    if isinstance(message, ResultMessage):
                        if message.is_error or not message.result:
                            raise ValueError("native job failed")
                        result = json.loads(message.result)
                        if result.get("job_id") != job.binding.job_id or result.get("input_sha256") != job.input_sha256:
                            raise ValueError("native report identity differs")
                        return result
                raise ValueError("native job ended without a result")

            return await asyncio.wait_for(turn(), timeout=120), observed_session
        finally:
            await client.disconnect()
