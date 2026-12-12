"""Run a caller's Skill through Agent Kit and the native Claude client."""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import timedelta
import json

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.contrib.workflow_streams import WorkflowStream

with workflow.unsafe.imports_passed_through():
    from claude_agent_sdk import AssistantMessage, ClaudeAgentOptions, ResultMessage, SystemMessage, ToolUseBlock
    from pydantic import BaseModel, ConfigDict, Field
    from temporal_agent_kit import agent
    from temporal_agent_kit.agent_protocol import AgentConfig, MidTurn, ToolApprovalPolicy
    from temporal_agent_kit.agent_workflow import AgentWorkflowRunner
    from temporal_agent_kit.ai_sdks.claude_agent_sdk import AgentKitClaudeSDKClient
    from temporalio.claude_agent_sdk import TransportActivityOptions
    from connector import Binding, METADATA
    from job import validate_request
    from native_observer import NATIVE_TOPIC, NativeRecord


class SkillRequest(BaseModel):
    """Carry the admitted caller options without credentials or workload output fields."""

    model_config = ConfigDict(extra="forbid", strict=True)
    skill: str
    prompts: list[str]
    model: str
    tools: list[str]
    allowed_tools: list[str]
    max_turns: int
    timeout_seconds: int
    artifacts: list[str]


class NativeInput(BaseModel):
    """Bind one typed agent instance to the compute selected by its Go parent."""

    model_config = ConfigDict(extra="forbid")
    binding: Binding
    request: SkillRequest


class ExecuteSkill(BaseModel):
    """Select the admitted job; the caller cannot replace its options after admission."""

    model_config = ConfigDict(extra="forbid", strict=True)
    job_id: str = Field(min_length=36, max_length=36)


class NativeReply(BaseModel):
    """Return bounded execution metadata without imposing an artifact schema."""

    job_id: str
    input_sha256: str
    job_package_sha256: str
    session_id: str
    result: str


def activity_options(seconds: int) -> TransportActivityOptions:
    """Bound each native connection operation and its queue wait."""
    def budget(start: int, schedule: int) -> workflow.ActivityConfig:
        return {"start_to_close_timeout": timedelta(seconds=start),
                "schedule_to_close_timeout": timedelta(seconds=schedule),
                "schedule_to_start_timeout": timedelta(seconds=10),
                "heartbeat_timeout": timedelta(seconds=10),
                "retry_policy": RetryPolicy(maximum_attempts=2)}
    return {"connect": budget(45, 60), "write": budget(15, 20),
            "end_input": budget(15, 20), "close": budget(15, 20),
            "read": budget(seconds + 30, seconds + 40)}


@agent.defn(name="PortableSkillAgent")
class PortableSkillAgent:
    """Expose one typed operation on one admitted local runtime."""

    @agent.init
    def __init__(self, config: AgentConfig, data: NativeInput) -> None:
        """Validate immutable options; the generated agent run loop owns dispatch."""
        self.data = data
        validate_request(data.request.model_dump())
        Binding.decode(json.dumps(asdict(data.binding)))
        self.started = False
        self.stream = WorkflowStream()
        self.runner = AgentWorkflowRunner(config, stream=self.stream,
                                         approval_policy_default=ToolApprovalPolicy.allow_tools(data.request.tools))

    @agent.accepts(mid_turn=MidTurn.REJECT)
    async def execute(self, message: ExecuteSkill) -> NativeReply:
        """Execute caller prompts with native hooks and report completion to the owner."""
        if message.job_id != self.data.binding.job_id or self.started:
            raise ValueError("operation must select the unused admitted job")
        self.started = True
        completion: dict = {"error": "native operation did not finish", "report": {}}
        try:
            result = await asyncio.wait_for(self._execute(), self.data.request.timeout_seconds)
            completion = {"error": "", "report": result.model_dump()}
            return result
        except Exception as error:
            completion["error"] = str(error)[:4096]
            raise
        finally:
            parent = workflow.info().parent
            if parent is None:
                raise ValueError("this agent requires its compute owner parent")
            await workflow.get_external_workflow_handle(parent.workflow_id, run_id=parent.run_id).signal("native-completion", completion)

    async def _execute(self) -> NativeReply:
        """Use the supported recovering client directly in the typed handler."""
        request, binding = self.data.request, self.data.binding
        options = ClaudeAgentOptions(
            cwd="/workspace/project", setting_sources=["project"],
            plugins=[{"type": "local", "path": "/job/files/plugin"}],
            skills=[request.skill], tools=request.tools, allowed_tools=request.allowed_tools,
            model=request.model, max_turns=request.max_turns,
            forward_subagent_text=True, include_hook_events=True,
            env={METADATA: json.dumps(asdict(binding), sort_keys=True)},
        )
        client = AgentKitClaudeSDKClient(options, runner=self.runner,
                                         activity_options=activity_options(request.timeout_seconds))
        session, result, used_skill = "", "", False
        try:
            await client.connect()
            for index, prompt in enumerate(request.prompts):
                instruction = f"Invoke the Skill tool for {request.skill} and follow its instructions.\n\n" if index == 0 else ""
                sent = instruction + prompt
                info = workflow.info()
                context = self.runner.current_stream_context
                self.stream.topic(NATIVE_TOPIC, type=NativeRecord).publish(NativeRecord(
                    "input", info.workflow_id, info.run_id, "input", index + 1,
                    json.dumps(context.model_dump() if context else None),
                    json.dumps({"type": "user", "message": {"role": "user", "content": sent}}, ensure_ascii=False)))
                await client.query(sent)
                finished = False
                async for message in client.receive_response():
                    if isinstance(message, SystemMessage) and message.subtype == "init":
                        if request.skill not in message.data.get("skills", []) or message.data.get("plugin_errors"):
                            raise ValueError("native initialization lacks the admitted skill")
                    elif isinstance(message, AssistantMessage):
                        used_skill |= any(isinstance(block, ToolUseBlock) and block.name == "Skill" and block.input.get("skill") == request.skill for block in message.content)
                    elif isinstance(message, ResultMessage):
                        if message.is_error or not used_skill or not message.session_id:
                            raise ValueError("native completion lacks successful actual Skill use")
                        if session and session != message.session_id:
                            raise ValueError("native continuation changed the completed session")
                        session, result, finished = message.session_id, message.result or "", True
                        if len(result.encode()) > 256 * 1024:
                            raise ValueError("native result exceeds its metadata bound")
                if not finished:
                    raise ValueError("native stream ended without a completion result")
            return NativeReply(job_id=binding.job_id, input_sha256=binding.input_sha256,
                               job_package_sha256=binding.job_package_sha256,
                               session_id=session, result=result)
        finally:
            await client.disconnect()
