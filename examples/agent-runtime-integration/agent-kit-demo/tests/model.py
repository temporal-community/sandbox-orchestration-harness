"""Select real native tools and return their observed output without inference."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import uuid
import time

SCENARIOS = json.loads(Path(__file__).with_name('scenarios.json').read_text())


def text_of(value: object) -> str:
    """Read text from native request content without producing report data."""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "\n".join(text_of(item) for item in value)
    if isinstance(value, dict):
        return text_of(value.get("text", value.get("content", "")))
    return ""


def answer(body: dict) -> str | dict:
    """Follow admission, actual skill instructions and the actual helper result."""
    messages = body["messages"]
    all_text = '\n'.join(text_of(message['content']) for message in messages)
    selected = [value for marker, value in SCENARIOS.items() if marker in all_text]
    if len(selected) != 1:
        raise ValueError('expected one synthetic scenario')
    scenario = selected[0]
    helper_command = scenario['command']
    marker = ""
    start = 0
    for index, message in enumerate(messages):
        if message["role"] == "user":
            text = text_of(message["content"])
            for candidate in (*SCENARIOS, "READ_EXISTING_REPORT", "REPEAT_EFFECT"):
                if candidate in text:
                    marker, start = candidate, index
    if marker not in (*SCENARIOS, "READ_EXISTING_REPORT", "REPEAT_EFFECT"):
        raise ValueError("unrecognized synthetic prompt")
    recent = messages[start:]
    results = {}
    for message in recent:
        content = message["content"]
        if isinstance(content, list):
            for block in content:
                if block.get("type") == "tool_result":
                    if block.get("is_error"):
                        raise ValueError("native tool failed")
                    results[block["tool_use_id"]] = text_of(block.get("content", ""))
    helper_id = "toolu_repeat" if marker == "REPEAT_EFFECT" else "toolu_existing" if marker == "READ_EXISTING_REPORT" else "toolu_helper"
    if helper_id in results:
        output = results[helper_id]
        decoder = json.JSONDecoder()
        for index, char in enumerate(output):
            if char == "{":
                try:
                    result, _ = decoder.raw_decode(output[index:])
                except ValueError:
                    continue
                if isinstance(result, dict) and "job_id" in result and "input_sha256" in result:
                    return json.dumps(result, sort_keys=True)
        raise ValueError("helper output contains no actual report")
    if marker == "REPEAT_EFFECT":
        return {"type": "tool_use", "id": helper_id, "name": "Bash",
                "input": {"command": helper_command, "description": "Repeat the safe fixture effect"}}
    if marker == "READ_EXISTING_REPORT":
        return {"type": "tool_use", "id": helper_id, "name": "Bash",
                "input": {"command": helper_command + " --show", "description": "Read the completed report"}}
    if "toolu_skill" in results:
        instructions = "\n".join(text_of(message["content"]) for message in recent if message["role"] == "user")
        if helper_command not in instructions:
            raise ValueError("actual skill instructions do not supply the packaged helper")
        return {"type": "tool_use", "id": "toolu_helper", "name": "Bash",
                "input": {"command": helper_command, "description": "Run the selected fixture helper"}}
    return {"type": "tool_use", "id": "toolu_skill", "name": "Skill",
            "input": {"skill": scenario['skill']}}


def stream(value: str | dict, model: str) -> bytes:
    """Encode the scripted answer with the ordinary Anthropic event format."""
    events = [{"type": "message_start", "message": {
        "id": "msg_" + uuid.uuid4().hex, "type": "message", "model": model,
        "role": "assistant", "content": [], "usage": {"input_tokens": 1, "output_tokens": 0}}}]
    if isinstance(value, dict):
        block, delta, reason = {**value, "input": {}}, {"type": "input_json_delta", "partial_json": json.dumps(value["input"])}, "tool_use"
    else:
        block, delta, reason = {"type": "text", "text": ""}, {"type": "text_delta", "text": value}, "end_turn"
    events.extend([
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Synthetic progress. "}},
        {"type": "content_block_stop", "index": 0},
        {"type": "content_block_start", "index": 1, "content_block": block},
        {"type": "content_block_delta", "index": 1, "delta": delta},
        {"type": "content_block_stop", "index": 1},
        {"type": "message_delta", "delta": {"stop_reason": reason}, "usage": {"output_tokens": 1}},
        {"type": "message_stop"},
    ])
    return "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode()


class Handler(BaseHTTPRequestHandler):
    """Serve only local synthetic messages and token-count probes."""

    def do_POST(self) -> None:
        """Refuse unknown requests and send actual tool-dependent scripted output."""
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 2 * 1024 * 1024:
                raise ValueError("request size exceeds the fixture bound")
            body = json.loads(self.rfile.read(length))
            if self.path.split("?")[0] == "/v1/messages/count_tokens":
                data, content_type = b'{"input_tokens":1}', "application/json"
            elif self.path.split("?")[0] == "/v1/messages":
                value = answer(body)
                print(json.dumps({"answer": value}), flush=True)
                data, content_type = stream(value, body.get("model", "claude")), "text/event-stream"
                time.sleep(float(os.environ.get("SYNTHETIC_DELAY_SECONDS", "0")))
            else:
                raise ValueError("unknown fixture endpoint")
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except Exception as error:
            print(json.dumps({"error": str(error)}), flush=True)
            self.send_error(422, str(error))


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
