"""Select real native tools and return their observed output without inference."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import threading
from collections import deque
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


def complex_answer(messages: list[dict], nested: bool) -> str | list[dict]:
    """Select actual nested and concurrent tools for local terminal qualification."""
    results = {block["tool_use_id"]: block for message in messages
               if isinstance(message["content"], list) for block in message["content"]
               if block.get("type") == "tool_result"}
    if nested:
        if "toolu_long" in results and "toolu_failure" in results:
            return "Nested tool activity complete."
        return [
            {"type": "tool_use", "id": "toolu_long", "name": "Bash",
             "input": {"command": "for n in $(seq 1 30); do printf 'nested line %s: original multiline output\\n' \"$n\"; sleep 0.08; done; sleep 2", "description": "Print original nested multiline output"}},
            {"type": "tool_use", "id": "toolu_failure", "name": "Bash",
             "input": {"command": "exit 7", "description": "Produce the expected synthetic tool failure"}},
        ]
    if "toolu_skill" not in results:
        return [{"type": "tool_use", "id": "toolu_skill", "name": "Skill", "input": {"skill": "terminal-demo:terminal-flow"}}]
    if "toolu_nested" in results and "toolu_artifact" in results and "toolu_parallel" in results:
        return "Complex fixture complete."
    if "toolu_artifact" in results and "toolu_parallel" in results:
        return [{"type": "tool_use", "id": "toolu_nested", "name": "Agent", "input": {"subagent_type": "general-purpose", "run_in_background": False, "description": "Exercise nested native tools", "prompt": "NESTED_TERMINAL_PROBE: Run the requested local synthetic Bash tools, including the expected error. Return a short completion after both."}}]
    return [
        {"type": "tool_use", "id": "toolu_artifact", "name": "Bash", "input": {"command": "printf 'retained synthetic artifact\\n' > complex.txt; cat complex.txt", "description": "Write the retained synthetic artifact"}},
        {"type": "tool_use", "id": "toolu_parallel", "name": "Bash", "input": {"command": "printf 'parent first\\nparent second\\n'", "description": "Print separate parent multiline output"}},
    ]


def showcase_answer(messages: list[dict], tools: list[dict]) -> tuple[str, str | list[dict]]:
    """Select observable synthetic phases, refusing unexpected actual tool failures."""
    text = '\n'.join(text_of(message['content']) for message in messages)
    results = {block["tool_use_id"]: block for message in messages
               if isinstance(message["content"], list) for block in message["content"]
               if block.get("type") == "tool_result"}
    for identity, result in results.items():
        if result.get("is_error") and (identity != "showcase_bad_sku" or
                "unknown synthetic SKU; valid SKUs: BOLT, PANEL, CABLE" not in text_of(result.get("content", ""))):
            raise ValueError(f"unexpected showcase tool failure: {identity}")

    def call(identity: str, name: str, **arguments: object) -> dict:
        return {"type": "tool_use", "id": identity, "name": name, "input": arguments}

    def catalog(suffix: str) -> str:
        matches = [tool["name"] for tool in tools if tool["name"].endswith("__" + suffix) and "catalog" in tool["name"]]
        if len(matches) != 1:
            raise ValueError(f"expected one actual exposed catalog tool: {suffix}")
        return matches[0]

    helper = "python /job/files/plugin/scripts/report.py"

    def observed_json(identity: str) -> object:
        output = text_of(results[identity].get("content", ""))
        decoder = json.JSONDecoder()
        for index, char in enumerate(output):
            if char in "[{":
                try:
                    value, _ = decoder.raw_decode(output[index:])
                    return value
                except ValueError:
                    continue
        raise ValueError(f"actual showcase tool output contains no JSON: {identity}")

    if any(message["role"] == "user" and "SHOWCASE_READ_REPORT" in text_of(message["content"]).splitlines() for message in messages):
        if "showcase_existing" not in results:
            return "Second turn: read and verify the existing report without rewriting it.", [call("showcase_existing", "Bash", command=helper + " --verify", description="Verify retained report on the second turn")]
        return "Second turn complete: the existing artifact was verified.", json.dumps(observed_json("showcase_existing"), sort_keys=True)
    if "SHOWCASE_RECONCILE" not in text:
        if "showcase_child_rows" not in results:
            return "Nested Agent: inspect stock rows and prices with parallel native Bash tools.", [
                call("showcase_child_rows", "Bash", command="python -c 'import csv,json; print(json.dumps(list(csv.DictReader(open(\"inventory.csv\")))), flush=True)'", description="Inspect actual synthetic stock rows"),
                call("showcase_child_prices", "Bash", command="cat prices.json", description="Read actual synthetic price inputs")]
        return "Nested Agent complete: stock rows and prices were read.", json.dumps({"rows": observed_json("showcase_child_rows"), "prices": observed_json("showcase_child_prices")}, sort_keys=True)
    phases = [
        ("showcase_skill", "Scripted local demonstration using synthetic data. Load the reconciliation skill.", [call("showcase_skill", "Skill", skill="showcase-demo:reconcile")]),
        ("showcase_discover", "Discover workspace files and read the task instructions in parallel.", [call("showcase_discover", "Glob", pattern="*"), call("showcase_readme", "Read", file_path="/workspace/project/README.md")]),
        ("showcase_input", "Read the actual CSV and initial plan in parallel.", [call("showcase_input", "Read", file_path="/workspace/project/inventory.csv"), call("showcase_plan", "Read", file_path="/workspace/project/plan.json")]),
        ("showcase_bad_sku", "Call the local mock catalog with lowercase bolt to demonstrate its expected exact-match error.", None),
        ("showcase_lookup", "Correct the rejected SKU to BOLT and calculate inventory value through local MCP tools.", None),
        ("showcase_edit", "Edit the actual plan to store the corrected exact catalog SKU.", [call("showcase_edit", "Edit", file_path="/workspace/project/plan.json", old_string='"bolt"', new_string='"BOLT"')]),
        ("showcase_agent", "Start a foreground nested Agent to inspect stock rows and prices.", [call("showcase_agent", "Agent", subagent_type="general-purpose", run_in_background=False, description="Inspect synthetic stock inputs", prompt="SHOWCASE_CHILD: inspect inventory.csv and prices.json with parallel native Bash tools; return their actual output.")]),
        ("showcase_report", "Generate the report from actual files with the packaged calculation helper.", [call("showcase_report", "Bash", command=helper, description="Generate stock report with source hashes")]),
        ("showcase_verified", "Recompute the report and source hashes, and read the generated artifact in parallel.", [call("showcase_verified", "Bash", command=helper + " --verify", description="Validate actual report arithmetic and source hashes"), call("showcase_artifact", "Read", file_path="/workspace/project/showcase-report.json")]),
    ]
    for identity, phase, calls in phases:
        if identity not in results:
            if identity == "showcase_bad_sku":
                calls = [call(identity, catalog("lookup"), sku="bolt")]
            elif identity == "showcase_lookup":
                if not results["showcase_bad_sku"].get("is_error"):
                    raise ValueError("expected lowercase catalog lookup to fail")
                calls = [call(identity, catalog("lookup"), sku="BOLT"), call("showcase_value", catalog("inventory_value"))]
            assert calls is not None
            return phase, calls
    return "First turn complete: the generated report was verified.", json.dumps(observed_json("showcase_verified"), sort_keys=True)


def answer(body: dict) -> str | dict | list[dict]:
    """Follow admission, actual skill instructions and the actual helper result."""
    messages = body["messages"]
    all_text = '\n'.join(text_of(message['content']) for message in messages)
    if "SHOWCASE_RECONCILE" in all_text or "SHOWCASE_CHILD" in all_text or "SHOWCASE_READ_REPORT" in all_text:
        return showcase_answer(messages, body.get("tools", []))[1]
    if "COMPLEX_TERMINAL" in all_text:
        return complex_answer(messages, False)
    if "NESTED_TERMINAL_PROBE" in all_text:
        return complex_answer(messages, True)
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


def stream(value: str | dict | list[dict], model: str, tool_only: bool = False, response_id: str | None = None) -> bytes:
    """Encode the scripted answer with the ordinary Anthropic event format."""
    events = [{"type": "message_start", "message": {
        "id": response_id if response_id is not None else "msg_" + uuid.uuid4().hex, "type": "message", "model": model,
        "role": "assistant", "content": [], "usage": {"input_tokens": 1, "output_tokens": 0}}}]
    if not tool_only:
        events.extend([
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Synthetic "}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "progress. "}},
            {"type": "content_block_stop", "index": 0},
        ])
    values = value if isinstance(value, list) else [value]
    reason = "end_turn"
    for index, item in enumerate(values, start=0 if tool_only else 1):
        if isinstance(item, dict):
            block, delta, reason = {**item, "input": {}}, {"type": "input_json_delta", "partial_json": json.dumps(item["input"])}, "tool_use"
        else:
            block, delta = {"type": "text", "text": ""}, {"type": "text_delta", "text": item}
        events.extend([
            {"type": "content_block_start", "index": index, "content_block": block},
            {"type": "content_block_delta", "index": index, "delta": delta},
            {"type": "content_block_stop", "index": index},
        ])
    events.extend([
        {"type": "message_delta", "delta": {"stop_reason": reason}, "usage": {"output_tokens": 1}},
        {"type": "message_stop"},
    ])
    return "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode()


class ModelObservations:
    """Retain bounded HTTP lifecycle facts without request or response content."""

    def __init__(self, max_active: int = 64, max_completed: int = 128):
        """Set retention limits within the fixed wire bounds."""
        if type(max_active) is not int or not 1 <= max_active <= 64:
            raise ValueError("max_active must be between 1 and 64")
        if type(max_completed) is not int or not 0 <= max_completed <= 128:
            raise ValueError("max_completed must be between 0 and 128")
        self.instance_id = str(uuid.uuid4())
        self.hostname = socket.gethostname()[:253]
        self.lock = threading.Lock()
        self.active: dict[str, dict] = {}
        self.completed: deque[dict] = deque(maxlen=max_completed)
        self.max_active = max_active
        self.overflow = 0

    def begin(self, endpoint: str, peer: tuple, response_id: str | None) -> tuple[str, bool]:
        """Register acceptance or count an unrecorded request during overflow."""
        identity, now = str(uuid.uuid4()), time.time()
        record = dict(request_id=identity, endpoint=endpoint, peer_host=str(peer[0])[:45],
                      peer_port=int(peer[1]), response_id=response_id, started_at=now,
                      response_started_at=0.0, last_send_at=0.0, send_generation=0,
                      ended_at=0.0, outcome="open")
        with self.lock:
            tracked = len(self.active) < self.max_active
            if tracked:
                self.active[identity] = record
            else:
                self.overflow += 1
        return identity, tracked

    def update(self, token: tuple[str, bool], event: str) -> None:
        """Record headers or a body write followed by a successful flush."""
        with self.lock:
            now = time.time()
            record = self.active.get(token[0])
            if record is not None:
                if event == "headers":
                    record["response_started_at"] = now
                elif event == "send":
                    record["last_send_at"] = now
                    record["send_generation"] += 1

    def end(self, token: tuple[str, bool], outcome: str) -> None:
        """Close a tracked lifecycle or release its overflow count."""
        with self.lock:
            now = time.time()
            record = self.active.pop(token[0], None)
            if record is not None:
                record.update(ended_at=now, outcome=outcome)
                self.completed.append(record)
            elif not token[1]:
                self.overflow -= 1

    def snapshot(self) -> bytes:
        """Copy facts under the lock and encode less than 64 KiB outside it."""
        with self.lock:
            now = time.time()
            active = [dict(row) for row in self.active.values()]
            completed = [dict(row) for row in self.completed]
            complete = self.overflow == 0
        envelope = dict(source="synthetic-model-http-v1", instance_id=self.instance_id,
                        hostname=self.hostname, observed_at=now, complete=complete)
        while True:
            data = json.dumps({**envelope, "requests": active + completed}, separators=(",", ":")).encode()
            if len(data) < 64 * 1024:
                return data
            if not completed:
                raise ValueError("active observation snapshot exceeds wire bound")
            completed.pop(0)


class Handler(BaseHTTPRequestHandler):
    """Serve only local synthetic messages and token-count probes."""

    def _observe(self, method: str, *args):
        server = self.server
        if not isinstance(server, ModelHTTPServer):
            return None
        registry = server.observation_registry
        if registry is not None and (method == "end" or not server.observation_failed):
            try:
                return getattr(registry, method)(*args)
            except Exception:
                server.observation_failed = True
        return None

    def do_GET(self) -> None:
        """Expose bounded facts; polling never creates request observations."""
        if self.path != "/demo/model-observations":
            self.send_error(404)
            return
        data = self._observe("snapshot")
        if data is None:
            self.send_error(503, "model observations unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_body(self, data: bytes, token) -> None:
        self.wfile.write(data)
        self.wfile.flush()
        if token is not None and data:
            self._observe("update", token, "send")

    def do_POST(self) -> None:
        """Refuse unknown requests and send actual tool-dependent scripted output."""
        token, outcome = None, "failed"
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 2 * 1024 * 1024:
                raise ValueError("request size exceeds the fixture bound")
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError("expected a fixture request object")
            if self.path.split("?")[0] == "/v1/messages/count_tokens":
                token = self._observe("begin", "count_tokens", self.client_address, None)
                data, content_type = b'{"input_tokens":1}', "application/json"
            elif self.path.split("?")[0] == "/v1/messages":
                showcase = any(marker in text_of(body.get("messages", [])) for marker in ("SHOWCASE_RECONCILE", "SHOWCASE_CHILD", "SHOWCASE_READ_REPORT"))
                value = showcase_answer(body["messages"], body.get("tools", []))[1] if showcase else answer(body)
                response_id = "msg_" + uuid.uuid4().hex
                token = self._observe("begin", "messages", self.client_address, response_id)
                print(json.dumps({"answer": value}), flush=True)
                data, content_type = stream(value, body.get("model", "claude"), tool_only=showcase, response_id=response_id), "text/event-stream"
                time.sleep(float(os.environ.get("SYNTHETIC_DELAY_SECONDS", "0")))
            else:
                raise ValueError("unknown fixture endpoint")
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if token is not None:
                self._observe("update", token, "headers")
            showcase = any(marker in text_of(body.get("messages", [])) for marker in ("SHOWCASE_RECONCILE", "SHOWCASE_CHILD", "SHOWCASE_READ_REPORT"))
            if content_type == "text/event-stream" and showcase:
                delay = float(os.environ.get("SHOWCASE_PHASE_SECONDS", "18"))
                if not 0 <= delay <= 30:
                    raise ValueError("showcase phase delay must be between zero and thirty seconds")
                for frame in data.split(b"\n\n"):
                    if frame:
                        self._send_body(frame + b"\n\n", token)
                        if b'"type": "content_block_start"' in frame and b'"type": "tool_use"' in frame and b'"index": 0' in frame:
                            time.sleep(delay)
            slow = "COMPLEX_TERMINAL" in text_of(body.get("messages", [])) or "NESTED_TERMINAL_PROBE" in text_of(body.get("messages", []))
            if content_type == "text/event-stream" and showcase:
                pass
            elif content_type == "text/event-stream" and slow:
                for frame in data.split(b"\n\n"):
                    if frame:
                        self._send_body(frame + b"\n\n", token)
                        if b'"text": "Synthetic "' in frame:
                            time.sleep(5)
                        time.sleep(0.1)
            else:
                self._send_body(data, token)
            outcome = "complete"
        except Exception as error:
            outcome = "disconnected" if isinstance(error, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)) else "failed"
            print(json.dumps({"error": str(error)}), flush=True)
            self.send_error(422, str(error))
        finally:
            if token is not None:
                self._observe("end", token, outcome)


class ModelHTTPServer(ThreadingHTTPServer):
    """Own an optional metadata registry for this model server instance."""

    def __init__(self, server_address, RequestHandlerClass=Handler, *, observe=True,
                 max_active=64, max_completed=128):
        """Bind the fixture server with bounded capture enabled by default."""
        self.observation_registry = ModelObservations(max_active, max_completed) if observe else None
        self.observation_failed = False
        super().__init__(server_address, RequestHandlerClass)


if __name__ == "__main__":
    ModelHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
