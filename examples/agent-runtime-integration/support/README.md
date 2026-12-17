# Shared native runtime support

This provisional package supplies the common integration used by the two [native runtime examples](../README.md). It is not a public stable API. The Go module has no new runtime dependencies. The Python package uses the standard library and imports neither Temporal nor Agent Kit. Each demo keeps its own pinned native SDK adapter.

## Setup and checks

Run `python3 prepare.py` from either demo directory. The command installs this local Python distribution into that demo's environment. Docker BuildKit receives this directory as the `runtime_support` named build context. Both images include the same support source in their immutable package inventory. No source is copied into a demo directory. Keep the parent support directory when you use either example.

Run these checks from this directory after the fixed demo's setup:

```bash
GOWORK=off go test -count=1 ./...
GOWORK=off go vet ./...
../native-skill-demo/.venv/bin/python -m unittest discover -s tests -v
../native-skill-demo/.venv/bin/pyright --pythonpath ../native-skill-demo/.venv/bin/python native_runtime_support/contracts.py native_runtime_support/docker.py native_runtime_support/claude_transcript.py tests/types/valid.py
```

`tests/types/invalid.py` must produce four Pyright errors. `GOWORK=off go test -tags contractnegative ./testdata/negative` must fail compilation with four type errors. These fixtures reject a base binding used as a prepared job, a process-stop result used as compute deletion, unsupported operation input and invalid artifact values. `testdata/wire.json` supplies the common flat JSON values for Go and Python. Each demo's ordinary checks remain required. Shared unit tests do not replace actual native Skill execution.

## Responsibilities

| Responsibility | Before | Current owner |
| --- | --- | --- |
| Controller, lifecycle policy, initialization, Activity routing | Harness SDK | Existing harness SDK, unchanged |
| Resource and caller-job identities | Two Go/Python definitions | `contracts.go` and `native_runtime_support/contracts.py`; the job binding extends the fixed binding and preserves its flat wire shape |
| Bounded local Docker execution, configuration hash and inspection | Two providers and Connectors | `docker.go`, `contracts.go` and `native_runtime_support/docker.py`; demo providers retain network, image, mount and workload policy |
| Native package/version checks | Two guest implementations | `native_runtime_support/admission.py` with each demo's required file set |
| Guest launch, exclusive attachment, descendant stop and opaque byte relay | Two guest implementations | Shared `guard.py` and `control.py`; demo launch preparation supplies the fixed environment or admitted caller job |
| Native protocol and connection lifetime | Native SDK with demo decorators | Existing public `SubprocessConnector` and native SDK; separate old process and current Transport decorators retain remote stop proof |
| Native stop and compute deletion | Repeated provider and owner checks | `VerifyStop` returns `ProcessStop`; `Delete` returns `ComputeDeletion`. Demo owners still sequence child settlement, native stop, collection and compute deletion |
| Output return | Fixed inline report or caller-declared files | Shared artifact descriptors and bounds; fixed owner retains its independent report calculation, Agent Kit retains host workspace retrieval |
| Operations, hooks, events, recovery and supervision | Agent Kit and application | Unchanged Agent Kit client/hooks and application consumer; no shared agent loop or event protocol |

## Standalone native Claude transcript adapter

[`native_runtime_support/claude_transcript.py`](native_runtime_support/claude_transcript.py) converts native Claude `stream-json` records into readable text. It uses only the Python standard library. It imports neither Claude SDK, Temporal nor Agent Kit. You can inspect and run this one file without installing the support package. It does not render Agent Kit events or reproduce Claude Code's interactive terminal interface.

Run this command from the support directory with Python 3.12 or later:

```bash
python3 native_runtime_support/claude_transcript.py < testdata/claude-native.jsonl
```

The input file is a synthetic mapping example. Its text is not a recorded model response. For a saved native capture, use:

```bash
python3 native_runtime_support/claude_transcript.py < native.jsonl > transcript.txt
```

After installation, `python -m native_runtime_support.claude_transcript` exposes the same stdin/stdout interface. Invalid JSON, a non-object record or a record without a native `type` exits nonzero with the line number. Agent Kit receipt envelopes are refused. Python exceptions for malformed known content also prevent a successful conversion.

| Native input | Extraction and display |
| --- | --- |
| `assistant` or `user`: `message.content` string | Preserve the text and add a role label. |
| Content block `text` | Preserve `text`, including whitespace and Unicode. Add a newline between separate blocks. |
| Content block `thinking` | Preserve the supplied `thinking` text with a label. |
| Content block `tool_use` or `server_tool_use` | Display the native tool name and ID. Format its actual `input` value as JSON. |
| Content block `tool_result` | Display `tool_use_id`, error status and the original `content`, including nested text blocks. |
| `result` | Display native status and `result` or `errors`. Retain repeated final text. This status does not prove owner success or cleanup. |
| `stream_event` | Omit partial display events. Render text from the completed assistant message once. The raw capture retains partial records. If a run ends before a complete message, partial text is available only in the raw capture. |
| Other content blocks or records | Display their JSON values. Do not silently drop unsupported content. |

`render_message` owns the mapping. `record_message` writes and flushes the native JSON value and its rendered text to caller-owned streams. JSON values are preserved; native wire whitespace is not. CLI stderr and input protocol writes are outside this output reader. The file paths, permissions and process lifetime belong to the caller. I/O errors propagate. There is no cursor, duplicate suppression, terminal control emulation or new agent loop in this module. Captures can include prompts, tool arguments, file content and other workload data.

The Agent Kit demo captures native input and parsed output with its separate observation policy before Agent Kit maps output messages. The Python Worker retains pending JSONL delivery records in its own Docker volume and posts them to the Native Terminal Observer API. That API owns the canonical JSONL archive in a separate volume. The passive viewer reads the API and saves received envelopes in a third volume. Attachment and reconnect require no host transcript path. The [demo experiment](../agent-kit-demo/EXPERIMENT.md#claude-terminal-emulation-boundary) defines capture policies, delivery and recovery limits. The fixed demo does not use this observer.

Run the focused standard-library checks from this directory:

```bash
python3 -m unittest discover -s tests -p test_claude_transcript.py -v
```

## Optional Claude terminal observer

The separate `claude_terminal` directory contains a passive observer for the Agent Kit demo. `transcript.py` owns native identity reconstruction. `display.py` owns presentation mappings and uses Rich for terminal cell wrapping. `__main__.py` owns the admitted HTTP reader, saved JSONL and curses terminal controls. It imports no harness SDK, Agent Kit or Claude execution client. It is separate from the installed runtime support package and the fixed demo's execution path.

Install the optional observer from this directory:

```bash
uv venv --python 3.12 .terminal-venv
uv pip install --python .terminal-venv/bin/python --require-hashes -r claude_terminal/requirements.txt
PYTHONPATH=. .terminal-venv/bin/python -m claude_terminal --help
PYTHONPATH=. .terminal-venv/bin/python -m unittest discover -s claude_terminal/tests -v
```

Keep `claude_terminal/`, its locked requirements and this environment on disk for host diagnostics. The packaged demo uses a separate terminal container. The [Agent Kit README](../agent-kit-demo/README.md#optional-terminal-observation-prototype) supplies startup, both fixtures, attachment, reconnect, saved replay and safe shutdown commands. The packaged observer selects canonical `capture-v1` records from the admitted native HTTP endpoint. The legacy source retains the typed Workflow Stream mirror used by required observation. Both sources retain raw offsets and recognize identical observations by native record identity; conflicting identity reuse remains an error. This observer has no allocation or job control operation.

The observer targets supplied content and a layout close to pinned Claude Code 2.1.301. It displays native text, exposed thinking, final JSON, concise tools and nested activity. Ctrl+O opens original details; P opens protocol records. Unknown versions report an error. Exact native chrome, animation and arbitrary future versions are not qualified. The plain adapter remains an independent diagnostic path.

## Existing tools and selection

| Source pin | Capability and decision |
| --- | --- |
| [Harness SDK](https://github.com/temporal-community/sandbox-orchestration-harness/tree/54a010c833c9cb557cea4fb9a453c70d12e96f9e/sdk) | Reuse ProviderStatus, provider policy, controller and ownership checks. Local Docker labels, package identity and native launch stop still require this integration. Do not add another compute owner. |
| [Fixed Claude integration](https://github.com/temporalio/ai-integrations/tree/7607956c80b945891e3aa96eff9fde3dcdb9f326/python/claude_agent_sdk) | Reuse public SubprocessConnector and its ClaudeCodeProcess protocol. Keep a narrow close lock because the old protocol permits concurrent Activity attempts. Delegate input synchronization to Claude SDK 0.2.168. |
| [Current Claude integration](https://github.com/temporalio/ai-integrations/tree/5f920742c9f4055f965bee97b356ba08a0388c0f/python/claude_agent_sdk) | Reuse Transport, public SubprocessConnector, hooks and recovering client. Keep the separate adapter required by this pinned interface. after_close cannot establish remote stop when its private Worker is lost. |
| [Agent Kit](https://github.com/temporal-community/temporal-agent-kit/tree/42b79415fe9823ec387ca013af94a9fa0517e37a/python/temporal_agent_kit/ai_sdks/claude_agent_sdk) | Reuse AgentKitClaudeSDKClient and AgentKitConnectionHooks. Retain typed operations, approvals and streams in their SDK/application owners. |
| [Temporal custom transport sample](https://github.com/temporalio/samples-python/tree/c687cd265289b17f78f7cfe65926b2785a9a3064/claude_agent_sdk_plugin/plugin_with_custom_transport) | Reference its public subprocess delegation and native plugin/Skill use. Its hooks allocate their own Docker Sandbox, which would conflict with this harness owner. |
| [Docker Sandboxes and kits](https://docs.docker.com/ai/sandboxes/customize) | Reference existing workload and environment packaging. Moving these Engine examples to sbx changes compute, network, credentials and setup. Retain existing Engine behavior and package admission. Do not build a general kit replacement. |
| [Rivet Sandbox Agent](https://github.com/rivet-dev/sandbox-agent/tree/e8609761eb76448dcc01a74f01a82b80fc360c5a/sandbox-agent) | Reference its process/session APIs. Its server, ACP translation and session recreation/event replay add another authority and do not preserve this native resume and consumer cursor contract. Do not adopt it for this extraction. |

The selected dependencies are experimental and have different APIs. The source pins and existing tests establish the compared interfaces. These choices retain the current runtime and maintenance boundary; they do not claim that other tools lack native execution or process management.

## Contract and failure behavior

`Binding` identifies the exact container, job, queue, configuration, image and native package. `JobBinding` also identifies the immutable caller package and original input. Python external decoding refuses unknown, missing, empty and invalid identity fields. Docker admission checks actual image, state and owner labels. Providers check the full harness status before command or deletion. Each attachment gets a new launch identity. A stale launch cannot stop its replacement, and another attachment is refused while the previous stream or native descendants remain active.

Typed controls select identity assignment, status, launch and stop observation. The guest still refuses unknown controls. Controls carry data through base64 JSON; the byte relay does not parse the native agent protocol. Neither the Connector nor the guest allocates or deletes compute.

Python Docker controls retain a 15 second command timeout and a 1 MiB response limit. Go commands retain finite caller budgets and 1 MiB output bounds; provider start retains 60 seconds and deletion retains 30 seconds. Owner observations retain their existing timeouts and disconnected cleanup on cancellation. An observation timeout leaves the outcome unknown. Ambiguous provider mutations remain nonretryable. A lost create reply permits only reconciliation of the exact owned name and binding. It does not permit a second allocation.

Native result, connection close, native process absence and compute absence are separate facts. Failed or unknown native stop, collection or deletion prevents a successful owner result. The fixed example retains its bounded inline JSON report and independent expected result. Agent Kit collection retains declared canonical paths, regular files only, no symlinks or overlapping selections, 5,000 files and 16 MiB total. Its package inventory has a separate 64 MiB bound. Collection occurs after native stop. Host file races and hostile-code confinement are not qualified by these local checks.

## Extension boundary and limits

Another adapter can reuse provider-independent identities and admission without importing Claude interfaces. An adapter must supply its actual protocol, launch and shutdown behavior and prove it against its selected runtime. No Codex or hosted-provider compatibility is established here. The two examples remain the only runners.

The native CLI, Skill, helper, hooks and subprocesses run inside the runtime; Go/Python Workers and the supervising consumer run outside. The fixed fixture uses an internal network. Agent Kit uses the selected network and admits explicit runtime environment and optional native credentials. These are trusted local examples. They do not establish credential secrecy from the host, unrestricted egress safety, resistance to hostile Skills or overall security superiority. See each demo's experiment report for retained baseline observations and limits.
