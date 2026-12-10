# Agent Kit demo for portable native Skills

This experimental application runs a caller supplied local Skill and helper through a typed Agent Kit operation. A Go Workflow owns one Docker runtime. Python Workers stay on the host. The native Claude CLI, Skill files and helpers run inside the runtime. The handler uses `AgentKitClaudeSDKClient` directly. The [fixed skill demo](../native-skill-demo/README.md) remains a separate example with its original pins and behavior.

The application accepts a local plugin directory, workspace files, prompts, model, tools, allowed tools, turn/time limits and relative artifact paths. It returns execution metadata and hashes of declared files. It does not require an order-summary output schema. The two synthetic configurations select an order summary and a line count without a production code change. Their model server is a test fixture that selects real native tools and reads their actual output. It performs no inference.

The [experiment report](EXPERIMENT.md) records the verified source, hosted evidence, local Skill execution, live consumer observations, failure checks and limits.

Both demos consume the [shared support package](../support/README.md). Keep the parent directory when you use this example. `prepare.py` installs that local Python package and passes its source to Docker BuildKit as a named context. Go resolves the shared module through the local module replacement. Each example retains its existing dependency pins and native SDK interface.

## Prerequisites and build

Use Linux, local Docker Engine, Go compatible with `../../../sdk/go.mod`, Python 3.12, uv 0.13.0 and Temporal CLI 1.9.1. Docker commands use `unix:///var/run/docker.sock`. Run these commands from `examples/agent-runtime-integration/agent-kit-demo`:

```bash
python3 prepare.py
go test -count=1 ./...
go vet ./...
.venv/bin/pyright --pythonpath .venv/bin/python
```

`prepare.py` builds unmodified Agent Kit source at `42b79415fe9823ec387ca013af94a9fa0517e37a`. Version 0.15.0 from the package registry predates this source composition and is not a substitute. The hash lock installs integration 0.0.4 (source tag commit `5f920742c9f4055f965bee97b356ba08a0388c0f`), Claude SDK 0.2.168, Temporal Python 1.36.1, MCP 2.2.0 and Pydantic 2.13.4. The native SDK bundles CLI 2.1.301. `.build/runtime.json` records installed versions, source and wheel identity, image digest and package digest. Guest admission checks the actual SDK and CLI versions. These pins apply only to this example.

## Run both synthetic skills

The ordinary qualification command starts local Temporal, the Go owner Worker, the Python Agent Kit Worker and a synthetic model endpoint on an internal Docker network. It runs both configurations and the failure journeys. It retains event receipts, histories, output files and service logs in the selected new directory. Use a unique output directory on every execution.

```bash
.venv/bin/python tests/qualify.py --output /tmp/agent-kit-synthetic-proof
```

Successful reports have different job IDs and artifact schemas. The order fixture writes `result.json`; the line fixture writes `artifacts/lines.json`. The supervisor reads native text/model/tool receipts while the owner Workflow is still running. The test then disconnects and restarts only the consumer with the same persisted identity and root cursor. The command also checks cancellation, missing artifacts, consumer errors, no progress and interrupted-turn repetition. Each test's owner history contains its independent native stop acknowledgement; owned compute must be absent after completion.

## Start and attach separately

Start `temporal server start-dev --headless`, `go run ./cmd/worker`, and `.venv/bin/python run_worker.py` in separate terminals. Set the same `TEMPORAL_ADDRESS` on all participants if you use another local port. Set the same absolute `AGENT_KIT_PAYLOAD_DIR` on all Python participants if you override `/tmp/agent-kit-skills-payloads`.

In another terminal, start the synthetic endpoint and prepare either configuration. The image and package values come from the successful build:

```bash
IMAGE=$(.venv/bin/python -c 'import json; print(json.load(open(".build/runtime.json"))["image"])')
PACKAGE=$(.venv/bin/python -c 'import json; print(json.load(open(".build/runtime.json"))["package"])')
docker --host unix:///var/run/docker.sock network create --internal agent-kit-local
MODEL=$(docker --host unix:///var/run/docker.sock run -d --read-only --network agent-kit-local --network-alias model --mount "type=bind,src=$PWD/tests,dst=/fixtures,readonly" --entrypoint /opt/native-demo/venv/bin/python "$IMAGE" /fixtures/model.py)
.venv/bin/python job.py --config tests/fixtures/orders/job.json --out /tmp/agent-kit-orders
.venv/bin/python app.py start --prepared /tmp/agent-kit-orders/run.json --state /tmp/agent-kit-orders/consumer.json --image "$IMAGE" --package "$PACKAGE" --network agent-kit-local
.venv/bin/python app.py attach --state /tmp/agent-kit-orders/consumer.json --no-progress-seconds 60
```

Read `/tmp/agent-kit-orders/consumer.events.jsonl` from the supervising process during execution. Use `--stop-after 8` on attach for a deliberate consumer-only disconnect. Repeat attach with the same state file to resume. `app.py submit --state ...` repeats only the admission request with its stable update ID, if the original submission reply was lost. It does not create a new owner or new native job.

```bash
.venv/bin/python app.py inspect --state /tmp/agent-kit-orders/consumer.json
docker --host unix:///var/run/docker.sock rm -f "$MODEL"
docker --host unix:///var/run/docker.sock network rm agent-kit-local
```

Run `job.py` with `tests/fixtures/lines/job.json` and a fresh output directory to select the second Skill. Do not reuse a prepared job directory for another job. Preserve its workspace and session until the job and any retained evidence no longer need them.

## Event and consumer contract

`AgentKitConnectionHooks` publishes native events through the supported connection hook. An outside `AgentClient.submit_message` admits the typed `execute` operation. `AgentClient.attach` supplies the consumer stream. A receipt contains `received_at`, application `consumer_id`, admitted `job_id`, agent Workflow/run IDs, `root_resume_offset`, an event hash and the supported Agent Kit envelope. The envelope carries `agent_id`, `turn_id`, `turn_number`, `message_id`, publication timestamp and event payload. Model events carry model interaction IDs. Some lifecycle events have no message ID by definition.

The state file records the application consumer identity and Agent Kit's supported root resume cursor. It is not a server subscription registration. The receipt is flushed before the cursor advances. A consumer crash between these writes can repeat receipts. There is no exactly-once delivery claim. Use event identity/hash and the cursor when handling duplicates. Attach from offset zero in a separate consumer state when full replay is needed. The cursor is a root-stream offset, never a merged display index.

Replay is limited to retained stream data and Temporal history for the bound execution. This example does not truncate streams or Continue-As-New and does not promise unlimited retention. A scalar root cursor can omit detail for a child turn that began before the resume point. That case has no native unavailable marker. A supported unavailable-child marker, when emitted for other cases, remains visible in the retained events. Native Claude subagent events are not fully covered by these hooks. A root cursor does not establish complete nested telemetry or detect every gap.

Consumer states include `attached`, `delivering`, `idle`, `disconnected`, `failed-consumer`, `no-progress`, `complete` and `job-failed`. Consumer failures and job failures are separate. Clean EOF and idle attachment do not prove success. Inspect the Go owner outcome, which includes artifact and cleanup checks. A timeout means inspect the owner and reattach with the saved state. It does not cancel the job. The configurable watchdog bounds connection, attachment and waits for the next root item. No consumer exit stops or deletes compute. No output is forwarded to chat or a public destination. Such delivery requires an explicit application adapter and a selected destination.

## Ownership, credentials and limits

The Connector validates the existing resource and delegates protocol handling to the SDK's `SubprocessConnector`. It never allocates or deletes compute. It confirms native process stop separately from the Go owner's checked deletion. Missing stop acknowledgement, failed collection, native failure, cancellation or failed deletion prevents a successful owner result.

The immutable caller manifest binds options and file hashes. The Go owner checks options against that manifest before allocation. Guest admission checks package and original workspace bytes before launch. Artifacts must be declared relative paths under the workspace. Collection refuses missing paths, symbolic links, overlapping selections, nonregular files and outputs above 5,000 files or 16 MiB in total. Control inputs are bounded below the payload offload threshold; artifact bytes never pass through the Go/Python binding.

`runtime_env_file` supplies explicit native environment values from a private host file mounted separately from the immutable job package. `credentials_file` can stage native credentials in the runtime home. Neither file's contents enters Workflow arguments. Namespace/provider settings are refused in the runtime environment. Workers and Namespace credentials stay outside compute. Local support files can be mounted read only under `/run/support/` through `support_mounts`. This is trusted local execution, not confidentiality from the host operator or a sandbox policy for hostile skills. Callers must select packages, tools and credentials they trust. Event files contain workload content and need that workload's confidentiality policy.

The native process uses UID 1000. Startup gives that UID ownership of the staged credential file and preserves its private mode 0600. The outside Worker must have read access to declared artifacts. Native files retain their UID in the host workspace, so local removal can require privileged file ownership changes when the host UID differs. Compute deletion retains these workspace and session files. Runtime test fixtures restore their own workspace ownership before removal.

Python participants use the plugin's Pydantic converter and one shared local external-storage directory. Local storage has no automatic garbage collection and is not distributed storage. Go exchanges small inline JSON control records only; it does not decode Python offload claims. The cross-language live journeys qualify the actual configured pair.

The native client can repeat an interrupted turn after the last completed turn on retained session/workspace files. Tools, hooks and approval requests can repeat. The fixture's effect is safe to repeat; its separate attempt counter makes repetition observable. Native callback approval checks are not a universal tool sandbox, and a repeated approval may require a fresh decision. This example does not implement general replacement-host recovery, original-call exactly-once effects, cloud allocation or confidential deployment.
