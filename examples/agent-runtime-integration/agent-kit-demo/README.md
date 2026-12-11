# Agent Kit demo for portable native Skills

This experimental application runs a caller supplied local Skill and helper through a typed Agent Kit operation. A Go Workflow owns one Docker job runtime. Docker Compose runs separate Temporal, Go Worker, Python Worker, API/console and synthetic model services. The native Claude CLI, Skill files and helpers run inside the job runtime. The handler uses `AgentKitClaudeSDKClient` directly. The [fixed skill demo](../native-skill-demo/README.md) remains a separate example with its original pins and behavior.

The application accepts a local plugin directory, workspace files, prompts, model, tools, allowed tools, turn/time limits and relative artifact paths. It returns execution metadata and hashes of declared files. It does not require an order-summary output schema. The two synthetic configurations select an order summary and a line count without a production code change. Their model server is a test fixture that selects real native tools and reads their actual output. It performs no inference.

The [experiment report](EXPERIMENT.md) records the verified source, hosted evidence, local Skill execution, live consumer observations, failure checks and limits.

The [evidence checklist](EVIDENCE.md) identifies the tested claims, commands, observed results and limits. The [master checklist](../EVIDENCE.md) compares proof across both demos.

Both demos consume the [shared support package](../support/README.md). Keep the parent directory when you use this example. `prepare.py` installs that local Python package and passes its source to Docker BuildKit as a named context. Go resolves the shared module through the local module replacement. Each example retains its existing dependency pins and native SDK interface.

## What this demo does

The supplied commands run a local synthetic job through the real Agent Kit, Claude SDK, native Claude CLI and Docker harness. The model endpoint returns scripted responses. The CLI executes the selected Skill and helper, produces workspace artifacts, and returns their actual results. No model credentials or paid inference are required for these fixtures.

| Capability | What you can run or observe | Implementation or configuration |
| --- | --- | --- |
| Caller supplied Skills | Select the plugin, files, prompts, tools, limits and artifact paths. The fixtures run an order summary or a line count. | [Job preparation](job.py), [order configuration](tests/fixtures/orders/job.json), [line configuration](tests/fixtures/lines/job.json) |
| Native execution | Run the Claude CLI and Skill helper inside one Docker job runtime. Python and Go Workers run in supporting services or on the diagnostic host. | [Agent Kit handler](native_workflow.py), [Connector](connector.py), [Go owner](workflow.go) |
| Live response and tool events | Read streamed text, Skill/Bash requests, tool results and turn/model events through Agent Kit's attachment API. | [Consumer commands](app.py), [watch instructions](#watch-responses-and-tool-execution), [pinned Agent Kit streaming API](https://github.com/temporal-community/temporal-agent-kit/blob/42b79415fe9823ec387ca013af94a9fa0517e37a/docs/api/README.md) |
| Consumer reconnect | Stop and restart the consumer with its saved identity and root cursor while the job continues. Receipts can repeat after a crash. | [Event and consumer contract](#event-and-consumer-contract), [live qualification](tests/test_live.py) |
| Results and checked cleanup | Inspect the owner result for declared artifact hashes, native process stop and compute deletion. A text response alone does not prove success. | [Go owner](workflow.go), [inspection command](app.py), [experiment evidence](EXPERIMENT.md) |

The [Agent Kit browser console](#agent-kit-browser-console) connects fixture selection to the Go compute owner and shows its native event stream. The host diagnostic commands below use `app.py attach` and standard `tail` or optional `jq`. The demo does not provide general replacement-host recovery, cloud allocation or confidential deployment. See [ownership, credentials and limits](#ownership-credentials-and-limits) before using other workloads.

## Start the Compose console

### Host requirements

The qualified environment is Linux x86_64 with local Docker Engine, including Linux running inside WSL 2. Run the commands in that Linux shell. Windows PowerShell and native macOS execution are not qualified paths for these scripts.

| Install or provide on the host | Requirement |
| --- | --- |
| Repository checkout | Keep `agent-kit-demo`, sibling `support`, and the repository `sdk` directory. Copying this demo directory alone is insufficient. |
| Docker Engine and Docker CLI | Run Linux containers through `unix:///var/run/docker.sock`. The shell user must have access to that socket. Docker Desktop is not required for the qualified local Engine setup. |
| Docker Compose and Buildx/BuildKit | Provide `docker compose`, builds with named additional contexts, and Compose readiness waiting. The legacy `docker-compose` command is not used. |
| Git | Preparation checks out the exact upstream Agent Kit source pin. |
| Go | Use Go 1.26.2 or later, compatible with `../../../sdk/go.mod`. Preparation builds the Go service executable on the host. |
| Python and uv | Provide Python 3.12, `uv` and `uvx` from uv 0.13.0. Preparation creates this demo's `.venv` and installs locked packages. |
| Browser | Use a browser with JavaScript enabled. Local verification exercises Chromium. |
| Network and filesystem | Initial preparation downloads public source, packages and images. Provide writable checkout/build paths and a fresh absolute output path visible to the daemon. |

[Docker Desktop includes Engine, CLI and Compose](https://docs.docker.com/compose/install/), but that alone does not qualify this demo on every platform. On Windows, Docker Desktop's WSL 2 backend is a possible configuration to validate, not a tested substitute for the local Engine setup. It must expose the required Linux socket and preserve daemon-visible paths for job mounts created by the service Workers. Docker Desktop's [Docker VMM mode has no socket inside the WSL distribution](https://docs.docker.com/desktop/features/wsl/#use-docker-from-wsl-distributions-with-docker-vmm), so it does not meet this example's socket contract. Native macOS/Desktop path translation and remote Docker daemons are outside the qualified configuration. A Linux x86_64 virtual machine can keep the checkout, daemon and output in one filesystem namespace.

The daemon must see the same absolute output path as the Linux shell and service containers. [Bind mounts resolve on the daemon host](https://docs.docker.com/engine/storage/bind-mounts/#considerations-and-constraints). Use an output path without spaces or Compose interpolation characters. Preparation refuses an existing output directory. Keep port 18019 available, or select another port during preparation.

Check installed tools and daemon access before preparation:

```bash
git --version
go version
python3 --version
uv --version
uvx --version
docker --host unix:///var/run/docker.sock info
docker compose version
docker buildx version
```

Node, pnpm, the browser asset build, the native Claude CLI and the Temporal server run or build inside containers. They need no separate host installation for the Compose path. The host diagnostic path below additionally needs Temporal CLI 1.9.1. The supplied fixtures need no model account, API key, paid inference or cloud allocation.

### Files and disk space

| Location | Content and lifetime |
| --- | --- |
| Checkout and sibling modules | Demo source, local Skill fixtures, shared support and SDK source. Keep them together. |
| `.build/` | Pinned upstream checkout, built wheel, Go executable and runtime provenance. Preparation creates these files. |
| `.venv/` | The demo's Python environment with locked web/host dependencies. |
| Docker image/build storage | Downloaded base images, native/service images, browser build layers and build cache. |
| Selected output directory | `compose.env`, build logs, identities, `temporal/`, `payloads/`, and `jobs/<job-id>/` with prepared packages, workspaces, artifacts and consumer state. Safe shutdown retains this directory. |
| Tool caches | Git, uv and Go downloads or build caches outside the checkout. Their size depends on existing cache contents. |

No measured minimum RAM or free-disk requirement is established for this experiment. Allow space for image builds, tool caches and retained job output. Repeated qualification retains more evidence. Inspect usage with `docker system df` and `du -sh .build .venv /tmp/agent-kit-console` after preparation. Local payload storage has no automatic garbage collection.

### Build and start

Run these commands from this demo directory. Select a new absolute output directory for every deployment.

```bash
python3 stack.py --output /tmp/agent-kit-console prepare
python3 stack.py --output /tmp/agent-kit-console up
```

Open http://127.0.0.1:18019 in a browser. Select **Order summary (synthetic)** to create the first job. Select **Line count (synthetic)** to create the second. Each selection prepares the supplied configuration, starts `RunSkill` on the Go owner queue, persists its owner/child identities and admits only its typed `execute` operation. The console shows actual `Synthetic progress. ` responses, Skill/Bash inputs, tool results and terminal state. The endpoint scripts model responses; the real native CLI executes the Skills and helpers. Arbitrary chat and runtime configuration edits are disabled. A browser text reply or idle agent alone is not success.

```bash
python3 stack.py --output /tmp/agent-kit-console status
python3 stack.py --output /tmp/agent-kit-console logs
python3 stack.py --output /tmp/agent-kit-console inspect
```

The session list and workflow status show the Go owner outcome. The agent status and event stream still belong to the admitted child. `GET /demo/outcome/<child-workflow-id>` returns the owner's validated artifacts or job failure separately from consumer state. Successful orders produce `jobs/<job-id>/workspace/project/result.json`; lines produce `jobs/<job-id>/workspace/project/artifacts/lines.json`. Keep this output directory for evidence. The API `/health` checks shared payload identity, both worker queues and the synthetic endpoint before submission. Poller freshness has the pinned upstream two minute limit. Compose also checks Temporal readiness. Use `--port 18020` before `prepare` for a separate browser port.

Refresh the same browser session during a running job to reconnect. The console uses its existing persisted stream state and root cursor. This does not create another job or imply cancellation. Close the session with the console stop control to cancel its owner and wait for owner settlement. Browser disconnect, API restart and `compose down` do not establish native cleanup. The event and replay limits below also apply to the browser.

The command client can start either fixture through the same owner-aware API:

```bash
python3 stack.py --output /tmp/agent-kit-console orders
python3 stack.py --output /tmp/agent-kit-console lines
```

For the existing cursor-file consumer, use the generated environment and committed Compose file. Replace `<job-id>` with the admitted job directory:

```bash
docker compose --env-file /tmp/agent-kit-console/compose.env -f compose.yaml run --rm client python app.py attach --state /tmp/agent-kit-console/jobs/<job-id>/consumer.json --stop-after 8
docker compose --env-file /tmp/agent-kit-console/compose.env -f compose.yaml run --rm client python app.py attach --state /tmp/agent-kit-console/jobs/<job-id>/consumer.json
```

Only Go and Python Workers receive the Docker socket. The API, UI, synthetic model and native job receive no socket or Namespace credential. The browser port binds only to loopback. The native network is internal. The service workers share a separate control network with Temporal. Docker control access and trusted host mounts do not provide confidentiality from the host or confinement for hostile code.

### Safe shutdown and interrupted services

```bash
python3 stack.py --output /tmp/agent-kit-console down
```

This disables admission, reconciles every retained admission, requests owner cancellation for active jobs, waits for settlement, records outcomes and checks every admitted job's exact container name for absence before stopping supporting services. A missing consumer file is recovered from the admission's deterministic owner ID and actual Temporal run. An unreadable record, unknown owner or failed recovery returns an explicit unresolved-admission error and leaves controls available. The command retains Temporal data, payloads, jobs, artifacts and logs. A remaining container or failed API call also leaves controls running and reports failure. Inspect `drain.json`, `jobs/*/shutdown-outcome.json` and `services.log`; a settled failed owner remains failed.

After abrupt service loss or a direct Compose down, retain the same output and restart its services with `up`. Inspect its sessions and owner failures, then use the safe `down` command. If its persistent draining marker exists, admission remains disabled. Do not remove evidence or force-delete unrelated containers. Use the admitted job ID and Docker labels to inspect unresolved resources. A restart does not migrate a native connection or prove recovery.

The service Dockerfile builds the unmodified console from the existing Agent Kit source pin and its frozen pnpm lock with pnpm 12.8.2. It does not use a registry Agent Kit release. `requirements-web.txt` preserves every existing host pin and adds only exact FastAPI and annotated-doc versions. Source, wheel, native package/image, service image, Go executable, web lock and Compose digests are retained in `deployment.json`, `build-identity.json` and the build logs. New base images use digest pins in the Dockerfile and Compose file.

Run the deployment probe with `docker compose --env-file /tmp/agent-kit-console/compose.env -f compose.yaml run --rm client python tests/probe_compose.py`. It checks both Skills, actual event delivery, CLI root cursor reconnect, stable admission retry, validated artifacts, owner history and cancellation. It retains each run in a new `probe-*` directory. This API/CLI check complements the real browser journey; it does not replace it.

## Host diagnostic prerequisites and build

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

Use the watch instructions below to read `/tmp/agent-kit-orders/consumer.events.jsonl` during execution. Use `--stop-after 8` on attach for a deliberate consumer-only disconnect. Repeat attach with the same state file to resume. `app.py submit --state ...` repeats only the admission request with its stable update ID, if the original submission reply was lost. It does not create a new owner or new native job.

```bash
.venv/bin/python app.py inspect --state /tmp/agent-kit-orders/consumer.json
docker --host unix:///var/run/docker.sock rm -f "$MODEL"
docker --host unix:///var/run/docker.sock network rm agent-kit-local
```

Run `job.py` with `tests/fixtures/lines/job.json` and a fresh output directory to select the second Skill. Do not reuse a prepared job directory for another job. Preserve its workspace and session until the job and any retained evidence no longer need them.

## Watch responses and tool execution

Agent Kit is already enabled in this example. No extra enable flag is required. `app.py attach` uses `AgentClient.attach` to read the agent stream and save each receipt. It writes events to a file; it does not print them to the terminal.

Follow **Start and attach separately** above. Before the `app.py attach` command, open another terminal and run:

```bash
tail -n +1 -F /tmp/agent-kit-orders/consumer.events.jsonl
```

Keep both `attach` and `tail` running. `tail` prints existing receipts and follows new ones. It waits if the file does not exist yet. To show only the stream offset and event payload, use this alternative if `jq` is installed:

```bash
tail -n +1 -F /tmp/agent-kit-orders/consumer.events.jsonl | jq --unbuffered -c '{offset: .root_resume_offset, event: .event.event}'
```

Watch for `reply_delta` events with response text, `tool_requested` events with Skill or Bash inputs, and `tool_end` events with tool results. Model and turn events show progress around these operations. The synthetic fixture emits `Synthetic progress. ` and selects real native tools. These are scripted model responses, not live model inference. The native Claude CLI executes the Skill and helper inside Docker and returns their actual results.

Press Ctrl+C in the `tail` terminal to stop the display. This does not stop the consumer or job. If `attach` disconnects or reports no progress, inspect the owner and run `attach` again with the same state file:

```bash
.venv/bin/python app.py inspect --state /tmp/agent-kit-orders/consumer.json
.venv/bin/python app.py attach --state /tmp/agent-kit-orders/consumer.json --no-progress-seconds 60
```

The saved cursor resumes stream consumption. Receipts can repeat after a crash. Do not rerun `start` to reconnect. Quiet output, consumer EOF and a tool result do not prove job completion. Use `app.py inspect` to check `owner_status` and the final `result`, which includes artifact and cleanup checks. Wait for the owner to finish before the model/network cleanup commands above. Stop `tail` separately; it continues to wait after the job ends.

The same watch commands work for the line-count configuration or another caller supplied Skill. Replace the state and receipt paths with that job's paths. Event files contain workload content. Keep them local unless their confidentiality policy permits sharing.

### Agent Kit browser console

The Compose path above serves the actual pinned Agent Kit console. `console.py` mounts `create_agent_kit_app` after application routes for fixture discovery, owner admission, child-session lookup, owner outcome and settled cancellation. It reuses upstream attachment, event rendering and agent status. The default upstream session registry excludes children and starts agents directly, so registration or `serve agents.toml` alone cannot preserve this demo's owner contract. Temporal's separate workflow UI does not replace this response display. The [upstream setup guide](https://github.com/temporal-community/temporal-agent-kit/blob/42b79415fe9823ec387ca013af94a9fa0517e37a/README.md#how-the-pieces-run) describes the general server.

The upstream Agent chat pane streams response text, then replaces that item with the final typed operation result. It does not retain every intermediate response as a continuous conversation. Use the Logs pane or the supported terminal event consumer to inspect retained published output. Root-stream and nested-event limits below still apply.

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
