# Agent Kit demo for portable native Skills

This experimental application runs a caller supplied local Skill and helper through a typed Agent Kit operation. A Go Workflow owns one Docker job runtime. Docker Compose runs separate Temporal, Go Worker, Python Worker, API/console and synthetic model services. The native Claude CLI, Skill files and helpers run inside the job runtime. The handler uses `AgentKitClaudeSDKClient` directly. The [fixed skill demo](../native-skill-demo/README.md) remains a separate example with its original pins and behavior.

The application accepts a local plugin directory, workspace files, prompts, model, tools, allowed tools, turn/time limits and relative artifact paths. It returns execution metadata and hashes of declared files. It does not require an order-summary output schema. The two synthetic configurations select an order summary and a line count without a production code change. Their model server is a test fixture that selects real native tools and reads their actual output. It performs no inference.

The [experiment report](EXPERIMENT.md) records the verified source, hosted evidence, local Skill execution, live consumer observations, failure checks and limits. Its [upstream/custom ownership table](EXPERIMENT.md#upstream-capabilities-and-custom-integration) identifies each reused component, the custom glue, storage location and recovery guarantee.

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

## Start the full demo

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
| Interactive desktop | Provide a Linux terminal with color support and a graphical browser opener. The terminal renderer and architecture asset build run inside their dedicated images. |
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

The stock console and architecture asset builds, terminal renderer, native Claude CLI and Temporal server run or build inside containers. The normal Compose journey needs no host Node.js or Rich environment. The host diagnostic path below additionally needs Temporal CLI 1.9.1. The supplied fixtures need no model account, API key, paid inference or cloud allocation.

### Files and disk space

| Location | Content and lifetime |
| --- | --- |
| Checkout and sibling modules | Demo source, local Skill fixtures, shared support and SDK source. Keep them together. |
| `.build/` | Pinned upstream checkout, built wheel, Go executable and runtime provenance. Preparation creates these files. |
| `.venv/` | The demo's Python environment with locked web/host dependencies. |
| Docker image/build storage | Downloaded base images, native/service images, browser build layers and build cache. |
| Docker named volumes | The Python Worker owns pending native delivery in `native-outbox`. The terminal API owns canonical replay in `native-archive`; terminal viewer receipts use `native-receipts`. Compose prefixes these names with the prepared project. Safe shutdown retains these volumes. Viewing and reconnecting use HTTP, not host files. |
| Selected output directory | `compose.env`, build logs, identities, `temporal/`, `payloads/`, and `jobs/<job-id>/` with prepared packages, workspaces, artifacts and consumer state. Safe shutdown retains this directory. |
| Tool caches | Git, uv and Go downloads or build caches outside the checkout. Their size depends on existing cache contents. |

No measured minimum RAM or free-disk requirement is established for this experiment. Allow space for image builds, tool caches and retained job output. Repeated qualification retains more evidence. Inspect usage with `docker system df` and `du -sh .build .venv /tmp/agent-kit-console` after preparation. Local payload storage has no automatic garbage collection.

### Build and start

Run these commands from this demo directory. Select a new absolute output directory for every deployment.

```bash
python3 stack.py --output /tmp/agent-kit-console prepare
```

Run the full demo from an interactive Linux terminal with a graphical browser:

```bash
python3 architecture/demo.py --output /tmp/agent-kit-console
```

The full command starts the dedicated architecture observer container first, waits for its Docker/event sources and browser connection, then starts the execution services and the selected job. The opening graph can show its own observer container before execution services exist. It opens the stock Agent Kit console and attaches the dedicated terminal container to the current desktop terminal for that same job. The default workload is the four minute reconciliation suite. The graph uses separate directed model request and response observations; the synthetic model service returns scripted Anthropic API responses to the real Claude Code process, which executes the tools inside the sandbox. No paid inference runs. Use `--fixture orders`, `--fixture lines` or `--fixture complex` for a shorter fixture. `--session agent-kit-REPLACE_WITH_JOB_ID-native` reconnects to an existing admission. The architecture collector continues after the native terminal closes. Its receipt-bound container can be stopped after job cleanup with:

```bash
python3 architecture/demo.py --output /tmp/agent-kit-console --stop-observer
```

The core two-view command remains available for the browser and terminal journey:

```bash
python3 stack.py --output /tmp/agent-kit-console demo --fixture orders
```

The `demo` command starts or reuses the prepared Compose services, admits one job, opens the stock Agent Kit browser console for that job, and displays the same session in the current terminal. Before opening the terminal, it waits for both the native initialization record and a successful stock browser stream attachment for the exact child run. A fresh launch identifier binds the browser request to this invocation. It checks the packaged terminal and desktop browser before admission. Use `--fixture lines`, `--fixture complex` or `--fixture showcase` for the other supplied configurations. The long lived terminal container hosts its ingress/replay API on port 8002. The Python Worker posts original records to it on the control network. The viewer runs through Docker exec in that container and reads its local API. It has no Docker socket, SDK runner or model credentials. The browser uses the host port from `deployment.json`. `BROWSER` selects the graphical browser opener. Opener output goes to a separate log and cannot corrupt the terminal display.

The launcher retains its session, browser URL, container capture path, command, browser observation mode and error in `observers/<job-id>-launcher.json`. Q exits only the attached viewer; ingress and archive service remain running. In Runtime Architecture State, the terminal service sits below/right of Agent Kit Application. Its ingress connector represents observed POST activity from the SDK connection role. The architecture collector reads native replay independently from the terminal API. Closing the viewer does not stop ingestion, the job or the collector. The [architecture guide](architecture/README.md) explains the source and activity limits. To reopen both views without another admission, use the exact child Workflow ID from that receipt:

```bash
python3 stack.py --output /tmp/agent-kit-console demo --session agent-kit-REPLACE_WITH_JOB_ID-native
```

If the native child does not exist yet, the native endpoint returns retryable HTTP 503. The launcher waits up to 60 seconds for native initialization and then up to 60 seconds for browser observation. It reports other HTTP failures, wrong session/run/launch identities and incomplete output. A completed job uses a separately labeled observation of the stock page's JavaScript status request because the upstream console does not attach a new live stream for a closed session. That mode proves page execution, not uncached historical chat replay or rendered pixels. A launch failure leaves the job under the existing Go owner's control. Inspect the retained opener log, reconnect with the same identity, or use safe shutdown; do not submit a replacement job to recover a display.

The following browser-only path and existing `orders`/`lines` host commands remain available for diagnostics. Start its prepared services with `python3 stack.py --output /tmp/agent-kit-console up`.

If the desktop opener cannot start a browser from WSL, select an installed graphical Linux browser with `BROWSER`, for example `BROWSER='chromium --new-window %s'`. The launcher records opener output and refuses to declare both views ready without a fresh browser observation. This selection changes the desktop display only; it does not select a model or execution owner.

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

### Native Claude output in a terminal

This demo supplies a passive Claude terminal observer, a plain diagnostic adapter and an Agent Kit event consumer. The observer shows original supplied content with a Claude Code style layout and collapsible details. The [experiment](EXPERIMENT.md#claude-terminal-emulation-boundary) explains hooks, boundaries and limits. Normal viewing uses the container-owned API; host file inspection is optional.

After starting a fixture, set `JOB` to its admitted job ID. The versioned native endpoint replays committed capture records and follows new records:

```bash
JOB=replace-with-the-admitted-job-id
curl --no-buffer "http://127.0.0.1:18019/demo/native/agent-kit-$JOB-native?source=capture-v1&from_offset=0"
```

The Worker commits pending native input/output to its private named volume and delivers it asynchronously to the terminal API. The terminal API owns canonical JSONL replay in a separate named volume and acknowledges committed records. No host transcript file is required for viewing or reconnecting. HTTP rows contain original native messages inside a versioned envelope. Status rows report capture completeness separately from optional Workflow Stream mirror delivery. A missing seal, storage gap or interrupted capture is not a complete transcript. Retain the deployment's named volumes after shutdown; removing them removes their local replay data.

The packaged viewer saves each attachment's reconstruction receipt under `/receipts/<job-id>-<launch-id>.jsonl` in the terminal receipt volume. Each attachment replays the existing run from zero into a fresh receipt. It never opens the Worker's outbox. API clients resuming at a nonzero offset must send the archive status `source_id`. The standalone [plain adapter](../support/native_runtime_support/claude_transcript.py) remains available for bare native JSONL diagnostics, separate from this versioned HTTP envelope. Its [mapping reference](../support/README.md#standalone-native-claude-transcript-adapter) describes that format. Host diagnostic files are optional and are not part of the container viewing/reconnect path.

Preparation defaults to `--telemetry-policy durable`. `durable` commits native records locally; `best-effort` uses bounded queued capture. Both use canonical HTTP replay with `mirror_state=disabled` and add no Workflow Signals. `disabled` omits additional native capture. Only `required` publishes the additional exact-run Workflow Stream mirror and can fail execution when mandatory capture or publication fails. Disabled capture cannot supply the native terminal journey. The [experiment](EXPERIMENT.md#claude-terminal-emulation-boundary) defines the storage and delivery boundaries. The stock SDK retains its own publication behavior.

The terminal preserves supplied native text, tools, results and exposed thinking with close presentation. It does not capture Claude Code's interactive screen. The synthetic model supplies scripted responses. Native completion does not prove artifact validation or cleanup; inspect the Go owner separately. Q exits only the viewer.

### Optional terminal observation prototype

The separate `support/claude_terminal` package reads original native records through the admitted session's HTTP extension. Normal Compose launch packages Python 3.12, Linux `curses` and locked Rich dependencies in the terminal image. The commands in this section provide an optional host diagnostic environment. It needs no Docker socket, model credential or listening port. Keep the sibling support directory on disk. This is a read only display, not an interactive Claude execution client. It preserves supplied content with a similar layout; exact native terminal rendering and arbitrary future CLI versions are not promised.

From this demo directory, install the optional environment:

```bash
uv venv --python 3.12 ../support/.terminal-venv
uv pip install --python ../support/.terminal-venv/bin/python --require-hashes -r ../support/claude_terminal/requirements.txt
```

Use `stack.py demo` above for the concurrent journey. For a manual diagnostic attachment, start a fixture, set `JOB` to its returned job ID, and run this command in a Linux terminal after its native child is ready:

```bash
JOB=replace-with-the-admitted-job-id
PYTHONPATH=../support ../support/.terminal-venv/bin/python -m claude_terminal --source capture-v1 --url http://127.0.0.1:18019 \
  --session "agent-kit-$JOB-native" --capture "/tmp/agent-kit-$JOB-observation.jsonl"
```

Ctrl+O toggles details. P toggles original protocol records. F follows the latest output. Arrow and page keys scroll. Q exits only the observer. JSON and protocol values use dim styling. The capture retains original output and separate input records. Native message/block/session/parent identities govern reconstruction. Unsupported content remains in the separate protocol view. Unknown versions remain unqualified.

For another host diagnostic attachment, use the same session and a new empty capture path. The unchanged shared viewer cannot send the archive generation required for nonzero API resume, so reusing a nonempty receipt for live attachment is refused. The container launcher selects a fresh receipt automatically and replays the existing job from zero without another admission or CLI execution. For offline inspection of a saved host diagnostic receipt, use:

```bash
PYTHONPATH=../support ../support/.terminal-venv/bin/python -m claude_terminal --replay "/tmp/agent-kit-$JOB-observation.jsonl"
```

The observer recognizes repeated delivery by native observation identity in both sources. It retains each raw source offset for replay and displays an identical observation once. Distinct observations with equal text remain distinct. Sequence gaps, conflicting replay, receiver truncation and reader failures are errors. `source ended` does not prove owner success. Inspect `/demo/outcome/agent-kit-$JOB-native` and use safe shutdown below. The SDK parser can discard malformed stdout tails before the hook; the observer cannot diagnose bytes that never reach it. Local reconnect covers native nested Agent activity on this connection, not every Agent Kit child Workflow or replacement host. The model and CLI version in the header come from native initialization. These fixtures request Sonnet 4.6 but use scripted local responses, not real inference.

The additional `tests/fixtures/complex/job.json` configuration requests nested Agent activity, parallel Bash calls, long multiline output and an expected tool error. Select **Terminal qualification (synthetic)** in the console, or POST `{"agent_workflow_type":"complex"}` to `/api/sessions`. It uses the same Go owner and admission path. Its scripted stream pauses between partial text deltas to permit interruption tests. The two ordinary fixture commands remain unchanged. The model performs no inference.

### Four minute reconciliation suite

```bash
python3 stack.py --output /tmp/agent-kit-console demo --fixture showcase
```

This opt-in suite runs the packaged reconciliation Skill with native Glob, Read, Edit, Agent and Bash tools and a local mock MCP catalog over standard input/output. It deliberately requests lowercase `bolt`, receives the catalog's exact-match error, retries with `BOLT`, corrects the plan, inspects files in a nested agent, and generates `showcase-report.json`. A second turn reads and verifies that retained report without rewriting it. The expected inventory value is 16,200 cents. The helper computes the report from actual files and validates source hashes; the mock catalog supplies only synthetic data.

The model selects tools through scripted responses and performs no inference. Scheduling delays make the suite take about four minutes. Intermediate model responses contain tool calls only, with no phase narration or simulated reasoning. The stock console shows actual tool activity and computed final results. The native terminal preserves the supplied records. Close and reconnect only the observer to watch the same sandbox execution continue. The [suite instructions](tests/fixtures/showcase/plugin/skills/reconcile/SKILL.md) describe the workload. Inspect the separate owner outcome and artifact hashes after completion, then use safe shutdown below.

The Go and Python Workers and the architecture collector receive the Docker socket. The collector uses a read only Docker API allowlist; a socket mount itself is not a security boundary. The console, terminal observer, synthetic model and native job receive no socket or Namespace credential. Browser ports bind only to loopback. The native network is internal. The service workers share a separate control network with Temporal. Docker control access and trusted host mounts do not provide confidentiality from the host or confinement for hostile code.

### Live architecture view

The optional [architecture observer](architecture/README.md) shows the container, sandbox and native process lifecycle beside these two views. Build its page with Node.js 22 or later and npm, then start the observer before the stack if you want to capture service startup:

```bash
npm --prefix architecture ci
npm --prefix architecture run build
AGENT_KIT_PROJECT=$(python3 -c 'import json; print(json.load(open("/tmp/agent-kit-console/deployment.json"))["AGENT_KIT_PROJECT"])')
python3 architecture/observer.py --project "$AGENT_KIT_PROJECT" --console-url http://127.0.0.1:18019 \
  --port 18032 --record /tmp/agent-kit-console/architecture.jsonl
```

Open http://127.0.0.1:18032. This host observer reads Docker and application events; it does not allocate compute or control jobs. It is separate from the stock Agent Kit console. Its legend distinguishes sustained observation channels, receiving source data, Temporal services and Temporal SDK workers. Configured potential routes and ended connections are absent from the live graph; network membership and past observations remain in evidence and history. Network membership alone does not establish packet traffic. Stop it with Ctrl+C after owner cleanup.

### Safe shutdown and interrupted services

```bash
python3 stack.py --output /tmp/agent-kit-console down
```

This disables admission, reconciles every retained admission, requests owner cancellation for active jobs, waits for settlement, records outcomes and checks every admitted job's exact container name for absence before stopping supporting services. A missing consumer file is recovered from the admission's deterministic owner ID and actual Temporal run. An unreadable record, unknown owner or failed recovery returns an explicit unresolved-admission error and leaves controls available. After owner settlement, shutdown checks each passive terminal's project, service and prepared image identity, stops its exact container ID, then removes all Compose services including profiled observers. A terminal identity mismatch leaves controls available. The command checks that no deployment container remains and retains Temporal data, payloads, jobs, artifacts and logs. A failure after service removal is reported explicitly. Inspect `drain.json`, `jobs/*/shutdown-outcome.json` and `services.log`; a settled failed owner remains failed.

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

Watch for `reply_delta` events with response text, `tool_requested` events with Skill or Bash inputs, and `tool_end` events with tool results. Model and turn events show progress around these operations. The ordinary order and line fixtures emit `Synthetic progress. ` and select real native tools. The showcase suite uses tool calls without intermediate narration. These are scripted model responses, not live model inference. The native Claude CLI executes the Skill and helper inside Docker and returns their actual results.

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
