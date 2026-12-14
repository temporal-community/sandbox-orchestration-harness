# Portable Agent Kit execution experiment

This report describes the synthetic local Docker experiment in this directory. It tests caller-selected Skills through a typed Agent Kit operation, with harness-owned compute and an outside live event consumer. It uses real local Skill files and helpers with a scripted model fixture. It uses no paid inference or hosted compute provider.

## Compose browser integration

The demo also supplies separate Compose services for Temporal development, the Go lifecycle Worker, Python Agent Kit Worker, API/console and synthetic model. Native jobs remain dynamically owned by `RunSkill`. `console.py` wraps the pinned FastAPI application and serves the unmodified source-built Agent Kit console. Its application routes preserve owner admission, child membership and owner-aware status/close; upstream routes provide native stream attachment and rendering. The factory has no session callback, and default session discovery excludes children. The existing `AgentApi` frontend injection point is compatible but requires a separate frontend entry; ordinary application route composition avoids that extra build integration.

The [README](README.md#start-the-full-demo) owns runnable build, browser, fixture, diagnostic and safe shutdown commands. Deployment evidence remains in the caller-selected output directory, with fresh project/network/job identities. The exact service and native image identities, locks, Go binary and Compose digest are recorded by preparation. Existing runtime pins, fixed demo runtime code and SDK sources remain unchanged. Shared support contains the custom native capture described below. The host commands remain diagnostic paths. The [evidence checklist](EVIDENCE.md) separates the current local proof from historical hosted results.

## Upstream capabilities and custom integration

The host launcher `stack.py demo` uses this application's existing admission API once, opens the stock console at the admitted child session URL, and runs the existing native terminal observer in the invoking terminal. It waits for a native initialization record and a fresh nonce-correlated stock browser request bound to the same child run. Existing HTTP middleware observes the successful stock SSE attachment without changing the console source. Closed jobs use a separately labeled stock JavaScript status request, not a live stream or uncached historical replay claim. The page uses a same-origin referrer policy to carry the launch identifier; missing or stripped correlation causes an explicit timeout. Observations expire and never control execution. The native endpoint converts a not-yet-created child into retryable HTTP 503. The launcher does not infer readiness from owner admission, start another Claude process, or acquire compute ownership. Its receipt, browser subprocess log and capture remain under the selected deployment output. Browser stream establishment does not prove rendered pixels.

The separate [architecture observer](architecture/README.md) reuses Svelte Flow, the graph library family used by the pinned console. This application supplies its Docker GET collector, identity correlation, event projection, recording/replay and role layout. The full `architecture/demo.py` entry starts its dedicated observer container and opens its browser page before it delegates to the core launcher for execution services and the same job's console/terminal views. The terminal renderer also has a dedicated passive container, attached to the desktop terminal through Compose. Both observers leave the upstream console unchanged. Docker snapshots/events establish resource and network state. Original native records establish application activity. Owner outcomes establish accepted artifacts and cleanup. Configured routes remain distinct from observed transport activity; this view is not packet capture or a new execution owner.

Worker and sandbox cards explain source-defined placement separately from observed processes. Agent Kit, Temporal Workflow and Activity code, the Python Claude SDK integration and `NativeObserverHooks` run outside the job. The native guard, Claude CLI, local Skills/plugins, native agent loop, shell tools and session files run inside it. The supplied job has no Temporal Worker, Workflow implementation, Namespace credential or Agent Kit runtime. These are properties of this example's configuration, not a live scan or a guarantee for arbitrary caller code. Packaged MCP subprocesses run inside; remote MCP servers can run elsewhere.

Named Activity, Signal and Update ports use bounded metadata from the admitted owner and agent histories. A received Signal or accepted Update is a server-recorded fact, not evidence of its sender or a captured network packet. Activity facts retain the scheduled event ID, operation type and task queue when that association is available. Historical backfill and reconnect do not animate as fresh traffic. Partial scans and unavailable sources cannot imply inactivity. Queries do not appear in Workflow history and are explicitly unavailable in this view. Claude prompt `query()` and Temporal `describe()` are not Temporal Queries.

The live graph places logical components inside their observed containers. Workflow placement identifies the registered Worker executor role. Temporal Server retains durable Workflow state; nesting does not prove that a Workflow Task is executing on that CPU. See the [Temporal Worker execution model](https://docs.temporal.io/encyclopedia/architecture/how-temporal-works#worker). Job Execution uses the Go owner's Workflow ID and run; native streams retain their admitted child identity. The guest standard input/output relay stays in the Job Sandbox. The architecture observer's HTTP subscription belongs inside its collector container when that container's identity is observed.

The harness owns compute. The native integration owns communication and turn recovery. Agent Kit owns typed operations and standard events. This application owns admission, artifact acceptance, original-record publication and the decision that cleanup is proven.

### Service and container architecture

This diagram applies only to the Agent Kit experiment. Each service box is a separate Compose container. The Go owner creates each native job container dynamically; Compose does not directly manage its lifetime. The two Workers and the architecture collector receive the host Docker socket. The terminal observer has no socket.

```mermaid
flowchart TB
    Browser["Host browser<br/>Pinned upstream console"]
    Desktop["Host terminal<br/>Compose TTY attachment"]
    ArchitecturePage["Host browser<br/>Runtime Architecture State"]
    HostCLI["Host diagnostic commands"]
    subgraph Services["Compose supporting services"]
        API["API and console container<br/>Admission, membership, outcome"]
        Go["Go Worker container<br/>RunSkill compute owner"]
        Py["Python Worker container<br/>Agent Kit and transport Activities"]
        Temporal["Temporal container<br/>Workflow history and streams"]
        Model["Synthetic model container<br/>Scripted local responses"]
        Client["Optional diagnostic client container"]
        Observer["Terminal observer container<br/>curses and Rich, passive HTTP client"]
        Architecture["Architecture observer container<br/>Docker GET collector and built Svelte Flow page"]
    end
    subgraph Jobs["Dynamic native containers, internal model network"]
        Native["One job container per admitted job<br/>Claude CLI, Skill files, helpers"]
    end
    Socket["Host Docker socket"]
    Disk["Host backed deployment storage<br/>Packages, workspace, native home,<br/>launch archives, payloads, Temporal data"]
    Browser <-->|"Loopback HTTP, mapped events"| API
    Observer <-->|"Control network HTTP, original-record replay"| API
    Desktop <-->|"Docker TTY attachment, no new Claude execution"| Observer
    ArchitecturePage <-->|"Loopback HTTP and SSE"| Architecture
    Architecture -->|"Read only scoped Docker API"| Socket
    Architecture <-->|"Native records and bounded admitted history metadata"| API
    Observer --> Disk
    Architecture --> Disk
    HostCLI --> API
    Client --> API
    API -->|"Start existing RunSkill owner"| Temporal
    Go <-->|"Go task queue and owner history"| Temporal
    Py <-->|"Agent and private connection queues, streams"| Temporal
    API <-->|"Admitted session attachment and outcome"| Temporal
    Go -->|"Allocate, inspect, validate, delete"| Socket
    Py -->|"Admitted exec, native stop observation"| Socket
    Socket --> Native
    Py <-->|"SDK structured input and output via docker exec"| Native
    Native <-->|"Anthropic protocol, no inference"| Model
    Go --> Disk
    Py --> Disk
    Native <-->|"Job specific workspace and native home mounts"| Disk
    Temporal --> Disk
```

Control and data have different owners. Browser creation enters the existing Go owner before native execution starts. The Python Worker drives the SDK connection to that admitted container. Response and tool records return through Agent Kit and the supplemental topic described below. Artifacts return through the Go owner's validation path. A displayed native result does not establish artifact acceptance, process stop or container deletion. Storage is local to this deployment; the diagram does not imply replicated backup or confidentiality from the host.

This table identifies the supplied components and the application code that connects them. **Custom** means code supplied by this example or its shared support package, not a capability supplied by upstream Agent Kit or `ai-integrations`. Reusing an upstream interface does not make the application behavior an upstream guarantee. The pinned versions and source identities appear under [Pins and limits](#pins-and-limits).

| Capability | Upstream component reused | Custom code and responsibility | Execution or storage location | Proven behavior and recovery limit |
| --- | --- | --- | --- | --- |
| Native Claude execution | Claude Agent SDK 0.2.168 and bundled CLI 2.1.301 | [Native handler](native_workflow.py) supplies the admitted Skill, prompts, tool options and limits. | CLI, Skill and helper execute inside the dynamic Docker job container. | Synthetic tests execute the real CLI and helpers. Model responses are scripted; no real inference narration is proven. |
| Native protocol connection | `temporalio-claude-agent-sdk==0.0.4` supplies `Connector`, `SubprocessConnector` and transport Activities; Claude SDK supplies `Transport`. | [HarnessConnector and HarnessTransport](connector.py) validate the job binding, attach through `docker exec -i`, delegate protocol I/O and require native stop proof. | Python Worker is outside the job; Docker exec carries protocol input/output to the CLI inside it. | The existing SDK transport is reused. The Docker binding and exact-resource checks are custom. This is structured native output, not a recording of the interactive terminal screen. |
| Compute allocation and deletion | The repository's harness SDK supplies provider/compute APIs; Docker supplies local containers. | [Go owner](workflow.go) orders allocation, typed child execution, artifact checks, native stop and checked deletion. | Go Worker controls the dynamic job through the host Docker socket. | Owner success requires the checks. Worker or infrastructure loss can leave cleanup pending; deletion alone is not native stop proof. |
| Job and package admission | Native CLI supports plugin/Skill files. | [Job preparation](job.py), connector and shared runtime support bind package, job, resource and launch identities and check staged bytes. | Prepared package and workspace use host-backed deployment storage mounted where needed. | Local fixtures prove admitted files reach the selected runtime. These checks do not prove hostile-code confinement or confidentiality from the host. |
| Supporting service packaging | Docker Engine and Compose supply container/network/mount primitives. | [Compose configuration](compose.yaml) and [stack lifecycle](stack.py) package Temporal, Workers, API, model and diagnostic client with readiness and drain behavior. | Separate supporting containers; native jobs are created dynamically by the Go owner. | Local synthetic stack is qualified. Compose is confined to this demo. Safe shutdown retains output; a bare Compose stop does not prove job cleanup. |
| Browser console | Pinned, unmodified upstream Agent Kit console and FastAPI application factory. | [Application routes](console.py) implement fixture admission, Go owner creation, child-session membership, owner outcome and settled cancellation. | Browser on host; API/console in its supporting container. | The default upstream registry excludes child workflows and starts agents directly. Custom application routes preserve this demo's owner contract. The console is not a custom fork. |
| Published agent events | `AgentKitConnectionHooks`, `AgentClient.attach` and upstream stream rendering. | [Native handler](native_workflow.py) connects hooks; [consumer](app.py) saves attributed event receipts and its cursor. | Hooks publish through the Python Worker and Temporal; API serves the browser stream. | Text and Skill/tool activity are observed before completion. These are mapped Agent Kit events, not a complete copy of every native protocol record. |
| Agent Kit consumer reconnect | Upstream attachment accepts the supported root resume cursor. | [Consumer state](app.py) retains consumer/job identity, receipts and cursor; application routes reconnect the admitted child. | Temporal retains execution/stream data; the output directory holds CLI receipt/state files. | Reattachment does not require a new job. Receipts can repeat; a scalar root cursor can omit nested detail and does not detect every gap. |
| Native capture and replay | SDK transport exposes native user writes; `ConnectionHooks.on_message` exposes parsed output. SQLite supplies local transactions. | **Custom:** [capture service](native_capture.py) retains original envelopes, stable identities, per-run commit cursors, gap state and a terminal checkpoint. | Python Worker writes `telemetry/capture.sqlite3` outside the disposable job container. The console serves admitted exact-run capture through its native HTTP route. | Committed records survive job deletion and a Worker restart on the same retained disk. Capacity or storage failures degrade optional capture explicitly. No replicated backup, unlimited retention or replacement-host recovery is supplied. |
| Plain native transcript formatting | Python standard library only. | **Custom:** [claude_transcript.py](../support/native_runtime_support/claude_transcript.py) extracts completed native text/tool content and labels other records. | Optional standalone diagnostic command for bare native JSONL, separate from execution. | It does not consume the capture database or HTTP envelope directly. CLI stderr and the interactive terminal screen are outside the structured message capture. |
| Native message observation | `ConnectionHooks.on_message(message, query_context)` receives parsed native output before Workflow delivery. | **Custom:** `NativeObserverHooks` captures original output/context JSON and preserves the stock mapper. A Worker-owned task drains best-effort intake or retries explicitly required mirrors. | Local canonical capture; `required` also uses `native_claude_records_v1` on the admitted exact Workflow run. | Optional policies add no Workflow Signals. Required observation can fail execution by policy. The stock SDK's own publication remains awaited. Stdout bytes discarded by its parser are unavailable. |
| Temporal primitive ports | Public exact-run history APIs expose Activity events, received Signals and accepted Updates. | **Custom:** [history projection](primitive_history.py), the admitted console route and architecture collector retain bounded operation metadata and event cursors. | Console reads known owner/agent histories; the architecture container consumes its HTTP projection. | Query calls, rejected requests and every Activity retry attempt are outside this history view. No new telemetry Workflow, Signal or Update is created to draw a connector. |
| Visible explanations and thinking | Agent Kit maps native `text_delta` to `ReplyDelta` and `thinking_delta` to `ThoughtSummaryDelta`. | The browser uses stock mapping. The terminal reconstructs original supplied text/thinking and keeps protocol metadata separate. | Existing Agent Kit stream, original-record topic and local native capture. | The scripted endpoint supplies `Synthetic progress.` and fixture results, with no real thinking text. The phrase appears in native records. Synthetic unit inputs cover exposed thinking mapping only. No real model narration is proven. |
| Claude Code terminal emulation | Python curses supplies layout and keys; Rich supplies terminal cell wrapping. The native SDK exports structured records, not its interactive screen. | **Custom:** `support/claude_terminal` reconstructs native blocks and renders supplied conversation text, nested activity, errors, collapsible details and dim JSON. | Dedicated passive container reads the admitted HTTP extension; the host terminal attaches through Compose TTY. Optional host diagnostic use remains. No second execution runner starts. | Content and reconnect qualification uses actual captures and terminal snapshots. Capture status remains separate from the conversation. Exact native rendering, all future versions and full child Workflow replay are not guaranteed. |
| Native session recovery | Claude CLI session facilities and the existing Temporal integration participate in turn recovery. | [Job preparation](job.py) retains the native home/workspace; the application binds recovery to retained compute/session identity. | Host-backed `jobs/<job-id>/workspace/`, including native home/session files, is mounted into the job runtime. It is separate from the Worker's `native/` archive. | Interrupted-turn tests recover on retained compute/session storage. An interrupted turn and its tools/hooks can repeat. The viewer JSONL is not used as the CLI's execution checkpoint. General replacement-host recovery is not proven. |
| Workflow recovery | Temporal supplies durable Workflow history, Activity execution and replay. | [Go owner](workflow.go) and [native handler](native_workflow.py) define application sequencing and failure policy. | Temporal service persists development data under the deployment's `temporal/` directory. | Workflow durability does not make every local file write transactional. Host/disk loss, service backup/restore and distributed transcript recovery are outside this qualification. |
| Artifact validation | Harness/provider APIs expose the owned resource; files are produced by native tools. | [Go collection boundary](workflow.go) and shared support check declared paths, file kinds, bounds and digests before owner success. | Artifacts remain in the host-backed job workspace; the owner returns bounded metadata. | Both fixtures have validated artifacts and checked job deletion. A native result, quiet stream or viewer completion is not sufficient proof of owner success. |
| Host-independent transcript recovery | No replicated transcript store is selected in this example. | **Not implemented:** replicated archive, host replacement, migration and backup/restore qualification. | Native capture, observer files and execution session files remain on the selected local deployment disk. | Local transactional capture is not a distributed transcript service. Storage loss can remove records; unknown or missing observations must not be displayed as complete. |

Three records serve different purposes: Claude session files support native execution recovery; the custom JSONL archive supports inspection and display; Temporal history and Agent Kit streams support their own execution and event-replay contracts. No shared cursor or transaction binds all three. Keep the selected deployment output directory to retain the local files. See [Native Claude output in a terminal](README.md#native-claude-output-in-a-terminal) for replay commands and [EVIDENCE.md](EVIDENCE.md) for the tests that support each claim.

## Claude terminal emulation boundary

The required terminal view observes the same Claude Code execution that Agent Kit already drives. The Go owner retains allocation and deletion. The native CLI and tools remain inside its sandbox. `AgentKitClaudeSDKClient`, transport Activities and the Connector retain control of execution. A terminal observer must not start another agent, resume a second interactive execution, replace the SDK channel with a pseudoterminal, or acquire job lifecycle authority.

The pinned integration exposes two different hook interfaces. Workflow `TransportHooks` has five callbacks. Each receives the reserved private Task Queue string, not the native message. Activity `ConnectionHooks.on_message(message, query_context)` receives the native output dictionary and query context before Workflow delivery. The observer uses this Activity boundary and then calls the stock Agent Kit mapper. The [integration change](https://github.com/temporalio/ai-integrations/pull/759) and [Agent Kit adoption](https://github.com/temporal-community/temporal-agent-kit/pull/360) describe this division. Five hooks does not mean five listeners, services or connections.

| Workflow TransportHook | Current use | Responsibility and limit |
| --- | --- | --- |
| `before_connect` | No application callback | The Go owner and admission code prepare compute and files instead. |
| `before_write` | No application callback | SDK input transport remains unchanged. |
| `on_message` | Active upstream Agent Kit callback | Agent Kit restores its current message identity from stream context. This callback does not receive the output dictionary. |
| `after_turn` | No application callback | This demo does not install a turn snapshot or upload callback. |
| `after_close` | No application callback | Owner cleanup does not depend on a hook that cannot run after private Worker loss. |

Thus, one of the five Workflow hooks is active through upstream composition and zero custom Workflow callbacks are configured. The custom `NativeObserverHooks.on_message` is a separate Activity hook, installed per connection by [runtime.py](runtime.py). It captures original output and opaque query context, isolates optional observation failures, and calls `super().on_message` to preserve standard events. Only required observation adds mirror acknowledgement and supervised retry. The stock mapper retains its own awaited publication behavior; optional policies add no publication dependency. Native Claude tool hooks and `include_hook_events` are a third mechanism. They are not these five callbacks. The pinned [Agent Kit client](https://github.com/temporal-community/temporal-agent-kit/blob/42b79415fe9823ec387ca013af94a9fa0517e37a/python/temporal_agent_kit/ai_sdks/claude_agent_sdk/_agent_kit_client.py#L261) installs the Workflow callback; [native_observer.py](native_observer.py) owns custom observation.

The supplied observation path is:

```mermaid
flowchart LR
    CLI["Dynamic job container<br/>Existing Claude Code process"]
    SDK["Python Worker container<br/>Connector and transport Activities"]
    Hook["ConnectionHooks.on_message<br/>Original record and query context"]
    Events["Existing Agent Kit publication<br/>Mapped text, thinking and tools"]
    Console["Existing upstream browser console"]
    Supplement["Existing Workflow Stream<br/>native_claude_records_v1 topic"]
    API["Console application route<br/>Admitted session and exact run"]
    Terminal["Terminal observer container<br/>Original content and collapsible details"]
    Archive["Deployment telemetry SQLite<br/>Bounded canonical capture and cursor"]
    Publisher["Required observation only<br/>Exact-run acknowledgement and retry"]
    CLI -->|"Structured native output"| SDK
    SDK --> Hook
    SDK -->|"Original sent user input"| Archive
    Hook --> Events
    Events --> Console
    Hook -->|"Original parsed output, optional capture"| Archive
    Archive --> Publisher
    Publisher -->|"Bounded retry while original run is open"| Supplement
    Archive -->|"Versioned capture cursor and completeness state"| API
    Supplement -->|"Legacy Workflow Stream source"| API
    API -->|"Original record envelopes over HTTP"| Terminal
```

The explicitly required mirror uses public exact-run `WorkflowStreamClient`, typed `topic` and `flush` APIs from the installed Temporal SDK. It shares the existing Workflow Stream and finite execution Signal capacity with Agent Kit and does not extend the closed `AgentStreamItem` union. `disabled`, `best-effort` and `durable` never send extra mirror Signals. Fresh optional capture records report `mirror_state=disabled`; historical records retain their stored mirror status. Stock `AgentClient.attach` reads mapped turn events, not this supplement. The HTTP native route checks admission and binds the exact child run. `source=capture-v1` selects the local canonical capture, with a contiguous per-run commit cursor, stable observation identities and explicit capture/mirror states. Omitted source retains the legacy Workflow Stream cursor; these cursor spaces are not interchangeable. Original sent user prompts come from actual SDK transport writes. Output records come from the connection hook. Native session/parent IDs remain in the original payload.

The canonical capture survives a Worker restart on the same retained disk. Required publication can retry while the original Workflow run is open. A closed Workflow cannot accept new mirror Signals, so committed capture replay remains authoritative after closure. A capture seal and a caught-up mirror describe different facts. The endpoint drains the committed tail before successful completion; its final `next_offset` equals the delivered capture cursor. Storage failure, a missing seal or a known gap cannot be represented as a complete transcript. This local store is not replicated storage and does not establish replacement-host recovery.

The legacy topic can contain fewer records than the canonical capture when mirror delivery fails. Draining that topic does not establish a complete native transcript. Its endpoint preserves the legacy global cursor and reports incomplete when capture or mirror completeness is unknown. Use `source=capture-v1` for authoritative local replay.

| Observation policy | Execution behavior | Retention and delivery |
| --- | --- | --- |
| `disabled` | Additional native capture and publication are disabled. Stock Agent Kit handling remains. | No native observer completeness claim. |
| `best-effort` | Bounded queued local capture adds no Workflow Signals. Capture failure does not interrupt stock handling. | Volatile queue contents can be lost. Known loss marks capture incomplete. Mirror is disabled. |
| `durable` (default) | Commit native observations locally without extra Workflow Signals. Local capture failures preserve execution and degrade completeness. | Committed records survive a Worker restart on retained storage. Mirror is disabled; use canonical HTTP replay. |
| `required` | Mandatory local capture and remote acknowledgement can fail execution and consume execution Signal capacity. | The exact-run mirror retries while delivery is possible. Choose this policy only when observation is an execution requirement. |

The capture limits are 1 MiB per record, 16 MiB of record payload per run, a 64 MiB SQLite database and at most 1,024 run identities. SQLite can also use a rollback journal bounded by database size. Best-effort intake holds at most 128 bounded records. Recovery marks unsealed runs incomplete and expires records older than 24 hours. A finite shutdown drain leaves unsent committed records for restart. These limits do not guarantee uninterrupted execution, bounded storage and lossless observation through every storage failure. Optional policies preserve execution and report incomplete or unknown observation when capture cannot be established.

The stock Agent Kit mapping is selective. Its native assistant tool-request handler explicitly skips records with a `parent_tool_use_id`. Its text, thinking and tool events are useful but do not preserve every native record or all terminal presentation state. Native Claude subagent records and Agent Kit child Workflow streams are distinct sources of hierarchy. The terminal must retain their identities rather than assume one maps directly to the other.

`AgentClient.attach` replays and follows the existing session. Its scalar root resume offset can omit child detail during a child turn; upstream recommends replay from zero for every child event. The legacy supplement cursor shares that global log and can skip stock event offsets. The new capture cursor counts committed native observations only. Consumers bind source, child and run before resuming, reconstruct saved JSONL, and reject source mixing or conflicting replay. Neither path establishes complete Agent Kit child Workflow replay, host replacement or unlimited retention. Legacy Workflow Stream replay requires retained history and an available query Worker after completion.

The handler enables public `forward_subagent_text` and `include_hook_events`. The former forwards native child text/thinking as well as tool records. Agent Kit already forces partial messages and defaults unspecified thinking to summarized adaptive thinking. The pinned subprocess parser can discard malformed final stdout JSON with only a debug log. The supplement cannot diagnose that lower-layer loss. CLI stderr is also outside this capture.

The presentation target is the supplied content in a layout close to the actual pinned Claude Code terminal. Supplied assistant text, exposed thinking, Skill/tool results, final JSON and errors retain their content. No application narration or adapter headings belong in the conversation. Collapse and dim styling do not discard source data. The model name and CLI version come from native initialization; the viewer formats the model identifier for display. The fixtures request Sonnet 4.6 but use a scripted endpoint. They cannot prove real model narration. Exact chrome, animation, spacing and compatibility with arbitrary future CLI versions are not qualified.

### Prior art

| Candidate | Maturity and fit | Disposition |
| --- | --- | --- |
| [Pinned integration hooks](https://github.com/temporalio/ai-integrations/tree/5f920742c9f4055f965bee97b356ba08a0388c0f/python/claude_agent_sdk) and [Agent Kit connection hooks](https://github.com/temporal-community/temporal-agent-kit/blob/42b79415fe9823ec387ca013af94a9fa0517e37a/python/temporal_agent_kit/ai_sdks/claude_agent_sdk/_agent_kit_connection_hooks.py) | Existing experimental APIs in the installed source composition. They observe native records and publish standard events. | Reuse execution, observation and supported delivery. Verify a supplement for omitted native detail. Do not fork upstream. |
| [Native Claude SDK transport](https://github.com/anthropics/claude-agent-sdk-python) and bundled CLI | Installed SDK 0.2.168 runs CLI 2.1.301 in structured mode. Actual local terminal output supplies a presentation reference. | Retain execution and compare the required renderer with the actual terminal. Interactive attach/resume is not a proven passive observer of the running SDK connection. |
| [Loupe](https://github.com/marktoda/loupe) and [claude-replay](https://github.com/tanghong123/claude-replay) | Source and README review only; no version, license or runtime qualification is recorded for adoption. Each supplies a separate transcript presentation. | Reference possible rendering and replay techniques. Neither is accepted as an exact renderer for the pinned CLI. Do not install or run unreviewed code. |

## Verified source and evidence

The reviewed source is commit [`d3ce53f247b27e4400e2b99c43cf23c2603f187e`](https://github.com/temporal-community/sandbox-orchestration-harness/commit/d3ce53f247b27e4400e2b99c43cf23c2603f187e). Both hosted workflows finish successfully on that exact head:

- [Pull request checks](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48584430412): SDK, Agent Kit and fixed native Skill jobs pass.
- [Push checks](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48584412753): the same three jobs pass.

Each Agent Kit job executes 20 tests with zero skips. Its synthetic evidence artifact contains event receipts, supervisor observations, histories, output files, service logs and actual runtime metadata. These runs qualify the named revision. They do not qualify later source changes. The [workflow definition](../../../.github/workflows/tests.yml) owns CI commands. The [README](README.md) supplies build and ordinary execution instructions.

## Execution boundary

The Go owner Workflow allocates one Docker container through the harness SDK. An outside Python Agent Kit Worker handles the typed `execute` operation. Its handler uses `AgentKitClaudeSDKClient` directly. It does not expose the fixed demo's Workflow as one opaque tool.

Each box marked **container** runs separately. The browser runs on the host. Compose starts supporting services; the Go owner creates each job container dynamically. The first view shows control and placement.

```mermaid
flowchart TB
    Browser["Host browser<br/>Pinned upstream Agent Kit console"]

    API["console container<br/>Fixture admission and upstream API"]
    Temporal["temporal container<br/>History, task queues and streams"]
    Go["go-worker container<br/>Compute owner and provider Activities"]
    Python["python-worker container<br/>Typed agent and transport Activities"]
    Client["client container, on demand<br/>Diagnostic probes and event consumer"]
    Docker["Host Docker Engine<br/>Local control socket"]
    Job["Dynamic job container<br/>Native CLI, Skill, helper and workspace"]

    Browser <-->|"Fixture request, events and owner outcome"| API
    API <-->|"Start owner, submit execute, attach"| Temporal
    Client -->|"HTTP probes"| API
    Client <-->|"CLI stream attachment"| Temporal
    Temporal <-->|"Owner tasks and results"| Go
    Temporal <-->|"Agent tasks, results and events"| Python
    Go -->|"Create, control and delete"| Docker
    Python <-->|"Attach native protocol"| Docker
    Docker <-->|"Container lifecycle and docker exec"| Job
```

Arrows show logical exchanges and their data. Workflow and Activity work passes through Temporal; the Workers do not call each other directly. The Go Worker, Python Worker and architecture observer receive the Docker control socket. The observer uses it to read lifecycle state; the socket grants host Docker control access and is not a restricted capability. The native terminal has no socket mount.

The second view follows live data after the Go owner creates the job and starts its Python child. Native protocol traffic uses Docker exec through the transport Activities shown above.

```mermaid
sequenceDiagram
    participant Browser as Host browser
    participant API as console container
    participant Temporal as temporal container
    participant Python as python-worker container
    participant Job as Dynamic job container
    participant Model as model container

    Browser->>API: Attach with job and cursor
    API->>Temporal: Attach root stream
    Python->>Job: Query via transport Activities
    loop Native model and tool steps
        Job->>Model: Messages and tool results
        Model-->>Job: Scripted text or tool request
        opt Response requests a tool
            Job->>Job: Invoke Skill or Bash helper
        end
        Job-->>Python: Native text, tools and results
        Python->>Temporal: Publish native hook events
        Temporal-->>API: Root stream events
        API-->>Browser: Display text and tools
    end
```

The browser submits a fixture selection. The API prepares its files and starts the Go owner. The owner allocates compute and starts the typed Python agent. Native text and tool events return through transport Activities, Agent Kit hooks and the persisted stream to the browser or CLI consumer. The owner separately checks native stop, validates declared artifacts and confirms owned deletion before it returns success.

The diagram shows the main execution and result paths. The API, Workers and diagnostic client also share the deployment's payload directory. Temporal data uses its own persistent subdirectory. The [README disk layout](README.md#files-and-disk-space) lists these locations.

Both Temporal Workers, SDK orchestration, the Connector and the consumer remain outside the job container. The native CLI, plugin, helper and writable workspace run inside it. The Connector validates and attaches to the owner's existing resource. It does not allocate or delete compute. Namespace credentials remain outside compute. Explicit native credentials use a separate private file, outside the immutable package and Workflow arguments.

## Local Skills and returned artifacts

The caller manifest selects plugin files, workspace and support files, prompts, model/tool options and declared artifact paths. The owner checks that configuration against the admitted manifest before allocation. Guest admission checks package and original workspace bytes before launch.

Two configurations exercise different local Skills without production code changes:

| Configuration | Native instruction and helper | Output |
| --- | --- | --- |
| [Orders](tests/fixtures/orders/job.json) | [Order-summary Skill](tests/fixtures/orders/plugin/skills/order-summary/SKILL.md) runs its packaged Python helper against `input.json` | `result.json`, containing the input-bound order summary |
| [Lines](tests/fixtures/lines/job.json) | [Line-count Skill](tests/fixtures/lines/plugin/skills/line-count/SKILL.md) runs its packaged Python helper against `notes.txt` | `artifacts/lines.json`, containing the line report |

The fixture model selects real native Skill and Bash calls and returns observed helper output. It does not calculate a substitute result. The application returns execution metadata and bounded declared file hashes. It has no fixed order-summary result schema. Collection rejects missing paths, symbolic links, overlapping selections, nonregular files and outputs beyond the configured bounds. Artifact bytes do not cross the small Go/Python control binding.

## Live publisher and supervising consumer

`AgentKitConnectionHooks` publishes supported native text/model/tool events. The outside application uses `AgentClient.submit_message` and `AgentClient.attach`. Receipts bind the application job and consumer to the agent Workflow/run and supported turn/message attribution. Model events retain their model interaction identity.

For each Skill, the live test starts an outside supervising process that reads receipt files during execution. Retained `supervisor-read.json` records show `owner_status: RUNNING` with text, model and tool events already read. This establishes caller observation before owner completion. A successful final report alone is not the streaming proof.

The consumer persists its identity and the supported root resume cursor. The reconnect test stops and restarts only that consumer, then checks the retained identity, cursor and native launch. It does not restart the owner or launch another native process. Receipt flush precedes cursor advancement; a crash between those writes can repeat receipts.

Consumer failure and bounded no-progress checks leave the job running. A consumer timeout directs the caller to inspect the owner and reattach. Idle attachment and clean EOF do not prove success. The application inspects the Go owner's terminal result separately. Output stays local; chat or public forwarding requires an explicit application adapter.

## Failure, repetition and shutdown evidence

The ordinary [qualifier](tests/qualify.py) exercises both Skills and the failure journeys through the documented environment. Tests cover consumer reconnect/failure/no progress, cancellation, missing artifacts, actual payload conversion/storage and cross-language binding, failed native-stop acknowledgement, interrupted native turns and outside Worker loss. An incomplete admission test recovers the existing owner after consumer persistence fails, then drains its actual container. A test-only Docker CLI wrapper refuses deletion of one exact owned container after native completion; the owner must fail and retain the container until explicit fixture containment. Separate admission and artifact tests exercise malformed or changed bindings, unsafe paths and invalid package configuration. Persistent admission recovery failures refuse teardown and leave the control services available.

Interrupted-turn tests retain the same compute, native session and workspace. A repeat-safe fixture effect remains correct while a separate attempt counter makes repeated execution observable. Tools, hooks and approvals can repeat. These checks do not establish exactly-once external effects or general replacement-host recovery.

The owner requires a matching native process-stop observation, then independently deletes its owned compute through the harness. A missing stop acknowledgement cannot become success merely because deletion succeeds. Native failure, invalid artifacts, cancellation or failed cleanup prevents a successful owner result. Unavailable Workers, Docker or Temporal can leave cleanup pending; fallback fixture removal is not a valid owner shutdown acknowledgement.

The separate SDK job requires fresh execution, initialization ownership, attachment cleanup and retained replay cases. Hosted-provider allocation is disabled. Replay fixtures and fake endpoint checks do not establish live hosted-provider behavior.

## Pins and limits

Preparation builds unmodified Agent Kit source `42b79415fe9823ec387ca013af94a9fa0517e37a`. Its built version label is 0.15.0; the registry release with that label predates this composition and is not a substitute. Installed integration 0.0.4 corresponds to source `5f920742c9f4055f965bee97b356ba08a0388c0f`. The other pins are Claude SDK 0.2.168, bundled CLI 2.1.301, Temporal Python 1.36.1, MCP 2.2.0 and Pydantic 2.13.4. Retained runtime metadata records actual source, installed versions, wheel, image and package identities. Wheel and image identities can differ between builds.

The [event and consumer contract](README.md#event-and-consumer-contract) owns replay details. Root replay can repeat receipts or omit nested detail. Native subagent coverage is incomplete. A scalar root cursor does not detect every gap or establish complete nested telemetry.

This is trusted local execution. The host SDK and Workflow processing can see content. Local payload storage is single-host storage, with no automatic garbage collection. Runtime credentials can be available to native code. The experiment does not prove hostile-code confinement, confidentiality from the host operator, overall security superiority, distributed recovery or confidential deployment.

Native execution, subprocess transport, hooks and Agent Kit streams already exist upstream. The [parent guide](../README.md) explains the integration contribution: one harness compute owner, admitted resource/package/job/process/artifact identity, separate native-stop and deletion proof, and outside consumer supervision. The custom archive has the narrower guarantees in the ownership table. The passive terminal observer adds content reconstruction and presentation through existing connections. Additional coding-agent execution, real model calls and hosted-provider qualification are separate work.
