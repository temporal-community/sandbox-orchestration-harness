# Portable Agent Kit execution experiment

This report describes the synthetic local Docker experiment in this directory. It tests caller-selected Skills through a typed Agent Kit operation, with harness-owned compute and an outside live event consumer. It uses real local Skill files and helpers with a scripted model fixture. It uses no paid inference or hosted compute provider.

## Compose browser integration

The demo also supplies separate Compose services for Temporal development, the Go lifecycle Worker, Python Agent Kit Worker, API/console and synthetic model. Native jobs remain dynamically owned by `RunSkill`. `console.py` wraps the pinned FastAPI application and serves the unmodified source-built Agent Kit console. Its application routes preserve owner admission, child membership and owner-aware status/close; upstream routes provide native stream attachment and rendering. The factory has no session callback, and default session discovery excludes children. The existing `AgentApi` frontend injection point is compatible but requires a separate frontend entry; ordinary application route composition avoids that extra build integration.

The [README](README.md#start-the-full-demo) owns runnable build, browser, fixture, diagnostic and safe shutdown commands. Deployment receipts remain in the selected output directory. Native replay and pending delivery use separate Docker named volumes, with fresh project/network/job identities. The exact service and native image identities, locks, Go binary and Compose digest are recorded by preparation. Existing runtime pins, fixed demo runtime code and SDK sources remain unchanged. Demo-local code owns native capture and delivery; shared support supplies the unchanged terminal renderer. The host commands remain diagnostic paths. The [evidence checklist](EVIDENCE.md) separates the current local proof from historical hosted results.

## Upstream capabilities and custom integration

The host launcher `stack.py demo` admits one job, opens the stock console and attaches the viewer inside the terminal API container. It waits for native initialization and a fresh nonce-correlated stock browser attachment for that exact child run. Closed jobs use separately labeled page status observation. Missing correlation times out. No second Claude process starts. Launcher receipts/logs remain in deployment output; native replay and viewer receipts belong to Docker named volumes. Browser attachment does not prove rendered pixels.

The separate [architecture observer](architecture/README.md) reuses Svelte Flow, the graph library family used by the pinned console. The application supplies Docker collection, correlation, projection, recording/replay and role layout. Its full entry starts the architecture container/page before execution services, then opens the same job's stock console and native viewer. The terminal API and viewer share a separate long lived container. Docker facts prove resources, native records prove activity and owner outcomes prove artifacts/cleanup. Configured routes do not prove traffic.

Worker and sandbox cards explain source-defined placement separately from observed processes. Agent Kit, Temporal Workflow and Activity code, the Python Claude SDK integration and `NativeObserverHooks` run outside the job. The native guard, Claude CLI, local Skills/plugins, native agent loop, shell tools and session files run inside it. The supplied job has no Temporal Worker, Workflow implementation, Namespace credential or Agent Kit runtime. These are properties of this example's configuration, not a live scan or a guarantee for arbitrary caller code. Packaged MCP subprocesses run inside; remote MCP servers can run elsewhere.

Temporal ports distinguish client requests from task delivery. Signal, Update, Query and task completion enter the service. Workflow Tasks and Activity Tasks deliver work to registered Workers. Bounded exact-run history metadata supports task queue associations, received Signals and accepted Updates. A received request does not prove its sender. Historical backfill and reconnect do not animate as fresh traffic. Partial scans and unavailable sources cannot imply inactivity. Queries do not appear in Workflow history. Claude prompt `query()` and Temporal `describe()` are not Temporal Queries.

The live graph places logical components inside their observed containers. Workflow placement identifies the registered Worker executor role. Temporal Server retains durable Workflow state; nesting does not prove that a Workflow Task is executing on that CPU. See the [Temporal Worker execution model](https://docs.temporal.io/encyclopedia/architecture/how-temporal-works#worker). Job Execution uses the Go owner's Workflow ID and run; native streams retain their admitted child identity. The guest standard input/output relay stays in the Job Sandbox. The architecture observer's HTTP subscription belongs inside its collector container when that container's identity is observed.

Agent Kit Console & API appears as one service node. It serves the pinned HTML, JavaScript and CSS and implements admission, outcome and stock stream routes. The browser executes the downloaded application outside that container. The Agent Kit Runtime uses the Claude SDK Connection inside the Python Worker; these are code responsibilities, not separate services. Native transcript delivery follows a separate path: the Claude SDK Connection posts original records to the Native Terminal Observer API. That API owns replay and serves the attached viewer and architecture collector. Console/API validates admission and proxies native HTTP for diagnostics; it does not read native archive storage.

The terminal API observes ingress requests and replay response membership. The architecture collector correlates exact admitted job/run identities and fresh unique Docker peers with observed containers. The application group separates Agent Kit Runtime on the left from Claude SDK Connection on the right, both logical roles in one Python Worker. Native Terminal Observer sits below/right with records ingress on its left. POST activity requires actual observations, not a configured URL. Fixed side ports change color with state. API sends do not prove terminal rendering. The [architecture guide](architecture/README.md) specifies bounds and correlation limits.

The harness owns compute. The native integration owns communication and turn recovery. Agent Kit owns typed operations and standard events. This application owns admission, artifact acceptance, original-record publication and the decision that cleanup is proven.

### Service and container architecture

This diagram applies only to the Agent Kit experiment. Each service box is a separate Compose container. The Go owner creates each native job container dynamically; Compose does not directly manage its lifetime. The two Workers and the architecture collector receive the host Docker socket. The terminal observer has no socket.

```mermaid
flowchart LR
    Browser["Host browser<br/>Upstream Agent Kit UI"]
    Page["Host browser<br/>Runtime Architecture State"]
    Desktop["Host terminal<br/>Docker exec attachment"]
    subgraph Control["Compose control network"]
        API["Agent Kit Console & API container<br/>Browser assets and backend"]
        Temporal["Temporal Server<br/>History and Workflow Streams"]
        Go["Go Worker<br/>Sandbox lifecycle owner"]
        subgraph Py["Python Worker container"]
            AK["Agent Kit Runtime"]
            SDK["Claude SDK Connection<br/>Transport Activities and hook"]
        end
        subgraph Terminal["Native Terminal Observer container"]
            Ingress["Thin HTTP API<br/>Ingress and canonical replay"]
            Viewer["Existing curses/Rich viewer"]
        end
        Observer["Architecture Observer<br/>Docker collector and Svelte Flow page"]
    end
    subgraph NativeNet["Internal native model network"]
        Job["Dynamic job container<br/>Guard, Claude CLI, Skills, MCP and tools"]
        Model["Synthetic Model API<br/>Scripted replies, no inference"]
    end
    Outbox[("Worker named volume<br/>Pending delivery only")]
    Archive[("Terminal named volume<br/>Canonical JSONL replay")]
    Receipts[("Viewer named volume<br/>Reconstruction receipts")]
    Files[("Deployment mounts<br/>Job workspace, payloads and Temporal data")]
    Socket["Host Docker socket"]
    API -->|"Downloaded UI executes in browser"| Browser
    Browser -->|"Admission and browser requests"| API
    API -->|"SSE mapped events"| Browser
    API -->|"Live stream Updates; completed Queries; owner requests"| Temporal
    Temporal -->|"Workflow Stream out to Workflow Stream in"| API
    Temporal -->|"Owner Workflow and Activity Tasks"| Go
    Go -->|"Task completions and commands"| Temporal
    Temporal -->|"Agent Workflow Tasks"| AK
    AK -->|"Task completions; mapped event Signals"| Temporal
    Temporal -->|"Private transport Activity Tasks"| SDK
    SDK -->|"Native output Signals; Activity results"| Temporal
    AK -->|"Uses existing SDK integration"| SDK
    SDK -->|"Original parsed messages"| AK
    SDK <-->|"Native JSON over admitted docker exec"| Job
    SDK -->|"Local durable commit"| Outbox
    Outbox -->|"Asynchronous POST and ACK"| Ingress
    Ingress --> Archive
    Ingress -->|"HTTP replay"| Viewer
    Viewer --> Receipts
    Desktop <-->|"TTY; no second Claude execution"| Viewer
    Ingress -->|"Exact-run admission validation"| API
    Observer <-->|"GET subscription and streamed native records"| Ingress
    Observer -->|"Admission SSE and bounded history"| API
    Page <-->|"HTTP and SSE"| Observer
    Observer -->|"Read only API allowlist"| Socket
    Go -->|"Allocate, validate, delete"| Socket
    SDK -->|"Attach and confirm native stop"| Socket
    Socket --> Job
    Job <-->|"Anthropic HTTP request/response"| Model
    Observer -->|"Read only HTTP metadata"| Model
    Go --> Files
    AK --> Files
    Job --> Files
    Temporal --> Files
```

Control and data have different owners. Browser creation enters the Go owner. Python drives the admitted SDK connection. Original messages branch before Agent Kit mapping into a pending outbox and asynchronous POST publisher. Terminal API owns canonical replay. Stock mapped events use Temporal and the stock console. Artifacts return through Go validation. Displayed output alone proves neither artifacts, native stop nor deletion. Storage is local, without replicated backup.

This table identifies the supplied components and the application code that connects them. **Custom** means code supplied by this example or its shared support package, not a capability supplied by upstream Agent Kit or `ai-integrations`. Reusing an upstream interface does not make the application behavior an upstream guarantee. The pinned versions and source identities appear under [Pins and limits](#pins-and-limits).

| Capability | Upstream component reused | Custom code and responsibility | Execution or storage location | Proven behavior and recovery limit |
| --- | --- | --- | --- | --- |
| Native Claude execution | Claude Agent SDK 0.2.168 and bundled CLI 2.1.301 | [Native handler](native_workflow.py) supplies the admitted Skill, prompts, tool options and limits. | CLI, Skill and helper execute inside the dynamic Docker job container. | Synthetic tests execute the real CLI and helpers. Model responses are scripted; no real inference narration is proven. |
| Native protocol connection | `temporalio-claude-agent-sdk==0.0.4` supplies `Connector`, `SubprocessConnector` and transport Activities; Claude SDK supplies `Transport`. | [HarnessConnector and HarnessTransport](connector.py) validate the job binding, attach through `docker exec -i`, delegate protocol I/O and require native stop proof. | Python Worker subprocess pipes reach Docker through its mounted Unix socket. Inside the job, the control relay connects to the guard at `/run/native-demo.sock`; the guard connects to Claude's stdin/stdout. | Bidirectional native JSON uses this attached stream, with no TCP listener in the sandbox. The Docker binding and exact-resource checks are custom. This is structured native output, not a recording of the interactive terminal screen. |
| Compute allocation and deletion | The repository's harness SDK supplies provider/compute APIs; Docker supplies local containers. | [Go owner](workflow.go) orders allocation, typed child execution, artifact checks, native stop and checked deletion. | Go Worker controls the dynamic job through the host Docker socket. | Owner success requires the checks. Worker or infrastructure loss can leave cleanup pending; deletion alone is not native stop proof. |
| Job and package admission | Native CLI supports plugin/Skill files. | [Job preparation](job.py), connector and shared runtime support bind package, job, resource and launch identities and check staged bytes. | Prepared package and workspace use host-backed deployment storage mounted where needed. | Local fixtures prove admitted files reach the selected runtime. These checks do not prove hostile-code confinement or confidentiality from the host. |
| Supporting service packaging | Docker Engine and Compose supply container/network/mount primitives. | [Compose configuration](compose.yaml) and [stack lifecycle](stack.py) package Temporal, Workers, API, model and diagnostic client with readiness and drain behavior. | Separate supporting containers; native jobs are created dynamically by the Go owner. | Local synthetic stack is qualified. Compose is confined to this demo. Safe shutdown retains output; a bare Compose stop does not prove job cleanup. |
| Browser console | Pinned, unmodified upstream Agent Kit console and FastAPI application factory. | [Application routes](console.py) implement fixture admission, Go owner creation, child-session membership, owner outcome and settled cancellation. | One Web/API container serves static browser assets and the backend API. The browser executes the downloaded UI on the host. | The default upstream registry excludes child workflows and starts agents directly. Custom application routes preserve this demo's owner contract. The console is not a custom fork. |
| Published agent events | `AgentKitConnectionHooks`, `WorkflowStreamClient`, `AgentClient.attach` and upstream stream rendering. | [Native handler](native_workflow.py) connects hooks; [consumer](app.py) saves attributed event receipts and its cursor. | The Activity-side publisher batches mapped events into Temporal Signals. The Console/API reads the live stream through waiting Updates and completed runs through Queries, then forwards browser events over SSE. | Text and Skill/tool activity are observed before completion. These are mapped Agent Kit events, not a complete copy of every native protocol record. |
| Agent Kit consumer reconnect | Upstream attachment accepts the supported root resume cursor. | [Consumer state](app.py) retains consumer/job identity, receipts and cursor; application routes reconnect the admitted child. | Temporal retains execution/stream data; the output directory holds CLI receipt/state files. | Reattachment does not require a new job. Receipts can repeat; a scalar root cursor can omit nested detail and does not detect every gap. |
| Native capture and replay | SDK user writes and ConnectionHooks expose original input and parsed output. Starlette/Uvicorn supply HTTP. | **Custom:** [capture service](native_capture.py) owns pending delivery; [archive](native_archive.py) and [terminal API](terminal/api.py) own replay, offsets and completeness. | Separate Docker named volumes hold the Worker pending-only JSONL outbox and terminal canonical JSONL archive. | Local commit and receiver ACK are separate. Viewing/reconnect require HTTP, not host files. No replication or host replacement is supplied. |
| Plain native transcript formatting | Python standard library only. | **Custom:** [plain adapter](../support/native_runtime_support/claude_transcript.py) formats bare native JSONL diagnostics. | Optional diagnostic command, separate from container execution and versioned replay. | It does not consume the API envelope. CLI stderr and the interactive screen are outside structured capture. |
| Native message observation | Activity `ConnectionHooks.on_message(message, query_context)` receives output before Workflow delivery. | **Custom:** NativeObserverHooks captures original JSON, preserves stock mapping and uses a bounded asynchronous POST publisher. | SDK role in Python Worker; API in terminal container. Explicit required observation also uses the existing native topic. | Optional receiver failures do not suppress stock handling. Required observation can fail execution. Stock SDK publication remains awaited. Parser-discarded bytes are unavailable. |
| Native HTTP subscription state | Starlette supplies HTTP lifecycle; Docker inspect supplies endpoints. | **Custom:** [terminal API](terminal/api.py) retains bounded ingress/replay metadata; the collector joins fresh unique peers. | Worker POSTs enter terminal API. Architecture collector reads that API. Viewer reads its container-local API. | API activity does not prove rendering. Missing, incomplete, stale or ambiguous observations cannot establish placement. The API uses one process. |
| Synthetic model HTTP activity | Python HTTP server provides direct peer and response write boundaries; original native records carry model response IDs. | **Custom:** [model fixture](tests/model.py) exposes bounded lifecycle metadata; the architecture collector joins fresh Docker peers, exact admissions and original native response IDs. | Claude Code calls the existing model service from the sandbox. The collector reads a separate metadata route, without changing SDK execution. | Request and successful response sends have separate directions. A unique native response ID match supports logical Claude-role correlation; otherwise only the sandbox HTTP boundary is known. This is not packet, socket ownership, client receipt or paid inference proof. |
| Temporal task and request ports | Public exact-run history APIs expose Workflow and Activity Task events, received Signals and accepted Updates. | **Custom:** [history projection](primitive_history.py), the admitted console route and architecture collector retain bounded operation metadata and event cursors. | Console reads known owner/agent histories; the architecture container consumes its HTTP projection. | Scheduling is not delivery. Started tasks support logical queue association; Activity start events can be persisted after execution. Query calls, request senders and every retry are outside this history view. No telemetry Workflow, Signal or Update is created to draw a connector. |
| Stock Workflow Stream observation | The upstream `/api/attach` route reads Agent Kit Workflow Streams and emits SSE. ASGI exposes successful response sends and invocation lifetime. | **Custom:** [HTTP observations](workflow_stream_observation.py) retain bounded response membership and body-send counters. A fresh Docker inspection establishes the API process/container binding. Fresh same-process HTTP membership maintains it across topology scans. | Console API serves SSE to the browser; the architecture collector reads a separate payload-free metadata endpoint. | Actual source loss, process/container replacement, absence or response closure withdraws the logical path. Address-age checks still protect peer-correlated model/native routes. HTTP sends do not prove backend poll/socket identity, remote receipt or new producer work. |
| Visible explanations and thinking | Agent Kit maps native `text_delta` to `ReplyDelta` and `thinking_delta` to `ThoughtSummaryDelta`. | The browser uses stock mapping. The terminal reconstructs original supplied text/thinking and keeps protocol metadata separate. | Existing Agent Kit stream, original-record topic and local native capture. | The scripted endpoint supplies `Synthetic progress.` and fixture results, with no real thinking text. The phrase appears in native records. Synthetic unit inputs cover exposed thinking mapping only. No real model narration is proven. |
| Claude Code terminal emulation | Python curses supplies layout and keys; Rich supplies terminal cell wrapping. The native SDK exports structured records, not its interactive screen. | **Custom:** `support/claude_terminal` reconstructs native blocks and renders supplied conversation text, nested activity, errors, collapsible details and dim JSON. | Dedicated passive container reads the admitted HTTP extension; the host terminal attaches through Compose TTY. Optional host diagnostic use remains. No second execution runner starts. | Content and reconnect qualification uses actual captures and terminal snapshots. Capture status remains separate from the conversation. Exact native rendering, all future versions and full child Workflow replay are not guaranteed. |
| Native session recovery | Claude CLI session facilities and the integration participate in turn recovery. | [Job preparation](job.py) retains native home/workspace and admitted compute/session identity. | Job workspace/native home mounts are separate from terminal archive and pending delivery volumes. | Interrupted turns can repeat tools/hooks. Viewer replay is not an execution checkpoint. General replacement-host recovery is unproven. |
| Workflow recovery | Temporal supplies durable Workflow history, Activity execution and replay. | [Go owner](workflow.go) and [native handler](native_workflow.py) define application sequencing and failure policy. | Temporal service persists development data under the deployment's `temporal/` directory. | Workflow durability does not make every local file write transactional. Host/disk loss, service backup/restore and distributed transcript recovery are outside this qualification. |
| Artifact validation | Harness/provider APIs expose the owned resource; files are produced by native tools. | [Go collection boundary](workflow.go) and shared support check declared paths, file kinds, bounds and digests before owner success. | Artifacts remain in the host-backed job workspace; the owner returns bounded metadata. | Both fixtures have validated artifacts and checked job deletion. A native result, quiet stream or viewer completion is not sufficient proof of owner success. |
| Host-independent transcript recovery | Docker named volumes retain local data across container recreation. | **Not implemented:** replicated archive, host migration and backup/restore qualification. | Pending delivery, archive and viewer receipts use separate container-owned local volumes. | Volume/disk loss can remove records; missing or unknown observations must not look complete. |

The stock browser path uses SDK-managed Workflow Stream handlers in the agent Workflow. Its Activity publisher sends batches through `__temporal_workflow_stream_publish` Signals. Live reads wait on `__temporal_workflow_stream_poll` Updates; completed reads use the matching Query handler and require retained history and an available Worker. Temporal stores durable execution history, and Worker code handles these operations. The Console/API forwards the resulting events to the browser over SSE.

### Temporal information flow

Arrow direction and port input/output type describe information flow. Physical port sides follow the container boundary to reduce crossings. Agent Kit Runtime uses its left for external connections and its right for direct SDK communication. Claude SDK Connection uses its right for external connections and its left for direct Runtime communication. Input and Output sections separate those outward ports while the direct inner connection keeps its handles. Temporal puts all ports on its right in labelled Input and Output groups. Claude Code puts request in its right Output group and response below in its right Input group; its left records source faces Native Connection's right records input. The model response source stays on the model's left. The manifest reserves the required card and parent height for these sections. These placements do not change who sends a request or opens a socket. Workers initiate long polls through Frontend. History records state transitions and creates internal transfer work; Matching matches tasks to polling Workers. Workflow code executes in Workers. See the [official execution sequence](https://github.com/temporalio/temporal/blob/main/docs/architecture/workflow-lifecycle.md) and [Matching Service](https://github.com/temporalio/temporal/blob/main/docs/architecture/matching-service.md).

The inner Claude-to-Native Connection records edge is a logical native output path. It stays idle while an exact admitted live run has positive process observation, validated running relay exec and an open matching native source, with Docker and application observations available. The existing Docker process read withdraws process proof when that read fails. New validated output advances its activity timestamp; sent input and duplicate/replayed records do not. Closure, loss or unavailable supporting proof removes the path. These existing observations support the configured path and collection-interval state, not a continuously measured guest guard socket. No additional RPC, SDK callback, subprocess or subscription supplies this edge.

| Information | Sender in this application | Receiver | Meaning and observation limit |
| --- | --- | --- | --- |
| Native output Signal | Claude SDK read Activity in the Python Worker | Temporal, then the agent Workflow handler through a Workflow Task | The pinned read Activity calls `handle.signal(request.signal_name, [message])`. Claude inside the sandbox has no Temporal client. Received Signal history alone does not identify the calling process. |
| Mapped event publication Signal | Agent Kit Activity publisher in the Python Worker | Temporal, then the Workflow Stream handler through a Workflow Task | `__temporal_workflow_stream_publish` carries event batches. The mapping and transport are logical roles in the same Worker. A matching Signal name is not packet or sender proof. |
| Workflow Stream read Update | Console API backend | Temporal, then the agent Workflow Worker | Live `__temporal_workflow_stream_poll` requests wait for batches. The backend issues successive reads; one browser SSE connection can carry many batches. |
| Completed stream Query | Console API backend | Temporal and an available agent Workflow Worker | The SDK reads retained completed stream items. Queries do not appear as durable history events, so this observer does not animate them from history. |
| Workflow Task | Temporal service through Matching and Frontend | Go Worker on `agent-kit-go`, or the registered Python Workflow Worker on `agent-kit-python` | A task advances Workflow code. Scheduled work does not prove Worker pickup. No Workflow Task goes to the job sandbox. |
| Activity Task | Temporal service through Matching and Frontend | The registered Go or Python Activity Worker, including the SDK private transport queue | Activity code performs external work. A known task queue supports role association, not fixed process affinity or packet delivery. |
| Workflow Task completion | Workflow Worker | Temporal service | The completion includes commands such as scheduling an Activity. Activity scheduling is not a separate generic client Activity RPC. |
| Activity result or failure | Activity Worker | Temporal service | Results update history and can cause another Workflow Task. A timeout does not prove that a Worker sent a completion. |
| Workflow Stream out / Workflow Stream in | Temporal-backed Agent Kit stream | Console API | Logical event information flows toward the API. Its observed stock SSE response supports HTTP delivery activity, not exact backend poll identity. |
| Browser SSE | Console API | Browser executing the downloaded UI | SSE forwards mapped events over HTTP. The browser does not connect directly to Temporal. |

Signal, Update and Query output ports identify code roles that can issue those requests. The live graph draws sender edges only when its observations establish that relationship. Server-recorded input facts can color a receiving port without inventing the sender. The SDK integration dependency identifies source-defined code use while the exact native exec is observed; it does not measure individual function calls. Port presence alone proves no live traffic.

The [architecture manifest](architecture/src/architecture.js) owns role definitions, fixed positions, labels, ports, permitted connection endpoints, animation direction and frame bounds. Machine IDs stay separate from display text. The projector uses those definitions with current observations; it does not create connections from configuration alone. The Svelte Flow renderer uses the same declarations. Focused tests check endpoint references and the requested visual rules without a second production schema or layout owner.

Claude session files support native execution recovery; the terminal archive supports display/replay; Temporal history and Agent Kit streams support their own execution/event contracts. No shared cursor or transaction binds them. The Worker outbox holds only pending delivery and bounded control state. Keep the deployment's named volumes for replay. Viewer/reconnect use HTTP and require no host transcript path. See [terminal commands](README.md#native-claude-output-in-a-terminal) and [evidence](EVIDENCE.md).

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

Thus, one of the five Workflow hooks is active through upstream composition and zero custom Workflow callbacks are configured. The custom `NativeObserverHooks.on_message` is a separate Activity hook, installed per connection by [runtime.py](runtime.py). It captures original output and opaque query context, isolates optional observation failures, and calls `super().on_message` to preserve standard events. An independent publisher retries HTTP delivery under optional policies; only required observation also awaits the extra Workflow Stream mirror. The stock mapper retains its own awaited publication behavior; optional policies add no remote publication wait to the SDK read path. Native Claude tool hooks and `include_hook_events` are a third mechanism. They are not these five callbacks. The pinned [Agent Kit client](https://github.com/temporal-community/temporal-agent-kit/blob/42b79415fe9823ec387ca013af94a9fa0517e37a/python/temporal_agent_kit/ai_sdks/claude_agent_sdk/_agent_kit_client.py#L261) installs the Workflow callback; [native_observer.py](native_observer.py) owns custom observation.

The supplied observation path is:

```mermaid
flowchart LR
    CLI["Job sandbox: existing Claude Code"]
    subgraph Python["Python Worker"]
        SDK["SDK Connection and transport Activities"]
        Hook["on_message: original parsed output"]
        Outbox[("Named volume: pending-only JSONL")]
        Publisher["Independent bounded POST publisher"]
        AK["Stock Agent Kit mapping"]
        SDK --> Hook
        Hook -->|"Local durable commit"| Outbox
        Hook -->|"super.on_message"| AK
        Outbox --> Publisher
    end
    subgraph Terminal["Native Terminal Observer container"]
        API["Thin native record API"]
        Archive[("Named volume: canonical JSONL")]
        Viewer["Existing terminal renderer"]
        API <-->|"Canonical commit and cursor read"| Archive
        API -->|"HTTP historical and live native records"| Viewer
    end
    Temporal["Temporal Workflow Streams"]
    Console["Console/API: admission and stock mapped SSE"]
    Browser["Pinned browser console"]
    CLI <-->|"Native JSON protocol"| SDK
    SDK -->|"Original user input"| Outbox
    Publisher -->|"POST, fsync ACK, ordered checkpoint"| API
    API -->|"Exact-run admission"| Console
    AK --> Temporal
    Temporal --> Console
    Console --> Browser
    Hook -.->|"Explicit required mirror only"| Temporal
```

The terminal viewer and architecture collector open HTTP GET subscriptions to the native record API. Its HTTP 200 response contains chunked `application/x-ndjson`, with retained records followed by new records. There is no WebSocket upgrade. The live graph orients this subscription from producer to consumer, with returned data on the same response; this is not the setup request direction or Temporal Workflow replay. Worker POST delivery is a separate connection. Temporal primitive arrows describe logical history/task delivery, not a claim that the server opens sockets to Workers.

The explicitly required mirror uses public exact-run `WorkflowStreamClient`, typed `topic` and `flush` APIs from the installed Temporal SDK. It shares the existing Workflow Stream and finite execution Signal capacity with Agent Kit and does not extend the closed `AgentStreamItem` union. `disabled`, `best-effort` and `durable` never send extra mirror Signals. Fresh optional capture records report `mirror_state=disabled`; historical records retain their stored mirror status. Stock `AgentClient.attach` reads mapped turn events, not this supplement. The HTTP native route checks admission and binds the exact child run. `source=capture-v1` selects the local canonical capture, with a contiguous per-run commit cursor, stable observation identities and explicit capture/mirror states. Omitted source retains the legacy Workflow Stream cursor; these cursor spaces are not interchangeable. Original sent user prompts come from actual SDK transport writes. Output records come from the connection hook. Native session/parent IDs remain in the original payload.

The terminal API's canonical capture survives service recreation on its retained named volume. The Worker's outbox separately retains unacknowledged records. Required mirror publication can retry only while its exact Workflow run is open. A capture seal and caught-up mirror prove different facts. Replay drains the committed tail before source-ended; final next_offset must match delivered records. Missing storage, a missing seal or a known gap cannot look complete. These local volumes are not replicated backup.

The legacy topic can contain fewer records than the canonical capture when mirror delivery fails. Draining that topic does not establish a complete native transcript. Its endpoint preserves the legacy global cursor and reports incomplete when capture or mirror completeness is unknown. Use `source=capture-v1` for authoritative local replay.

| Observation policy | Execution behavior | Retention and delivery |
| --- | --- | --- |
| `disabled` | Additional native capture and publication are disabled. Stock Agent Kit handling remains. | No native observer completeness claim. |
| `best-effort` | Bounded queued local capture adds no Workflow Signals. Failure does not interrupt stock handling. | Volatile intake can be lost; committed pending entries retry asynchronously. Known loss remains incomplete. Mirror is disabled. |
| `durable` (default) | Commit pending observations in the Worker's named volume before callback return. Do not wait for HTTP delivery on the read path. | An independent publisher retries and validates receiver ACKs before removing pending entries. The terminal API owns canonical replay. Optional local failure preserves execution and degrades completeness. |
| `required` | Mandatory local capture and remote acknowledgement can fail execution and consume execution Signal capacity. | The exact-run mirror retries while delivery is possible. Choose this policy only when observation is an execution requirement. |

Native observation has record, per-run, total storage and run-count limits in [native_archive.py](native_archive.py). Pending delivery has separate count and byte limits in [native_capture.py](native_capture.py). Both stores use container-owned JSONL files in separate Docker named volumes. A missing checkpoint remains incomplete. Finite shutdown preserves pending work for restart. Optional policies preserve execution and cannot promise lossless observation through every storage failure. Temporal development storage is separate from native transcript storage.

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
