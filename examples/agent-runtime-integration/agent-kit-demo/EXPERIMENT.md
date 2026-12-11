# Portable Agent Kit execution experiment

This report describes the synthetic local Docker experiment in this directory. It tests caller-selected Skills through a typed Agent Kit operation, with harness-owned compute and an outside live event consumer. It uses real local Skill files and helpers with a scripted model fixture. It uses no paid inference or hosted compute provider.

## Compose browser integration

The demo also supplies separate Compose services for Temporal development, the Go lifecycle Worker, Python Agent Kit Worker, API/console and synthetic model. Native jobs remain dynamically owned by `RunSkill`. `console.py` wraps the pinned FastAPI application and serves the unmodified source-built Agent Kit console. Its application routes preserve owner admission, child membership and owner-aware status/close; upstream routes provide native stream attachment and rendering. The factory has no session callback, and default session discovery excludes children. The existing `AgentApi` frontend injection point is compatible but requires a separate frontend entry; ordinary application route composition avoids that extra build integration.

The [README](README.md#start-the-compose-console) owns runnable build, browser, fixture, diagnostic and safe shutdown commands. Deployment evidence remains in the caller-selected output directory, with fresh project/network/job identities. The exact service and native image identities, locks, Go binary and Compose digest are recorded by preparation. Existing runtime pins, shared support, fixed demo runtime code and SDK sources remain unchanged. The host commands remain diagnostic paths. The [evidence checklist](EVIDENCE.md) separates the current local proof from historical hosted results.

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

Arrows show logical exchanges and their data. Workflow and Activity work passes through Temporal; the Workers do not call each other directly. Only the Go and Python Workers receive the Docker control socket.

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

Native execution, subprocess transport, hooks and Agent Kit streams already exist upstream. The [parent guide](../README.md) explains the integration contribution: one harness compute owner, admitted resource/package/job/process/artifact identity, separate native-stop and deletion proof, and outside consumer supervision. Shared runtime extraction, other coding agents, real model calls and hosted-provider qualification are separate work.
