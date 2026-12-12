# Agent runtime integration with harness-owned compute

These experimental examples connect native Claude execution to compute owned by the sandbox orchestration harness. They demonstrate resource ownership, native process attachment, package and result identity, checked cleanup, and application-level event delivery. Native Skill execution already exists in upstream tooling. The contribution here is the integration of those mechanisms with the harness's lifecycle and failure contracts.

## What these examples add

Existing tooling can stage Skill packages, run Claude Code in a sandbox, and retain native session files. These examples connect those capabilities to explicit compute ownership and acceptance checks:

- **One compute owner:** a harness owner Workflow allocates and deletes each job runtime. The native Connector attaches to that selected resource without creating a second owner.
- **Checked identities:** resource, configuration, package, job and native launch identities are checked at their applicable boundaries. The Agent Kit demo also binds caller options and input files to an immutable manifest.
- **Validated results:** the owner checks declared artifacts and hashes. A final text response alone does not establish successful execution.
- **Separate cleanup evidence:** native process stop and exact job-container deletion have separate checks. Cancellation, failed validation and unproved cleanup remain visible in the owner outcome.
- **Observation through the execution boundary:** the Agent Kit demo exposes native activity and consumer reconnect through the existing SDK connection. Its terminal and architecture views complement the stock console, showing the same job from native execution and runtime lifecycle perspectives.
- **Reproducible qualification:** local synthetic workloads exercise real CLI tools, result files and lifecycle effects, with per-demo evidence and explicit limits. The expanded Agent Kit suite also exercises a local mock MCP catalog and nested tool activity.

This is a composition and qualification contribution. It does not claim to introduce remote Skill execution. The [existing tools](#existing-tools) comparison identifies the reused components, and each demo's evidence checklist states what its own execution proves.

## Choose an example

| Example | Purpose | Run instructions |
| --- | --- | --- |
| Native Skill demo | Run a fixed order-summary Skill and its real helper, resume the native session and independently check the result | [native-skill-demo](native-skill-demo/README.md) |
| Agent Kit demo | Start separate Compose services, run synthetic Skills through the stock console and concurrent native terminal, and retain host diagnostics | [agent-kit-demo](agent-kit-demo/README.md) |

The native Skill demo preserves its fixed workload and dependency pins. The Agent Kit demo has its own compatible pins, order and line Skills, a complex terminal fixture, and an opt-in four minute reconciliation suite with local mock MCP tools. Each example keeps a separate Go module and Python environment. Both consume the [shared support](support/README.md) through their ordinary setup. Follow its own build and run commands; the repository's lifecycle-example `make bins` target does not set these up.

## Execution and ownership

Temporal Workers, Python SDK orchestration, the Connector and the event consumer run outside the job container. The fixed demo and host diagnostic path run these processes on the host. The Agent Kit Compose path runs separate supporting service containers and the upstream browser console. The Claude Code CLI process, Skill files, helpers and writable workspace run inside a dynamically allocated Docker job container. Model inference normally runs at a model provider; the supplied synthetic model fixtures perform no inference.

```mermaid
flowchart LR
    Caller[Outside caller] --> Owner[Go owner Workflow]
    Owner --> Harness[Harness sandbox controller]
    Harness -->|allocate, command, delete| Runtime[Docker runtime: native CLI, Skill and helper]
    Owner --> Python[Outside Python Workflow and Activities]
    Python --> Connector[Attach-only Claude Connector]
    Connector <-->|native protocol| Runtime
    Python -->|Agent Kit hooks and stream| Consumer[Outside event consumer]
```

The harness is the compute owner. The Connector attaches to the admitted resource and manages native communication; it does not allocate or delete compute. The guest guard tracks the native launch and its processes. The owner requires a native process-stop observation separately from provider deletion. A closed connection or missing container alone does not prove both contracts.

This placement puts the native process's local file access, hooks and subprocesses inside the runtime. The examples qualify trusted local execution. They do not prove hostile-code confinement, confidentiality from the host operator or greater overall security than another architecture. Runtime credentials can be made available to native code; credential proxies, production egress policy and confidential deployment require their own design and proof.

## Merged harness PRs exercised

Both demos use the SDK already present in `main` and `v1` at [`54a010c`](https://github.com/temporal-community/sandbox-orchestration-harness/tree/54a010c833c9cb557cea4fb9a453c70d12e96f9e/sdk). PR26 adds no SDK changes. The links below show the merged SDK and the demo code on [this experimental branch](https://github.com/temporal-community/sandbox-orchestration-harness/tree/native-skill-delivery-v1/examples/agent-runtime-integration).

| Merged PR | SDK code used | Where the demos use it |
| --- | --- | --- |
| [#7: native process workloads](https://github.com/temporal-community/sandbox-orchestration-harness/pull/7) | [ExecutionPolicy and RegisterPolicy](https://github.com/temporal-community/sandbox-orchestration-harness/blob/v1/sdk/compute/policy.go) restrict lifecycle operations; [NewSandbox](https://github.com/temporal-community/sandbox-orchestration-harness/blob/v1/sdk/sandbox.go) checks initial options | Both Docker providers register fresh, nonbranching policy: [native Skill](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/native-skill-demo/provider.go), [Agent Kit](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/provider.go). Both owners disable idle suspension. |
| [#15: resource status and lifecycle](https://github.com/temporal-community/sandbox-orchestration-harness/pull/15) | [ProviderStatus and binding validation](https://github.com/temporal-community/sandbox-orchestration-harness/blob/v1/sdk/compute/provider.go), [receiving Activity checks](https://github.com/temporal-community/sandbox-orchestration-harness/blob/v1/sdk/workflow/activities.go) and ordinary Start cancellation handling | Providers return the instance/provider/queue/configuration context: [native Skill](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/native-skill-demo/provider.go), [Agent Kit](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/provider.go). Commands and deletion pass through the SDK with that status. |
| [#14: initialization ownership and process cleanup tests](https://github.com/temporal-community/sandbox-orchestration-harness/pull/14) | The controller [claims initialization before policy mutation or allocation](https://github.com/temporal-community/sandbox-orchestration-harness/blob/v1/sdk/workflow/workflow.go) | Each owner's NewSandbox call runs that controller initialization: [native Skill](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/native-skill-demo/workflow.go), [Agent Kit](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/workflow.go). The separate SDK CI job checks competing initialization, real local process cleanup and retained replay. |

PR7 also changes the SmolCloud provider. These demos use their local Docker providers, so their native journeys do not qualify that provider's live launch or deletion. The SDK job's local process fixtures, fake endpoints and replay checks are separate from live hosted-provider execution.

### Policy selected by both Docker providers

This excerpt is from [Agent Kit provider registration](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/provider.go). The native Skill provider registers the same policy.

```go
compute.RegisterPolicy(providerType, func(config map[string]string) (compute.ExecutionPolicy, error) {
    if config["lifecycle"] != "fresh" || config["branchable"] != "false" {
        return compute.ExecutionPolicy{}, fmt.Errorf("local demo requires lifecycle=fresh and branchable=false")
    }
    return compute.ExecutionPolicy{
        Lifecycle:   compute.LifecycleFresh, // PR7: refuse suspension and restoration.
        NoBranching: true,                   // PR7: refuse branching operations.
    }, nil
})
```

### Resource context returned through the merged SDK

Both providers construct this status in Start. [Agent Kit's provider](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/provider.go) returns it to the SDK controller. The SDK's receiving Activities validate its complete context before command or stop effects; the local provider also checks the admitted configuration and Docker resource.

```go
status := &compute.ProviderStatus{
    InstanceID:          id,              // Exact Docker resource.
    ProviderType:        providerType,    // PR15: issuing provider.
    TaskQueueName:       queue,           // PR15: original controller queue.
    ConfigurationDigest: p.digest(queue), // PR15: admitted configuration identity.
}
```

### Owner calls into the merged lifecycle code

Both owner Workflows use these SDK operations. The excerpts below come from [Agent Kit RunSkill](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/workflow.go) and its [command helper](https://github.com/temporal-community/sandbox-orchestration-harness/blob/native-skill-delivery-v1/examples/agent-runtime-integration/agent-kit-demo/workflow.go). The linked functions contain the complete error and cleanup handling.

```go
owned, err := sandbox.NewSandbox(
    ownerContext,
    sandbox.Provider{Type: providerType, Config: input.Config},
    sandbox.WithIdleTimeout(sandbox.NoIdleTimeout), // PR7: fresh policy forbids idle suspension.
) // Uses the PR14 controller initialization guard and PR15 Start lifetime handling.
if err != nil {
    return report, err
}
```

```go
result, err := owned.ExecuteCommand(run, text) // SDK checks policy and routes the admitted status.
```

```go
if err := stopNative(cleanup, owned, binding); err != nil {
    resultErr = err // Demo code checks native process stop separately.
}
_, deleteErr := observe(cleanup, 90*time.Second, func(run workflow.Context) (string, error) {
    return "", owned.Stop(run) // SDK/provider deletion uses the owned resource context.
})
```

The examples add native package/job/process checks and Agent Kit consumer supervision around these merged SDK calls. The [CI workflow](../../.github/workflows/tests.yml) runs the SDK initialization/lifecycle/replay checks and both native demo jobs. Each demo's experiment report identifies its observed source and results: [native Skill](native-skill-demo/EXPERIMENT.md), [Agent Kit](agent-kit-demo/EXPERIMENT.md).

## Existing tools

| Component | Responsibility |
| --- | --- |
| [Harness SDK](../../sdk) | Provider interfaces, sandbox controller, lifecycle policy, initialization ownership, command routing and owner cleanup |
| [Temporal Claude integration](https://docs.temporal.io/develop/python/integrations/claude-agent-sdk) | Native transport, connection Worker routing, plugin/hooks APIs and supported client behavior |
| [Temporal Agent Kit](https://github.com/temporal-community/temporal-agent-kit) | Typed agent operations, native connection event publication, root streams and client submission/attachment |
| [Temporal custom transport sample](https://github.com/temporalio/samples-python/tree/c687cd265289b17f78f7cfe65926b2785a9a3064/claude_agent_sdk_plugin/plugin_with_custom_transport) | Runs Skills/MCP in Docker Sandboxes with subprocess delegation and session/workspace hooks |
| [Docker Sandboxes and kits](https://docs.docker.com/ai/sandboxes/customize) | Existing environment, tool and Skill packaging capabilities to compare before introducing another general package system |

The custom transport sample already stages a Skill and MCP helper, executes them in Docker Sandboxes (`sbx`), and saves and restores native session and workspace files through lifecycle hooks. Its instructions leave sandbox removal to the user. These examples use a local Docker Engine provider with one harness compute owner, admitted package and resource identities, artifact validation, and separate native-stop and compute-deletion checks. The fixed example validates one known workload. The Agent Kit example adds typed caller configuration and supervised event consumption. This is an integration and qualification contribution, not a claim to invent remote Skill execution.

The Agent Kit demo delegates native protocol work to the integration's public `SubprocessConnector`. The fixed demo keeps its older pinned process interface. Neither implements a replacement agent framework. The shared SDK is unchanged by this example contribution. The Agent Kit [experiment report](agent-kit-demo/EXPERIMENT.md) owns its separate Compose service architecture and detailed native observation path. Compose does not apply to the fixed demo.

## Integration contracts exercised

- One harness owner allocates and deletes compute. The Connector attaches to that owner's selected resource.
- Resource, configuration, package, job and native-launch identity are checked at their applicable boundaries. The Agent Kit job also admits caller configuration and files through an immutable manifest.
- The owner validates results and artifacts. The fixed demo independently checks its known summary; the Agent Kit demo validates declared regular files, paths, digests and collection bounds without a fixed workload schema.
- Native process stop and compute deletion have separate observations. Native failure, cancellation, invalid artifacts or unproved cleanup cannot become a successful owner result.
- The Agent Kit demo publishes supported native text/model/tool events through connection hooks. An outside supervising caller reads receipts while the job is running. Consumer-only reconnect retains its root cursor and identity without another native launch.
- Consumer failure, job failure and terminal outcome remain distinct. Idle attachment and clean EOF do not establish job success. A bounded no-progress check directs the caller to inspect and reattach.

The [shared support](support/README.md) owns common identity, Docker control, guest process lifetime, package admission, stop and bounded artifact checks. Demo providers retain network and mount policy. The fixed workload and Agent Kit operation, event and supervision code remain application responsibilities. The contracts are experimental and establish no untested compatibility with another coding agent.

## Evidence and limits

Both demos execute actual local SKILL.md instructions and helpers. Scripted model behavior is a synthetic fixture. The native Skill demo exercises two input files and nine live failure/lifecycle cases. The Agent Kit qualifier covers two Skills, actual payload conversion/storage and Go/Python binding, live supervisor receipts, reconnect, consumer failure/no progress, interrupted native/Worker execution, incomplete admission recovery and admission/artifact/cleanup failures. Child READMEs own exact commands and expected results. Hosted CI runs ordinary entrypoints and retains runtime metadata, reports and logs.

Supported interrupted-turn repetition retains local session/workspace files and uses repeat-safe fixture effects. Tools, hooks and approvals can repeat. This is not general replacement-host recovery or exactly-once external execution. Root-stream replay can repeat receipts or omit nested detail; native subagent coverage is incomplete. Local payload storage is single-host storage. See the [Agent Kit event contract](agent-kit-demo/README.md#event-and-consumer-contract) and [fixed experiment report](native-skill-demo/EXPERIMENT.md) for their separate limits.

The examples use synthetic local inputs, no paid model calls and no cloud allocation. Output remains local; chat or public forwarding requires an explicit application adapter. Public evidence contains synthetic content only. This experimental contribution remains draft and unmerged; it does not authorize production deployment or merging into release branches.
