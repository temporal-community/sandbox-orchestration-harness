# Temporal Sandbox Orchestration Example

A Go example for running shell commands inside ephemeral, isolated compute environments from Temporal workflows. Workflow developers create a sandbox, run commands in it, and let the SDK handle provisioning, suspend/resume, snapshot/fork, and teardown — all driven by a long-lived child workflow that manages the sandbox lifecycle.

## v2 Development

Version 2 of the Sandbox Orchestration Harness is under active development on the main branch. It is a clean break from v1 and is not compatible with it:

- Sandbox workflows started on v1 can't be replayed or continued by v2 Workers. Let them finish on v1 Workers.
- Don't run v1 and v2 Workers on the same Task Queue. Use Worker Versioning to keep each sandbox workflow and its activities on the version that started it.
- Workflow, update, activity and error payloads have changed. Callers must move to v2 at the same time as their Workers.

For Version 1, please continue to use the [v1 branch](https://github.com/temporal-community/sandbox-orchestration-harness/tree/v1).

## Architecture

The repository is a Go workspace with one library module and several example modules:

| Module        | Role                                                                                                    |
| ------------- | ------------------------------------------------------------------------------------------------------- |
| `sdk/`        | Public API — `NewSandbox`, `ExecuteCommand`, `Suspend`, `Resume`, `Snapshot`, `Stop`, `AttachToSandbox` |
| `examples/*/` | Runnable example workflows                                                                              |

### How it works

1. A workflow calls `sandbox.NewSandbox(ctx, computeProvider)`.
2. The SDK starts a **child workflow** (`SandboxWorkflow`) using a UUID as the workflow ID.
3. Once the child is running, the SDK sends a `sandbox-init` update containing the compute provider config and idle timeout.
4. `SandboxWorkflow` executes `StartSandbox` (or `StartSandboxFromSnapshot` when a snapshot is provided), which provisions an ephemeral compute instance.
5. Subsequent `ExecuteCommand` calls are delivered to `SandboxWorkflow` as `sandbox-execute-command` updates; the workflow runs the command on the provisioned instance and returns the result.
6. After each command, an idle timer starts. If no command arrives within the idle timeout, the sandbox is automatically suspended.
7. When `ExecuteCommand` is called on a suspended sandbox it is transparently resumed first (unless `DisableAutoResume()` is passed).
8. `Snapshot` captures the sandbox state and returns an opaque `*compute.ProviderSnapshot`; the workflow updates its internal suspended/deleted state accordingly.
9. When the workflow calls `sbx.Stop(ctx)`, a `sandbox-stop` signal causes `SandboxWorkflow` to run `StopSandbox` and exit.

`SandboxWorkflow` accepts one initialization at a time. It rejects a competing `sandbox-init` Update before policy changes or allocation.

```
Parent workflow
  │
  ├─ NewSandbox() ──────────► starts SandboxWorkflow (child)
  │                                │
  │                                ├─ sandbox-init update → StartSandbox activity
  │                                │    └─ provisions ephemeral compute instance
  │                                │
  ├─ ExecuteCommand() ──────► sandbox-execute-command update → ExecuteCommand activity
  │                                │
  │                                ├─ idle timer starts after each command
  │                                │    └─ auto-suspends if no command within timeout
  │                                │
  ├─ Suspend() ─────────────► sandbox-suspend update → SuspendSandbox activity
  ├─ Resume() ──────────────► sandbox-resume update → ResumeSandbox activity
  ├─ Snapshot() ────────────► sandbox-snapshot update → SnapshotSandbox activity
  │
  └─ Stop() ────────────────► sandbox-stop signal → StopSandbox activity

  NewSandbox(ctx, provider, WithSnapshot(snap))
    └─ sandbox-init update → StartSandboxFromSnapshot activity
```

## SDK reference

### Creating and stopping a sandbox

```go
sbx, err := sandbox.NewSandbox(ctx, compute.ProviderDetails{
    Type:   compute.ProviderTypeE2B,
    Config: map[string]string{"template-id": "base"},
})

result, err := sbx.ExecuteCommand(ctx, "echo hello")
// result.Stdout, result.Stderr, result.ExitCode

err = sbx.Stop(ctx)
```

### Options

```go
sandbox.NewSandbox(ctx, provider,
    sandbox.WithIdleTimeout(10*time.Minute),          // auto-suspend after 10 min idle (default: 5 min)
    sandbox.WithCleanup(sandbox.CleanupDisabled),     // sandbox survives parent workflow close
    sandbox.WithSnapshot(snap),                       // start from a previously taken snapshot
)
```

### Command options

```go
result, err := sbx.ExecuteCommand(ctx, "make test",
    sandbox.WithWorkingDirectory("/workspace/app"),   // run in this directory instead of the provider's default
    sandbox.WithEnv(map[string]string{"CI": "true"}), // add to the sandbox's own environment
    sandbox.WithStdin([]byte("y\n")),                 // write to stdin, then close it
)

// Run a program directly, without a shell; the command is the program and each argument is passed as-is.
result, err = sbx.ExecuteCommand(ctx, "grep", sandbox.WithArgs("-r", "TODO: fix $HOME", "src"))
```

Each provider either honors an option or refuses it; none are ignored. See [Command option support](#command-option-support) for which providers honor which options.

Options are checked before anything is sent to the sandbox. An invalid option fails with a non-retryable `ApplicationError` of type `InvalidArgument`:

- The working directory must be an absolute path.
- Environment variable names must match `^[A-Za-z_][A-Za-z0-9_]*$`.
- The command, working directory, environment values and arguments must be valid UTF-8 without NUL bytes.
- With args, the command must name a program.
- Stdin is limited to 256 KiB (`command.MaxStdinBytes`). Stdin is recorded in workflow history, in both the calling workflow and the sandbox workflow, so it counts toward their history size limits. Larger payloads should use the (forthcoming) Process API. An empty slice closes stdin without writing to it.

A provider that can't honor an option fails the command with a non-retryable `ApplicationError` of type `Unsupported` (`compute.ErrorTypeUnsupported`), before the command runs. `sandbox.AsUnsupported` returns its details:

```go
result, err := sbx.ExecuteCommand(ctx, "make test", sandbox.WithStdin(input))
if details, ok := sandbox.AsUnsupported(err); ok {
    // details.Operation is compute.OperationExec, details.Options is []string{"stdin"},
    // and details.Provider names the provider that refused.
}
```

_Important:_ Environment values and stdin are stored in the workflow history of both the calling workflow and the sandbox workflow. To pass secrets, encrypt payloads with a [payload codec](https://docs.temporal.io/payload-codec).

### Suspend and resume

```go
err = sbx.Suspend(ctx)  // explicit suspend
err = sbx.Resume(ctx)   // explicit resume
```

By default, `ExecuteCommand` transparently resumes a suspended sandbox before running the command. To receive an error instead:

```go
result, err := sbx.ExecuteCommand(ctx, "ls", sandbox.DisableAutoResume())
```

### Snapshot and fork

`Snapshot` captures the sandbox filesystem state and returns a `*compute.ProviderSnapshot`. Pass it to `WithSnapshot` when creating a new sandbox to start from that state:

```go
snap, err := origin.Snapshot(ctx)

forkA, err := sandbox.NewSandbox(ctx, provider, sandbox.WithSnapshot(snap))
forkB, err := sandbox.NewSandbox(ctx, provider, sandbox.WithSnapshot(snap))
```

Each fork is fully independent — writes in one are invisible to the others and to the origin. The `SandboxPostSnapshotState` returned by the provider indicates whether the origin sandbox is still running, was suspended, or was deleted as a side-effect of snapshotting.

### Sandbox references

A sandbox reference is an opaque string that lets a child or sibling workflow route commands to an existing sandbox without taking ownership of its lifecycle:

```go
ref, err := sbx.Ref()  // in the creator workflow

// in another workflow:
sbx, err := sandbox.AttachToSandbox(ref)
result, err := sbx.ExecuteCommand(ctx, "ls")
```

### Worker registration

Call `sandbox.Register` once when setting up your worker. It registers `SandboxWorkflow` and all supporting activities:

```go
err := sandbox.Register(w, temporalClient)
```

## Compute providers

Nine providers are included. All implement `compute.Provider` and self-register via `init()`. Methods not supported by a provider return `errors.ErrUnsupported`.

| Provider            | Type constant                          | Blank-import                  |
| ------------------- | -------------------------------------- | ----------------------------- |
| Crafting            | `compute.ProviderTypeCrafting`         | `sdk/compute/crafting`        |
| Smol Machines Cloud | `compute.ProviderTypeSmolCloud`        | `sdk/compute/smolcloud`       |
| E2B                 | `compute.ProviderTypeE2B`              | `sdk/compute/e2b`             |
| Daytona             | `compute.ProviderTypeDaytona`          | `sdk/compute/daytona`         |
| AgentCore Runtime   | `compute.ProviderTypeAgentCoreRuntime` | `sdk/compute/agentcore`       |
| Modal               | `compute.ProviderTypeModal`            | `sdk/compute/modal`           |
| GKE Agent Sandbox   | `compute.ProviderTypeGKEAgentSandbox`  | `sdk/compute/gkeagentsandbox` |
| Blaxel              | `compute.ProviderTypeBlaxel`           | `sdk/compute/blaxel`          |
| Baseten Sandboxes   | `compute.ProviderTypeBaseten`          | `sdk/compute/baseten`         |

### Feature coverage

| Provider            | Start | Stop | Suspend | Resume | ExecuteCommand | Snapshot | StartFromSnapshot |
| ------------------- | :---: | :--: | :-----: | :----: | :------------: | :------: | :---------------: |
| Crafting            |   ✓   |  ✓   |    ✓    |   ✓    |       ✓        |    ✓‡    |        ✓‡         |
| Smol Machines Cloud |   ✓   |  ✓   |    ✓    |   ✓    |       ✓        |    ✓     |         ✓         |
| E2B                 |   ✓   |  ✓   |    ✓    |   ✓    |       ✓        |    ✓     |         ✓         |
| Daytona             |   ✓   |  ✓   |    ✓    |   ✓    |       ✓        |          |                   |
| AgentCore Runtime   |   ✓   |  ✓   |    ✓    |   ✓    |       ✓        |          |                   |
| Modal               |   ✓   |  ✓   |         |        |       ✓        |    ✓     |         ✓         |
| GKE Agent Sandbox   |   ✓   |  ✓   |         |        |       ✓        |    ✓†    |        ✓†         |
| Blaxel              |   ✓   |  ✓   |   ✓§    |   ✓§   |       ✓        |    ✓¶    |        ✓¶         |
| Baseten Sandboxes   |   ✓   |  ✓   |         |        |       ✓        |          |                   |

Providers without native Suspend/Resume (Modal, GKE) automatically get suspend support through the snapshot fallback: when the SDK's idle-timeout or explicit `Suspend` call hits `ErrUnsupported`, the workflow snapshots the sandbox, stops it, and later restores it via `StartFromSnapshot`. No extra configuration is required — the fallback is transparent as long as the provider supports both `Snapshot` and `StartFromSnapshot`.

‡ Crafting snapshots are composite: the workspace home directory, the data of each dependency named in `dependencies`, and optionally the workspace root filesystem, recorded under one opaque snapshot ID. Work must live under `$HOME` to be captured unless `snapshot-base` is enabled. Forks are fully independent in both files and data.

† GKE snapshots use the `podsnapshot.gke.io` CRD and require gVisor on the cluster. `Snapshot` checkpoints the pod and suspends it (scales to 0); `StartFromSnapshot` resumes the same pod (the controller restores from the checkpoint). True forking — multiple independent sandboxes from one snapshot — is not supported by the GKE PodSnapshot API.

§ Blaxel `Suspend` asks the sandbox for standby, which keeps memory and filesystem, and returns once Blaxel reports it on standby; a sandbox whose API predates `POST /standby` goes on standby by itself about 30 seconds after its last request. `Resume` is a no-op: the next request resumes the sandbox. Baseten has no standby API, so its `Suspend` and `Resume` return `ErrUnsupported`; it still puts a sandbox that stops receiving requests on standby by itself.

¶ Blaxel snapshots are in private preview and must be enabled for the workspace. In workspaces without them, `Snapshot`, `StartFromSnapshot` and `DeleteSnapshot` return `ErrUnsupported`.

### Command option support

✓ means the provider passes the option to its own API. A blank cell means the provider refuses the option with an `Unsupported` error. Future versions
of this harness will add the option to emulate unsupported options when possible.

| Provider            | Working directory | Env | Stdin | Args |
| ------------------- | :---------------: | :-: | :---: | :--: |
| Crafting            |        ✓\*        |     |       |      |
| Smol Machines Cloud |                   |     |       |  ✓   |
| E2B                 |         ✓         |  ✓  |   ✓   |  ✓   |
| Daytona             |         ✓         |  ✓  |       |      |
| AgentCore Runtime   |                   |     |       |      |
| Modal               |         ✓         |  ✓  |   ✓   |  ✓   |
| GKE Agent Sandbox   |                   |     |       |      |
| Blaxel              |         ✓         |  ✓  |       |      |
| Baseten Sandboxes   |         ✓         |  ✓  |   ✓   |      |

\* A command's working directory overrides the provider's configured `exec-dir`.

#### Notes

- GKE gains working directory and env support with the agent-sandbox v1.0 client. This is a non-trivial upgrade to the currently-used version and will land in a future update.
- Smol Machines Cloud runs commands without args in a login shell (`/bin/sh -lc`), so profile settings such as `PATH` apply. With args the program runs directly and they don't.
- Baseten runs each command at most once, even across activity retries. If a retry can't confirm that an earlier attempt delivered the command's stdin, or sending stdin fails while the command is running, it kills the command and fails with a non-retryable `ApplicationError` of type `CommandOutcomeUnknown` (`compute.ErrorTypeCommandOutcomeUnknown`). The command may have run, so check its effects before running it again.
- Blaxel's per-sandbox HTTP API supports stdin, however the SDK has no corresponding method. Until it does stdin will remain unspported here.

### Provider configuration

**Smol Machines Cloud** — `compute.ProviderTypeSmolCloud`

Set `SMOL_CLOUD_TOKEN` on the Temporal activity worker and blank-import
`github.com/temporal-community/sandbox-orchestration-harness/sdk/compute/smolcloud`
where the worker registers activities. The token is read from the worker's
environment, never from the workflow's provider config. An optional
`SMOL_CLOUD_URL` on the worker selects another control-plane endpoint.

```go
provider := sandbox.Provider{
    Type: compute.ProviderTypeSmolCloud,
    Config: map[string]string{
        "image": "python:3.12-alpine",
        "network": "open", // required for uncached image pulls; allows guest egress
    },
}
```

The `image` is required. Optional config keys are `cpus`, `memory-mb`, and
`disk-gb` (positive integers) and `network` (`blocked`, `open`, or
`allowCidrs`). The default size is 1 vCPU and 512 MB; machines are created
branchable so they can produce checkpoints.

Network access defaults to `blocked`. An uncached registry image cannot be
pulled in that mode. For restricted egress, set `network` to `allowCidrs` and
provide comma-separated `allow-cidrs` and/or `allow-hosts` entries, including
all registry hosts needed for the image pull. `open` allows unrestricted guest
egress. Snapshot returns a durable checkpoint while the source keeps running;
restore creates a separate VM with the configured network policy. Older cloud
servers force blocked egress on restore; the provider checks the response and
refuses to boot if its network policy does not match the requested policy.
HTTP API calls run on the Temporal activity worker; the sandbox image does
not need a Temporal worker.

Bootstrap, lifecycle policy and branchability have separate configuration keys:

| Key          | Values and defaults                                                                                                                                                |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `bootstrap`  | `worker` (default) supplies `TEMPORAL_TASK_QUEUE`; `none` sends an empty guest environment.                                                                        |
| `lifecycle`  | `standard` (default) retains existing operations; `fresh` permits commands and stop, requires `NoIdleTimeout`, and refuses suspend, resume, snapshots and restore. |
| `branchable` | `true` by default; `false` disables checkpoint creation and restore. Fresh lifecycle defaults to `false` and rejects explicit `true`.                              |

Go callers can import `smolcloud` and use `smolcloud.ConfigKeyBootstrap`, `smolcloud.ConfigKeyLifecycle` and `smolcloud.ConfigKeyBranchable` as map keys.

To run a process without a Temporal Worker inside the machine, set `bootstrap=none` and `lifecycle=fresh`. Omitting these keys keeps the existing requests and operations. Bootstrap alone does not change lifecycle permissions. The provider does not copy Worker or Namespace credentials into guest requests. Package the process and its nonsecret settings in the image. Use an immutable image reference when image content must stay fixed.

`lifecycle` and `branchable` resolve into the shared `compute.ExecutionPolicy`. The SDK and `SandboxWorkflow` resolve these two keys in Workflow code. The provider constructor validates all other configuration inside Activities. The SDK and `SandboxWorkflow` check the initial idle and snapshot options. `SandboxWorkflow` retains the policy for later Updates, including those from attached references. Receiving Activities and direct provider methods check the policy before provider effects. Provider `Start` does not receive idle options; direct callers must enforce those options themselves. These checks do not authenticate callers or change attachment cleanup ownership. Every Worker that runs sandbox Workflows must import the same provider packages so replay resolves the same policy.

The queue derived name and harness ownership label stay in use. A configuration that sets any of the three keys also gets a configuration digest label that binds queue, settings, image reference, resources and network policy. On a create conflict, such a configuration adopts only one machine with that name, matching ownership, digest and network policy. Conflicting resources are neither modified nor deleted. Failed creation with these settings is cleaned up when the response identifies the allocated machine, including a partial response that fails decoding. Fresh lifecycle refuses paused adoption, including a pause observed during readiness checks. Labels provide retry reconciliation within the trusted provider account, not attestation or protection from account administrators. An image tag can change content without changing its reference.

Fresh starts return `compute.ProviderStatus` with `instance_id`, `provider_type`, `task_queue_name` and `configuration_digest`. Retain the complete status and selected provider configuration for later calls and retries. Receiving Activities reject incomplete context or a conflicting provider. SmolCloud checks configuration locally, then remote identity, ownership, name and network before commands or deletion. A missing resource makes stop succeed. Legacy status contains only `instance_id`; completely discarded context can resemble legacy input. These checks reconcile trusted inputs, not caller identity.

`SandboxWorkflow` owns the compute lifecycle. Completing or canceling an attached caller leaves compute running; `RequestStop` asks `SandboxWorkflow` to stop. On either lifecycle profile, cancellation during ordinary Start waits for the Activity result and initialization handler before cleanup. Cleanup requires a known resource identity; lost results and failed cleanup do not prove deletion. `StartToClose` limits each attempt, not total shutdown time. Snapshot initialization does not use this wait and drain policy.

Deploy `SandboxWorkflow` and receiving Activity Workers together after existing sandbox Workflows and their callers finish on compatible Workers. Enable new starts only after deployment; let them finish before rollback. Affected pending Start histories and nested `resource_binding` payloads require compatible Workers. Automatic migration and mixed receiver deployments are unsupported.

CPU and memory values must fit positive `int32` values for every configuration, as required by the API wire format. Disk values keep the existing positive host integer range. These checks do not qualify account quotas or live capacity.

With standard lifecycle and branching enabled, restore keeps the existing checkpoint behavior. The restore API accepts name and network but no configuration labels or bootstrap override, so it cannot change the saved guest environment. Configurations with the digest label therefore refuse conflict adoption if the restored resource lacks matching labels. Fresh lifecycle always refuses restore before HTTP.

Unaffected retained histories replay unchanged. Histories whose configuration used `lifecycle` or `branchable` before those settings existed remain excluded. The retained pending Start cancellation fixture records the old close behavior and is explicitly outside the new execution contract; its bytes remain historical evidence. Provider behavior is covered by fake HTTP tests. Local Temporal tests cover fresh execution, attachment isolation, owner cleanup and supported replay. Live SmolCloud execution and a complete process demo remain unqualified.

**Crafting** — `compute.ProviderTypeCrafting`

Requires the `cs` CLI on the worker host. A Crafting sandbox is a workspace plus the dependency workloads it talks to, so snapshots are composite: naming `dependencies` captures their data alongside the workspace home, and a fork restores both together.

The provider is a thin adapter over [`crafting-demo/lightweight-go-client`](https://github.com/crafting-demo/lightweight-go-client), a standalone Go client for Crafting sandboxes that carries the CLI mechanics and has no dependencies outside the standard library.

| Key                                             | Description                                                                                                                           |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `template`                                      | Crafting Template new sandboxes are created from (required)                                                                           |
| `workspace`                                     | Workspace workload used for commands and snapshots (required)                                                                         |
| `dependencies`                                  | Comma-separated dependency workloads whose data is part of a snapshot                                                                 |
| `folder` / `snapshot-folder` / `org` / `region` | Placement (optional)                                                                                                                  |
| `use-pool`                                      | Claim from a Sandbox Pool for faster starts (default: `auto`)                                                                         |
| `snapshot-base`                                 | Also capture the workspace root filesystem (default: `false`)                                                                         |
| `home-includes` / `home-excludes`               | Paths captured in a home snapshot (default: all of `$HOME`)                                                                           |
| `exec-uid` / `exec-dir`                         | Identity and default working directory for commands (default: uid 1000); `WithWorkingDirectory` overrides the directory               |
| `token` / `config-dir`                          | Service-account token and isolated CLI state. Omit `token` when the worker runs inside a Crafting sandbox and already has credentials |

`sdk/compute/crafting/agent-sandbox.yaml` is a reference template with a workspace and a Postgres dependency. Create it once per organization:

```sh
cs template create agent-sandbox sdk/compute/crafting/agent-sandbox.yaml
```

To run the `database-fork` example against it:

```sh
export SANDBOX_PROVIDER=crafting
export SANDBOX_PROVIDER_CONFIG='{"template":"agent-sandbox","workspace":"dev","dependencies":"db"}'
```

**E2B** — `compute.ProviderTypeE2B`

| Key           | Description                                                  |
| ------------- | ------------------------------------------------------------ |
| `template-id` | E2B sandbox template ID. API key is read from `E2B_API_KEY`. |
| `lifetime`    | Sandbox maximum lifetime as a Go duration (default: `1h`). Replaces the `timeout` setting from v1. |

**Daytona** — `compute.ProviderTypeDaytona`

| Key      | Description                      |
| -------- | -------------------------------- |
| `image`  | Docker image to run (required)   |
| `region` | Daytona target region (optional) |

**AgentCore Runtime** — `compute.ProviderTypeAgentCoreRuntime`

| Key                 | Description                            |
| ------------------- | -------------------------------------- |
| `agent-runtime-arn` | ARN of the AgentCore Runtime to invoke |

**Modal** — `compute.ProviderTypeModal`

| Key        | Description                                                                     |
| ---------- | ------------------------------------------------------------------------------- |
| `image`    | Container image reference (required)                                            |
| `app-name` | Modal app name (default: `temporal-sandbox-example`)                            |
| `lifetime` | Sandbox maximum lifetime as a Go duration, up to `24h` (default: `24h`) |

**GKE Agent Sandbox** — `compute.ProviderTypeGKEAgentSandbox`

| Key         | Description                               |
| ----------- | ----------------------------------------- |
| `template`  | Agent Sandbox template name (required)    |
| `namespace` | Kubernetes namespace (default: `default`) |

Snapshot operations require the `podsnapshot.gke.io/v1alpha1` CRDs and a gVisor-enabled node pool. Kubernetes credentials are resolved from the in-cluster service account or `$KUBECONFIG`.

**Blaxel** — `compute.ProviderTypeBlaxel`

Set `BL_API_KEY` and `BL_WORKSPACE` on the Temporal activity worker. They are
read from the worker's environment, never from the workflow's provider
config. Without them the provider uses the workspace and credentials of
`bl login`.

```go
provider := sandbox.Provider{
    Type:   compute.ProviderTypeBlaxel,
    Config: map[string]string{"image": "blaxel/base-image:latest"},
}
```

| Key         | Description                                                                                                                                                                                             |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `image`     | Blaxel sandbox image (default: `blaxel/base-image:latest`), or the name of a sandbox template in the workspace, such as `my-template`. Other registry images, such as `ubuntu:26.04`, are not accepted. |
| `memory-mb` | Memory in MB, which also sets the CPU count (default: Blaxel's)                                                                                                                                         |
| `region`    | Region such as `us-pdx-1` (default: `BL_REGION` on the worker, else chosen by Blaxel)                                                                                                                   |

Commands run from the activity worker through the sandbox's HTTP API, so the
image does not need a Temporal worker. Each command takes about 0.5 s longer
than it runs. A command runs once per activity: a retried attempt waits for the
process its first attempt started instead of starting another. A command still
running at the activity's timeout is killed and fails without a retry. A
request Blaxel rejects (an API key or workspace it refuses, an image or region
it does not accept, a sandbox that is gone) also fails without a retry, and a
sandbox that fails to start is deleted and fails `Start` without a retry.

Output is read from the sandbox's process logs. A command fails without a
retry, with error type `OutputTooLarge`, rather than return part of its output
when the output is over 1.5 MiB as the activity's result (as Temporal encodes
it: JSON turns `<`, `>`, `&` and control characters into six bytes each;
Temporal's default payload limit is 2 MiB), or over what the logs return: the
last 4 MB of each stream, less only when large outputs of earlier commands fill
the sandbox's log budget (10% of its memory). The provider sets
`SANDBOX_DISABLE_PROCESS_LOGGING=true` in its sandboxes, so command output does
not appear in the Blaxel console's logs: copying it there line by line would
make 60,000 short lines take about 100 s instead of under 1 s.

Snapshots are workspace objects that outlive their source sandbox; the source
keeps running while one is taken. A fork starts from the snapshot, so `image`,
`memory-mb` and `region` apply only to `Start`.

The examples other than `database-fork` set Modal with `ubuntu:26.04` in their
`workflow.go`. To run one on Blaxel, set its provider to
`compute.ProviderTypeBlaxel` with `"image": "blaxel/base-image:latest"`.

`sdk/compute/blaxel/postgres/` is a reference sandbox template that runs
Postgres. Push it once per workspace:

```sh
cd sdk/compute/blaxel/postgres && bl push
```

To run the `database-fork` example against it, which needs snapshots (¶) and is
not built by `make bins`:

```sh
export SANDBOX_PROVIDER=blaxel
export SANDBOX_PROVIDER_CONFIG='{"image":"temporal-postgres"}'
```

**Baseten Sandboxes** — `compute.ProviderTypeBaseten`

Set `BASETEN_API_KEY` on the Temporal activity worker. It is read from the
worker's environment, never from the workflow's provider config. The provider
exchanges it for short-lived sandbox access tokens and renews them itself.

```go
provider := sandbox.Provider{
    Type:   compute.ProviderTypeBaseten,
    Config: map[string]string{"image": "baseten/base-image:latest"},
}
```

| Key         | Description                                                                                                   |
| ----------- | ------------------------------------------------------------------------------------------------------------- |
| `image`     | Sandbox image with its tag (default: `baseten/base-image:latest`), a built-in image or one built in your team |
| `memory-mb` | Memory in MB, which also sets the CPU count (default: Baseten's, 4096)                                        |
| `region`    | Region such as `us-pdx-1` (default: Baseten's)                                                                |
| `team-id`   | Team to create sandboxes in; required only for API keys in more than one team                                 |

Commands run from the activity worker through the sandbox's HTTP API, so the
image does not need a Temporal worker. Each command takes about 0.5 s longer
than it runs. A command runs once per activity: a retried attempt waits for the
process its first attempt started instead of starting another. A command still
running at the activity's timeout is killed and fails without a retry. A
request Baseten rejects (an API key it refuses, an unknown image or region, a
sandbox that is gone) also fails without a retry, and a sandbox that fails to
start is deleted and fails `Start` without a retry.

Output is read from the sandbox's process logs. A command fails without a
retry, with error type `OutputTooLarge`, rather than return part of its output
when the output is over 1.5 MiB as the activity's result (as Temporal encodes
it: JSON turns `<`, `>`, `&` and control characters into six bytes each;
Temporal's default payload limit is 2 MiB), or over what the logs return. The
provider sets `SANDBOX_DISABLE_PROCESS_LOGGING=true` in its sandboxes, so
command output does not appear in the sandbox's runtime logs: copying it there
line by line makes 60,000 short lines take about 100 s instead of under 1 s.

Baseten Sandboxes have no snapshots or standby API, so the `snapshot-fork`,
`database-fork` and `explicit-suspend-resume` examples do not run on them. In
`auto-suspend`, the idle suspend fails and is logged, and the sandbox goes on
standby by itself. The other examples set Modal with
`ubuntu:26.04` in their `workflow.go`; to run one on Baseten, set its provider
to `compute.ProviderTypeBaseten` with `"image": "baseten/base-image:latest"`.

### Adding a provider

1. Create a package under `sdk/compute/<name>/`.
2. Implement `compute.Provider`. Return `errors.ErrUnsupported` for unimplemented operations.
   Declare the command options the provider honors, such as `const supportedOptions = command.WorkingDirectory | command.Env` (or `command.NoOptions`). `ExecuteCommand` starts with `compute.RefuseUnsupportedOptions(options, myType, supportedOptions)`, so any other option is refused before the provider is contacted. Pass each honored option to the provider's API.
3. Call `compute.Register(myType, constructor)` in an `init()` function.
4. Blank-import the package wherever you register workers.

## Examples

Each example is a self-contained Go module with a `starter` binary and a `worker` binary.

| Example                            | What it shows                                                                                                |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `examples/file-management`         | Sequential shell commands (create, read, list files)                                                         |
| `examples/auto-suspend`            | Auto-suspend via `WithIdleTimeout`; file persists across suspend/resume                                      |
| `examples/explicit-suspend-resume` | Manual `Suspend` and `Resume` calls                                                                          |
| `examples/shared-sandbox`          | Two child workflows sharing one sandbox via `Ref`/`AttachToSandbox`                                          |
| `examples/detached-sandbox`        | `CleanupDisabled` sandbox handed off to an independent workflow                                              |
| `examples/snapshot-fork`           | Snapshot an origin sandbox then branch two independent forks from it                                         |
| `examples/database-fork`           | Snapshot a sandbox that holds database state as well as files, then apply a different migration in each fork |

### Running an example

**Prerequisites**

- Go 1.26+
- A running Temporal server (`temporal server start-dev`)
- Credentials for the compute provider used by the example

**Build**

```sh
make bins   # builds starter and worker binaries for all examples
```

Or build a single example:

```sh
cd examples/file-management && go build -o starter ./cmd/starter && go build -o worker ./cmd/worker
```

**Run**

Start the worker:

```sh
./examples/file-management/worker
```

Start the workflow:

```sh
./examples/file-management/starter
```

The `database-fork` example is provider-agnostic and reads its provider from the environment. The sandbox needs a `psql` client and the standard libpq variables (`PGHOST`, `PGUSER`, ...) pointing at a Postgres database. Forks only get isolated rows when the provider's snapshots include that database.

```sh
export SANDBOX_PROVIDER=<provider type>                     # required, e.g. the value of a compute.ProviderType* constant
export SANDBOX_PROVIDER_CONFIG='{"key":"value"}'            # provider configuration as a JSON object of strings
```

## Repository layout

```
sdk/
  sandbox.go              # Sandbox interface, NewSandbox, AttachToSandbox, WithSnapshot
  sandbox_activity.go     # Register(), SendSandbox* activities
  compute/
    provider.go           # Provider interface, types, constants
    registry.go           # Register / Lookup
    agentcore/provider.go # AWS AgentCore Runtime provider
    baseten/provider.go   # Baseten Sandboxes provider
    blaxel/               # Blaxel provider + reference Postgres sandbox template
    crafting/             # Crafting provider + reference sandbox template
    daytona/provider.go   # Daytona provider
    e2b/provider.go       # E2B provider
    modal/provider.go     # Modal provider
    gkeagentsandbox/      # GKE Agent Sandbox provider
  workflow/
    interface.go          # Update/signal names, timeout constants, shared types
    workflow.go           # SandboxWorkflow
    activities.go         # StartSandbox, StopSandbox, Suspend/Resume/Snapshot/ExecuteCommand

examples/
  auto-suspend/
  database-fork/
  detached-sandbox/
  explicit-suspend-resume/
  file-management/
  shared-sandbox/
  snapshot-fork/
```
