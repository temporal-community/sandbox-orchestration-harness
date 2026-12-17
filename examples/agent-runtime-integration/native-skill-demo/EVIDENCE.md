# Fixed native Skill evidence

## What the demo does and its expected result

This demo runs the fixed order-summary Skill through the native CLI in a Docker job allocated by the Go compute owner. The real Python helper reads an order file and writes a report. The owner checks the native result against the actual report file and an independent calculation.

For `orders-a.json`, expect 3 rows, total 14, and category totals `books=3`, `tools=11`. For `orders-b.json`, expect 2 rows, total 18, and category totals `books=-2`, `tools=20`. The native model decisions are scripted; the Skill, helper, files and container lifecycle are real.

Use the [README](README.md) for prerequisites and run commands, [EXPERIMENT.md](EXPERIMENT.md) for the design, and the [master checklist](../EVIDENCE.md) to compare demos.

## Proven capabilities

✅ Proven by this demo's own executed evidence. ⬜ Unchecked: the feature is absent or its required behavior is not proven. The next two sections distinguish those cases. Tier colors and numbers group capabilities; they do not imply cumulative readiness.

The check IDs and claim text match the master exactly. Fixture names, test counts and observations belong in the evidence details, not in the check wording. A demo receives no credit from another demo.

### 🟦 1️⃣ Compute ownership

| ID | Invariant check | Status |
| --- | --- | --- |
| T1-01 | The Go owner allocates the job through the harness, and the Connector attaches to that admitted resource. | ✅ |
| T1-02 | Identity checks reject incompatible package, resource or input bindings. | ✅ |
| T1-03 | The native CLI, Skill and helper execute inside the job; Temporal Workers and orchestration execute outside it. | ✅ |
| T1-04 | The native job receives no Temporal Worker or Namespace credential. | ✅ |

### 🟩 2️⃣ Skills and results

| ID | Invariant check | Status |
| --- | --- | --- |
| T2-01 | The native CLI invokes a packaged Skill and its real helper. | ✅ |
| T2-02 | Two fixture inputs produce different expected results and distinct job identities. | ✅ |
| T2-03 | The owner validates the actual result file before reporting success; a text reply alone is insufficient. | ✅ |
| T2-04 | A later connection reuses the admitted native execution and retained session files. | ✅ |
| T2-05 | Caller configuration selects two different Skills and result schemas without production code changes. | ⬜ |
| T2-06 | A real large payload is stored and decoded through the configured payload converter. | ⬜ |

### 🟨 3️⃣ Failure and recovery

| ID | Invariant check | Status |
| --- | --- | --- |
| T3-01 | Cancellation of active work requires native process stop and checked removal of the exact owned job container. | ✅ |
| T3-02 | A missing, stale or invalid required artifact prevents owner success. | ✅ |
| T3-03 | Failed native-stop acknowledgement prevents owner success even when container deletion succeeds. | ✅ |
| T3-04 | An injected refusal to delete the exact owned container prevents owner success after valid native execution. | ⬜ |
| T3-05 | A duplicate native launch is refused. | ✅ |
| T3-06 | Native stop includes an owned child outside the CLI's original process group. | ✅ |
| T3-07 | An outside Python Worker loss is exercised, and the owner settles with checked cleanup. | ✅ |
| T3-08 | Interrupted execution repeats on retained session files, and a repeat-safe fixture effect remains correct. | ⬜ |
| T3-09 | Live consumer failure or no progress leaves the running job distinct from successful or cancelled work. | ⬜ |
| T3-10 | An allocated owner is recovered after initial consumer persistence fails; unresolved ownership prevents teardown. | ⬜ |
| T3-11 | Stack shutdown settles admitted owners and checks exact job-container absence before service teardown. | ⬜ |

### 🟪 4️⃣ Live visibility

| ID | Invariant check | Status |
| --- | --- | --- |
| T4-01 | Retained logs expose actual native Skill/tool requests and helper output. | ✅ |
| T4-02 | The caller receives the validated final result. | ✅ |
| T4-03 | An outside live consumer observes native text and tool activity before the owner completes. | ⬜ |
| T4-04 | The pinned upstream browser console creates both fixtures through the Go owner and displays live Skill/tool activity. | ⬜ |
| T4-05 | The browser displays actual helper result payloads for both fixtures. | ⬜ |
| T4-06 | Browser reconnect during execution retains the admitted job and cursor without another native launch. | ⬜ |
| T4-07 | CLI consumer reconnect retains the admitted job and saved cursor without another native launch. | ⬜ |
| T4-08 | An API stop/restart preserves the running execution and saved consumer, and its cursor then advances. | ⬜ |
| T4-09 | One browser chat window continuously retains the complete conversation transcript through completion. | ⬜ |
| T4-10 | A cold browser context reconstructs the complete completed conversation and nested tool activity. | ⬜ |

### 🟧 5️⃣ Deployment and repeatability

| ID | Invariant check | Status |
| --- | --- | --- |
| T5-01 | The README documents prerequisites, required local files, start, run, checks and safe cleanup commands. | ✅ |
| T5-02 | The recorded runtime qualification suite completes with zero skipped tests. | ✅ |
| T5-03 | Positive type checks pass, and negative type probes reject the intended errors. | ✅ |
| T5-04 | The tested package, image and source identities are recorded with pinned runtime dependencies. | ✅ |
| T5-05 | Docker Compose runs separate supporting services and preserves the host command path. | ⬜ |
| T5-06 | Hosted CI verifies the current documented runtime source. | ✅ |

## Features it does not provide

- **T2-05:** The Skill, prompts and result schema are fixed. Caller configuration does not select unrelated Skills.
- **T3-09, T3-10:** There is no outside live consumer or API consumer-state recovery path.
- **T3-11, T5-05:** There is no Compose stack or stack-level drain. The host path still checks each owned job's native stop and deletion.
- **T4-03 through T4-10:** There is no live event consumer, browser console or continuous browser chat transcript. Retained model logs and final starter results provide the available visibility.
- Paid inference is not provided. The synthetic model does not establish real model usage or cost accuracy.
- Confidentiality from the host operator and confinement for hostile code are not provided by the trusted local Docker setup.

## Behavior that remains untested

- **T2-06:** Actual large-payload offload and decoding are not established by this demo's evidence.
- **T3-04:** Refusal to delete the exact owned container after otherwise successful native work is not separately injected.
- **T3-08:** Worker-loss tests do not establish a repeated native effect that remains correct on retained session files.
- General replacement-host recovery and exactly-once tool effects are not established.
- Native macOS, Windows PowerShell and all Docker Desktop backends are not qualified.
- Live cloud allocation, minimum RAM/disk, load limits, human adoption and production readiness are not established.

## Exact tests, evidence and reproduction details

The following observations support this demo's checked items. They do not change the invariant claim text or provide proof for another demo. Native stop and owner deletion remain separate checks.

### Observed source and runs

The hosted baseline is commit [`9e344c3f92a84b0824f2c25c60cfe0f9eef4686a`](https://github.com/temporal-community/sandbox-orchestration-harness/commit/9e344c3f92a84b0824f2c25c60cfe0f9eef4686a). Both runs finish successfully on that exact source:

- [Pull request workflow](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656907380), including the [skill-demo job](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656907380/job/149547073551).
- [Push workflow](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656892683), including the [skill-demo job](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656892683/job/149547021570).

The fixed runtime and its tests remain byte-identical to that baseline during the later Agent Kit Compose work. Subsequent evidence navigation edits do not constitute another runtime test. The recent Agent Kit local run is not presented as a new fixed-demo run.

The PR run's `skill-demo-evidence` artifact contains the reports, native model/Worker/server logs, negative type output and runtime identity. Its `native-live-tests.log` records **9 executed tests, 0 skipped, OK**, in 1059.252 seconds. The CI retention period is seven days; the workflow links and this source-bound result remain useful after artifact expiry, but cannot replace expired raw files.

### Executed checks and observations

| Tier | Proven | Executed check | Observation that supports the claim |
| --- | --- | --- | --- |
| 🟦 1️⃣ | [x] Go compute ownership | Ordinary starter, `TestLocalProviderRuntime` and live owner histories | The Go owner allocates one admitted job through the harness; the Connector attaches to that exact resource. |
| 🟦 1️⃣ | [x] Execution placement | Native image/provider configuration and actual container journeys | Native CLI, Skill and helper run inside the job; Workers and orchestration run outside. No guest Worker or Namespace credential is supplied. |
| 🟦 1️⃣ | [x] Package and attachment refusals | `TestLocalAdmissionAndRefusal`, admission tests and connector tests | Missing package files, wrong binding fields and unsupported execution overrides refuse before valid attachment. |
| 🟦 1️⃣ | [x] Actual provider lifecycle | `TestLocalProviderRuntime` and runtime tests | Local Docker allocation, native readiness/version, command behavior and deletion are exercised. |
| 🟩 2️⃣ | [x] Useful native Skill execution | Ordinary starter with `orders-a.json` and `orders-b.json` in CI | Native Skill/Bash calls return actual helper output. Go compares the native report, actual file and independent input calculation. |
| 🟩 2️⃣ | [x] Input and job binding | Both starter reports and provider/binding checks | Distinct job IDs and exact input hashes accompany different expected summaries. |
| 🟩 2️⃣ | [x] Native session reuse | Ordinary two-connection path and scripted reconnect test | The second connection reads the existing result from the same admitted container/session files. This is not a live UI reconnect. |
| 🟨 3️⃣ | [x] Active cancellation | `test_active_helper_cancellation` | Owner cancellation requires native stop and exact owned-container removal. |
| 🟨 3️⃣ | [x] Invalid result refusal | `test_failed_helper_and_stale_result_refuse`, `test_fabricated_native_output_disagrees_with_actual_file` | Helper failure, stale files and fabricated native output cannot establish success. |
| 🟨 3️⃣ | [x] Failed-stop refusal | `test_failed_stop_despite_successful_deletion_refuses` | Failed process-stop acknowledgement prevents owner success even when deletion succeeds. |
| 🟨 3️⃣ | [x] Process-tree stop | `test_duplicate_refusal_and_detached_child_shutdown` | Duplicate launch refuses, and stop observes no remaining owned processes, including a detached child. |
| 🟨 3️⃣ | [x] Uncertain connection replies | Binding conflict, lost launch/connect reply and pre-reply cancellation tests listed below | Conflicting identity and uncertain communication do not establish an unproved successful result; exact-launch retry is checked. |
| 🟨 3️⃣ | [x] Outside Worker loss | `test_graceful_worker_loss`, `test_abrupt_worker_loss_and_stranded_launcher` | Graceful and abrupt Python Worker loss exercise bounded settlement and owner cleanup. |
| 🟪 4️⃣ | [x] Inspectable tool activity | Retained `native-model.log` and model/tool assertions | Model logs expose actual Skill/Bash requests and observed helper output. |
| 🟪 4️⃣ | [x] Final result delivery | Both ordinary starter reports | The starter returns the validated final report; this does not establish live event delivery. |
| 🟧 5️⃣ | [x] Repeatable host setup | README commands and exact-head CI execution | Pinned package/image preparation, ordinary runs, checks and cleanup execute through the documented host path. |
| 🟧 5️⃣ | [x] Type boundaries | Positive Pyright and intended negative file | Negative output has exactly three intended errors. A failed checker is expected only for that negative probe. |
| 🟧 5️⃣ | [x] Shared implementation | Shared support conformance in CI | This demo imports the existing support module; no copied replacement is required. |
| 🟧 5️⃣ | [x] Source-bound live qualification | Retained exact-head `native-live-tests.log` | Nine live tests execute with zero skips; runtime and tests match the named hosted baseline during the later Compose work. |

#### Actual order reports

| Input | Observed job ID | Rows | Total | Category totals |
| --- | --- | --- | --- | --- |
| `orders-a.json` | `3a293996-d545-4594-a601-15e82a56670f` | 3 | 14 | `books=3`, `tools=11` |
| `orders-b.json` | `ca23bd0a-df0b-4b70-a7ef-8344b3ce3551` | 2 | 18 | `books=-2`, `tools=20` |

These values come from the retained PR artifact, not only the fixture's expected constants. The scripted model selects tools and reads their output; it does not calculate a substitute report.

### Complete live failure suite

All nine methods below execute in the retained CI suite. Test fallback removal contains failed fixtures only after assertions; it is not accepted as owner cleanup proof.

| Test in [tests/test_live.py](tests/test_live.py) | What is exercised and required |
| --- | --- |
| `test_active_helper_cancellation` | Cancel an active helper; require failed/cancelled work with native stop and owned cleanup. |
| `test_failed_helper_and_stale_result_refuse` | Reject helper failure and stale result substitution. |
| `test_fabricated_native_output_disagrees_with_actual_file` | Reject native text that disagrees with the independently read file. |
| `test_failed_stop_despite_successful_deletion_refuses` | Keep the owner unsuccessful when process-stop acknowledgement fails, even if compute is deleted. |
| `test_binding_conflict_and_lost_launch_reply_refuse` | Exercise conflicting attachment identity and a lost launch response without accepting an unproved result. |
| `test_graceful_worker_loss` | Exercise graceful outside Python Worker loss and the bounded owner failure/cleanup path. |
| `test_lost_connect_reply_preserves_the_exact_native_launch` | Lose a connect reply after launch; require the exact launch identity to survive retry. |
| `test_launch_cancellation_before_connect_reply` | Cancel while the native connection reply is pending; require bounded settlement and cleanup. |
| `test_abrupt_worker_loss_and_stranded_launcher` | Kill the outside Python Worker; exercise stranded-launcher handling and owner cleanup. |

The [CI definition](../../../.github/workflows/tests.yml) also runs Go provider checks, vet, Python admission/model/connector/runtime checks, ordinary starter assertions and type probes. The separate SDK job requires fresh lifecycle, initialization, attachment ownership and retained replay tests. SDK replay evidence does not establish live cloud execution.

### Reproduce and retain proof

Follow the README's prerequisites, preparation and ordinary two-input commands. Use its Checks and limits section for unit/type checks. The live suite requires the local server and Go Worker, with the ordinary Python Worker stopped so fixtures own that queue:

```sh
NATIVE_DEMO_LIVE=1 NATIVE_DEMO_IMAGE="$IMAGE" NATIVE_DEMO_PACKAGE="$PACKAGE" \
  .venv/bin/python -m unittest discover -s tests -p test_live.py -v
```

Allow about twenty minutes for the live suite. Retain its complete output, both ordinary reports, `.build/runtime.json` and the model/Worker/server logs. Record exact source and image/package identity, command exits and skips. Runtime checks skip without the required environment; skipped tests provide no runtime proof.
