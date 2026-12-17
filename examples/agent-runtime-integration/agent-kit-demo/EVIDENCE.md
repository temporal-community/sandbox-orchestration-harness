# Agent Kit evidence

## What the demo does and its expected result

This demo uses the pinned upstream Agent Kit browser console to start native Skill jobs through the existing Go compute owner. Docker Compose runs separate supporting services. The native CLI, Skill and helper execute in a job container.

The order fixture produces `rows=3`, `total=14`, `books=3` and `tools=11`. The line fixture produces `nonempty_lines=3` and `last_line="third line"`. The browser shows streamed native text and Skill/Bash activity while the job runs. Expand the tool result in Logs to read the actual helper output.

The ordinary order and line fixtures emit `Synthetic progress.` and placeholder usage counts. The opt-in reconciliation suite emits tool calls without intermediate narration and returns actual computed results. All model responses are scripted without inference. Native tools, files, validation and cleanup are real. The stock chat pane replaces streamed text with final typed output; it does not keep a continuous complete transcript.

Use the [README](README.md) for prerequisites and run commands, [EXPERIMENT.md](EXPERIMENT.md) for container roles and data flow, and the [master checklist](../EVIDENCE.md) to compare demos.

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
| T2-05 | Caller configuration selects two different Skills and result schemas without production code changes. | ✅ |
| T2-06 | A real large payload is stored and decoded through the configured payload converter. | ✅ |

### 🟨 3️⃣ Failure and recovery

| ID | Invariant check | Status |
| --- | --- | --- |
| T3-01 | Cancellation of active work requires native process stop and checked removal of the exact owned job container. | ✅ |
| T3-02 | A missing, stale or invalid required artifact prevents owner success. | ✅ |
| T3-03 | Failed native-stop acknowledgement prevents owner success even when container deletion succeeds. | ✅ |
| T3-04 | An injected refusal to delete the exact owned container prevents owner success after valid native execution. | ✅ |
| T3-05 | A duplicate native launch is refused. | ✅ |
| T3-06 | Native stop includes an owned child outside the CLI's original process group. | ✅ |
| T3-07 | An outside Python Worker loss is exercised, and the owner settles with checked cleanup. | ✅ |
| T3-08 | Interrupted execution repeats on retained session files, and a repeat-safe fixture effect remains correct. | ✅ |
| T3-09 | Live consumer failure or no progress leaves the running job distinct from successful or cancelled work. | ✅ |
| T3-10 | An allocated owner is recovered after initial consumer persistence fails; unresolved ownership prevents teardown. | ✅ |
| T3-11 | Stack shutdown settles admitted owners and checks exact job-container absence before service teardown. | ✅ |

### 🟪 4️⃣ Live visibility

| ID | Invariant check | Status |
| --- | --- | --- |
| T4-01 | Retained logs expose actual native Skill/tool requests and helper output. | ✅ |
| T4-02 | The caller receives the validated final result. | ✅ |
| T4-03 | An outside live consumer observes native text and tool activity before the owner completes. | ✅ |
| T4-04 | The pinned upstream browser console creates both fixtures through the Go owner and displays live Skill/tool activity. | ✅ |
| T4-05 | The browser displays actual helper result payloads for both fixtures. | ✅ |
| T4-06 | Browser reconnect during execution retains the admitted job and cursor without another native launch. | ✅ |
| T4-07 | CLI consumer reconnect retains the admitted job and saved cursor without another native launch. | ✅ |
| T4-08 | An API stop/restart preserves the running execution and saved consumer, and its cursor then advances. | ✅ |
| T4-09 | One browser chat window continuously retains the complete conversation transcript through completion. | ⬜ |
| T4-10 | A cold browser context reconstructs the complete completed conversation and nested tool activity. | ⬜ |

### 🟧 5️⃣ Deployment and repeatability

| ID | Invariant check | Status |
| --- | --- | --- |
| T5-01 | The README documents prerequisites, required local files, start, run, checks and safe cleanup commands. | ✅ |
| T5-02 | The recorded runtime qualification suite completes with zero skipped tests. | ✅ |
| T5-03 | Positive type checks pass, and negative type probes reject the intended errors. | ✅ |
| T5-04 | The tested package, image and source identities are recorded with pinned runtime dependencies. | ✅ |
| T5-05 | Docker Compose runs separate supporting services and preserves the host command path. | ✅ |
| T5-06 | Hosted CI verifies the current documented runtime source. | ⬜ |

## Features it does not provide

- **T4-09:** The stock chat pane does not retain the complete conversation continuously through completion. Logs and terminal receipts retain published events.
- Paid inference is not provided. Synthetic decisions and usage counts do not establish real model cost accuracy.
- Confidentiality from the host operator and confinement for hostile code are not provided. This is trusted local, single-host Docker execution.
- Complete nested telemetry and unlimited event retention are not provided. Root replay can duplicate receipts or omit nested detail; native subagent telemetry is incomplete.

## Behavior that remains untested

- **T4-10:** Complete reconstruction from every cursor or cold browser context is not established. The attempted cold completed-graph reconstruction does not succeed. The checked **T4-06** covers reconnect to the same running session only.
- **T5-06:** Hosted CI does not qualify the uncommitted Compose runtime. Hosted baseline results qualify only their named source.
- General replacement-host recovery and exactly-once tool effects are not established. Recovery checks use retained local compute/session files and a repeat-safe fixture.
- Native macOS, Windows PowerShell and all Docker Desktop backends are not qualified.
- Live cloud allocation, minimum RAM/disk, load limits, human adoption and production readiness are not established.

## Exact tests, evidence and reproduction details

The following observations support this demo's checked items. They do not change the invariant claim text or provide proof for another demo. Original browser captures and full local reports remain in the local verification archive; they are not public downloads in this checkout.

### Native transcript adapter qualification

The concurrent `stack.py demo` launcher waits for native initialization and fresh stock browser activity on the same child run before opening the terminal. Active jobs require observed SSE attachment; closed jobs use separately labeled JavaScript page status observation. A browser opener return value alone is insufficient. Focused checks cover native startup, wrong identities, missing or foreign browser observations, bounded waits, opener logging and reconnect without admission. See the [README launcher commands](README.md#start-the-full-demo) for reproduction. Browser dispatch and terminal source closure do not replace the separate owner artifact and deletion checks.

The opt-in four minute reconciliation suite uses actual native Skill, Glob, Read, Edit, Agent and Bash tools plus the packaged local MCP catalog. Local execution retains the lowercase lookup error, corrected exact SKU lookup, independent inventory calculation, file edit, nested inspection, report generation and a fresh second-turn verification of the existing report. The final native execution takes approximately four minutes and ten seconds; admission and checked owner completion add a few seconds. Its report contains 16,200 cents and input/plan hashes. The final source emits no intermediate assistant narration; its assistant text contains computed JSON results only. A retained same-transport observer disconnect/reconnect on the preceding run remains separate evidence, with its source reuse basis and exact identities in the local suite report. The [suite run command](README.md#four-minute-reconciliation-suite) uses the same owner and safe shutdown.

Local execution of the direct POST path retains 203 original input/output records, a sealed gap-free checkpoint and `mirror_state=disabled` for the four minute suite. The stock browser, terminal and architecture page observe the same admitted job. Closing and reopening the exec viewer changes the active subscriber count from two to one to two while the owner remains running and the API instance remains unchanged. The reopened viewer receives all 203 canonical records with identical content. The owner validates the 431-byte report with a total of 16,200 cents, and the exact job container is absent after completion.

A separate completed run tests archive retention across terminal API container recreation. The replacement container has a different container and process identity, but the named volume retains the same archive UUID and all 203 records. The terminal has separate archive and receipt volumes. These observations establish local disk retention, not replication or replacement-host recovery. Each observation applies only to its tested source and image identities.

Historical additional-mirror evidence reports `mirror_state=undeliverable` separately from its complete local capture because a closed Workflow cannot receive late mirror Signals. That journey also retains an unexpected desktop X connection loss, same-job reconnect and identical duplicate saved records. It does not qualify the current required-only mirroring policy. A separate real order job mounts only telemetry storage read only. Optional capture fails, stock handling continues, the owner completes with checked job deletion, and the native endpoint explicitly reports incomplete capture. No failed observation is represented as a complete transcript.

Earlier native topic journeys qualify the legacy cursor source separately: orders and lines each retain 97 input/output records, and the complex journey retains 103. Disconnect during text output or native nested Agent output, reconnect from the saved global offset, and replay from zero produce identical records. The complex fixture preserves all 30 child output lines and an actual exit-code-7 result. A separate cancellation case retains ten records with an unfinished native block, failed owner and checked container absence. These historical source counts do not describe the new capture cursor.

Actual terminal windows are captured automatically in collapsed, expanded and protocol states. The comparison uses the supplied accepted native screenshot and fresh actual CLI reference runs at 100 columns and 60 rows. These are application window captures, not rendered HTML or screenshots of unrelated agents. The required target is the same supplied content with close presentation. Native chrome, transient animation and precise spacing can differ. These observations do not change the invariant master checklist text or qualify another demo.

| Terminal obligation | Executed proof and reproduction |
| --- | --- |
| Existing execution and both Skills | Submit the two README fixtures through the Go owner. Attach the observer while each runs. Keep capture envelopes, session/job identities, owner outcome and exact-container absence. Compare saved records with the same source replay from zero; compare original native final text with reconstructed blocks. |
| Content and presentation | Run the optional terminal suite below. Retain actual collapsed, expanded and protocol window captures, native CLI reference captures at equal dimensions, and a comparison of supplied text, tools, JSON and errors. Open Ctrl+O and P to inspect original values. |
| Complex activity and interruption | Submit `{"agent_workflow_type":"complex"}` to `/api/sessions`. Observe nested Agent output and exit code 7. Disconnect during nested output and reconnect. In a separate job, stop through the admitted session close API after the first partial delta; retain the incomplete reply and owner cleanup outcome. |
| Replay and independence | Reopen the same capture and session, then compare its record sequence with replay from offset zero. Exiting the observer must not cancel the owner. Inspect the owner independently. |
| Browser and diagnostics | Use the pinned upstream console to create both ordinary fixtures, inspect live Skill/Bash and result output, and check the Go owner artifacts. Run the Compose probe for root reconnect, cancellation and cleanup. Plain host transcript commands remain available. |

From `support/`, run the optional unit and type checks after the README installation:

```bash
PYTHONPATH=. .terminal-venv/bin/python -m unittest discover -s claude_terminal/tests -v
../agent-kit-demo/.venv/bin/pyright --pythonpath .terminal-venv/bin/python claude_terminal
```

From `agent-kit-demo/`, run the publication, archive and fixture checks:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_native_*.py' -v
.venv/bin/python -m unittest discover -s tests -p test_terminal_model.py -v
.venv/bin/python -m unittest discover -s tests -p test_terminal_container.py -v
.venv/bin/python -m unittest discover -s tests -p test_terminal_api.py -v
.venv/bin/python -m unittest discover -s tests -p test_admission_events.py -v
.venv/bin/python -m unittest discover -s tests -p test_service_config.py -v
.venv/bin/python -m unittest discover -s tests -p test_launcher.py -v
.venv/bin/python -m unittest discover -s tests -p test_browser_readiness.py -v
.venv/bin/python -m unittest discover -s tests -p test_workflow_stream_observation.py -v
.venv/bin/python -m unittest discover -s tests -p test_primitive_history.py -v
.venv/bin/python -m unittest discover -s architecture/tests -v
node --test architecture/tests/projection.test.js
.venv/bin/pyright --pythonpath .venv/bin/python
```

The optional terminal, runtime capture-source, launcher and browser observation suites run with zero skips. Capture-source checks do not require Rich. Native capture and delivery tests cover policy differences, stable identity, ordering, conflicting replay, gaps, unknown tails, bounded storage/queues, restart and shutdown. HTTP interleaving checks commit and seal a final record between batch and status reads; the actual terminal receives the complete tail before accepting completion. Optional-policy checks preserve the stock delivery Signal budget. Required-policy checks use the pinned Workflow Stream client and verify cancellation of a hanging publication within its two-second bound without a background flusher or exit-time reflush. Type checks cover the new capture module explicitly.

The terminal suite checks offline EOF, empty replay, valid closure, reader failure and live reconnect from a partial capture. Status remains readable at widths of 20, 40 and 100 columns. Offline replay without a source boundary reports incomplete capture. Partial-byte tails remain errors. CI installs the optional lock in its own environment. Local execution does not qualify hosted CI for uncommitted source. The [experiment report](EXPERIMENT.md#claude-terminal-emulation-boundary) states the public boundaries and limits.

The [standalone adapter and mapping reference](../support/README.md#standalone-native-claude-transcript-adapter) use bare native Claude `stream-json` records. That diagnostic format differs from the versioned capture envelope. It does not use `consumer.events.jsonl` as input. Native execution no longer requires synchronous plain-text archive rendering.

Historical plain adapter qualification retains 90 bare native records for each ordinary fixture. Each owner completes with validated artifacts and exact job-container absence. Standalone rendering produces the same bytes as those saved text files. This earlier archive evidence does not imply that the current Worker still writes those files.

The shared plain adapter suite and mapping example remain unchanged. Current demo tests check unchanged record forwarding and isolation from optional archive/render failures. Model responses remain scripted. Structured native records do not include the interactive terminal screen or CLI stderr, and do not establish a complete nested-event guarantee.

### Source and evidence scope

The hosted baseline is commit [`9e344c3f92a84b0824f2c25c60cfe0f9eef4686a`](https://github.com/temporal-community/sandbox-orchestration-harness/commit/9e344c3f92a84b0824f2c25c60cfe0f9eef4686a). Both the [PR workflow](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656907380) and [push workflow](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48656892683) succeed on that exact source. They qualify the earlier host path, not the later uncommitted Compose/browser implementation.

The local synthetic verification on 2026-12-10 exercises the Compose implementation and failure corrections on that baseline plus uncommitted changes. Runtime source hashes below identify those tested bytes. Documentation edits follow that run. No hosted workflow result is claimed for the uncommitted Compose change.

The native transcript adapter has a separate local qualification above. Its source is newer than the Compose source inventory. The earlier record does not establish the adapter's behavior. The adapter captures native Claude messages before Agent Kit conversion; it does not change the unchecked complete browser transcript or cold replay criteria.

The local record includes a complete lead rerun, three distinct fresh independent roles and a narrow browser tool-output amendment. Original logs, histories, screenshots, native tool captures and reports are retained in the operator's local verification archive. This portable page summarizes them without embedding private archive paths. It is not a replacement for raw captures or a claim of tamper-proof provenance.

### Executed check inventory

| Check | Observed result |
| --- | --- |
| Full host qualification | **28 tests, 0 skipped**, OK, 165.262 seconds in the final completed lead run |
| Demo Go tests | 3 top-level tests plus 13 named subtests pass; 0 skipped |
| Demo and shared-support Go vet | Exit 0 |
| Shared support conformance | 2 Go tests and 2 Python tests pass; 0 skipped |
| Canonical Pyright | Exit 0; 0 errors |
| Native negative type probe | Exactly 3 intended errors; expected checker exit 1 |
| Additional structural type probes | 5 intended construction/access/argument errors rejected |
| Committed Compose probe | Both fixtures, 3 negative requests and 1 cancelled job pass |
| Independent stock-browser work | Four real browser journeys exercise both fixtures, live native activity and reconnect |
| Public refusal probes | 11 admission/membership/operation refusals; separate HTTP recovery, unknown-owner and persistent-save probes |
| API stop/restart | The same running execution and saved consumer survive; root cursor advances from 8 to 28 |
| Safe teardown | 17 admissions settle; all exact job containers and project services are absent; prior unrelated running resources remain present |

The first lead host rerun is interrupted by SIGTERM before its suite summary. It is retained as incomplete, not counted as passing. Completed checks are preserved; the final isolated run above supplies the missing lead proof. Earlier failed build/check attempts and the initial independent findings remain in the archive. The later correction closes missing admission reconciliation and missing direct deletion-refusal proof.

### Executed checks and observations

| Tier | Proven | Exact check or observation | What it establishes |
| --- | --- | --- | --- |
| 🟦 1️⃣ | [x] Effective control boundaries | Live Docker inspection | Only Go/Python Workers receive the socket. Native job/API/model have no socket or Namespace credential. Browser publication is loopback only. |
| 🟦 1️⃣ | [x] Go compute ownership | Ordinary jobs, owner histories and exact native launch/binding observations | The Go owner allocates one admitted job through the harness. The Connector attaches to that existing resource. |
| 🟦 1️⃣ | [x] Identity and attachment refusals | Connector binding tests, job admission tests and Go provider admission tests | Package, resource, configuration and input identities reject incompatible, stale or changed records. |
| 🟦 1️⃣ | [x] Execution placement | Native/service image configuration and live effective inspection | Native CLI, Skills and helpers run inside the job; Workers and orchestration run in separate supporting containers. |
| 🟩 2️⃣ | [x] Two real Skills | `test_two_skills_live_receipts_and_consumer_reconnect` and both browser fixtures | The native CLI invokes Skill/Bash and produces different order and line artifacts without production code changes. |
| 🟩 2️⃣ | [x] Actual payload conversion | `test_actual_payload_storage_and_inline_control_boundary` | The configured converter offloads/decodes a real large payload while Go/Python control data remains inline. |
| 🟩 2️⃣ | [x] Actual artifact validation | Successful fixture owner outcomes and Go artifact boundary tests | Declared files, paths, bounds and digests are checked before owner success. Native text alone is insufficient. |
| 🟨 3️⃣ | [x] Consumer/API failures remain distinct | `test_consumer_failure_and_no_progress_leave_job_running` and actual API interruption | Destination failure, no progress and API loss do not imply successful completion or job cancellation. |
| 🟨 3️⃣ | [x] Go-owned cancellation | `test_cancellation_stops_native_and_deletes_owned_compute` and Compose cancellation | Owner cancellation settles the native job and checks its exact resource. |
| 🟨 3️⃣ | [x] Missing artifact refusal | `test_missing_artifact_refuses_success` | A successful native text result cannot replace a declared file. |
| 🟨 3️⃣ | [x] Failed-stop refusal | `test_failed_native_stop_cannot_be_hidden_by_deletion` | Deletion alone cannot hide a missing native process-stop acknowledgement. |
| 🟨 3️⃣ | [x] Exact owned-deletion refusal | `test_owned_deletion_failure_prevents_owner_success` | Real Docker `rm` refusal after native success makes the actual owner fail and clears its success result. |
| 🟨 3️⃣ | [x] Incomplete admission recovery | `test_partial_admission_is_recovered_before_drain` | An actual allocated owner remains visible after the first consumer save fails and is subsequently drained. |
| 🟨 3️⃣ | [x] Unresolved admission refusal | `test_persistent_state_failure_refuses_drain` plus actual HTTP probes | Unknown owner or persistent save error returns an explicit unresolved admission response and leaves controls available. |
| 🟨 3️⃣ | [x] Native repetition limits | `test_interrupted_turn_repeats_with_retained_session_and_safe_effect`, `test_z_worker_loss_repeats_on_retained_compute` | A deliberately repeat-safe effect remains correct on retained compute/session files while the attempt counter exposes repetition. |
| 🟨 3️⃣ | [x] Process-tree stop | `test_duplicate_refusal_and_detached_child_shutdown` | Duplicate launch refuses, and stop includes a child outside the native CLI's original process group. |
| 🟨 3️⃣ | [x] Safe stack shutdown | Documented `stack.py down`, retained drain and exact container queries | Seventeen admissions settle before service teardown. Exact job/project resources are absent and prior unrelated running resources remain present. |
| 🟪 4️⃣ | [x] Observation before completion | Live browser DOM, `supervisor-read.json` and owner RUNNING observations | A useful final result is not the only evidence of streaming. Native text and tool activity are visible during execution. |
| 🟪 4️⃣ | [x] Browser result payloads | Expanded stock Logs `tool_end` entries | Actual helper stdout is rendered for both fixtures, beyond a completed-tool badge. |
| 🟪 4️⃣ | [x] Browser reconnect | Offline/reload in the same browser context | Owner, child, runs and positive attachment cursor remain associated; histories contain one native connect per tested child. |
| 🟪 4️⃣ | [x] CLI reconnect | Saved consumer state and increasing root offsets in the host and Compose probes | Consumer interruption does not allocate another job or restart the native launch. |
| 🟪 4️⃣ | [x] API restart continuity | Actual API stop/restart with a running job and the saved consumer | The same execution survives, the root cursor advances from 8 to 28 and the owner completes with validated artifacts and deletion. |
| 🟧 5️⃣ | [x] Endpoint/storage refusals | `tests/test_service_config.py` and Go provider admission tests | Host endpoint restrictions remain; invalid Compose endpoint, payload path, access, marker or support mount refuses. |
| 🟧 5️⃣ | [x] Unchanged shared/runtime dependencies | Source and lock comparison | SDK, shared support, fixed runtime and existing dependency pins remain unchanged by Compose implementation. |
| 🟧 5️⃣ | [x] Separate service deployment | Fresh Compose build/start, committed probe and effective inspection | Temporal, Go, Python, API/console and model run separately, with an optional client. Host diagnostics remain available. |
| 🟧 5️⃣ | [x] Documented run path | README commands and the fresh local deployment | Host prerequisites, a new output directory, build/start, diagnostics and safe shutdown are exercised in the qualified Linux environment. |
| 🟧 5️⃣ | [x] Type and conformance checks | Canonical Pyright, intended negative probes, Go/vet and shared support checks | Positive checks pass. Three native and five additional structural type errors are rejected for their intended reasons. |
| 🟧 5️⃣ | [x] Independent local qualification | Complete 28-test lead host run and three fresh independent reports | No tests skip in the completed host run. Source/image identities, browser journeys and failure paths have their own evidence. |

### Concrete browser and interruption observations

| Fixture or event | Observed identity/result |
| --- | --- |
| Independent browser orders | Job `908b2f0a-dcd0-4f71-9ba8-ba4ed5418323`; owner RUNNING before and after reconnect; root attachment offsets `0,12,28,29`; final owner COMPLETED |
| Independent browser lines | Job `407f34db-c9e2-408f-a93a-5ff2fc8a11e5`; same observations, one native connect and final owner COMPLETED |
| Expanded browser order stdout | Job `014ff197-8a62-4f71-834d-6c610a541474`; actual Bash output has `rows=3`, `total=14`, `books=3`, `tools=11` |
| Expanded browser line stdout | Job `cabf8913-d01f-44c6-9dea-d228e3199446`; actual Bash output has `nonempty_lines=3`, `last_line="third line"` |
| API interruption | Job `b433f592-64e5-498b-af6f-1fc4bb43fd41`; owner RUNNING before API loss and after restart; same consumer/root cursor `8 -> 28`; final owner COMPLETED |

Browser activity and final owner status are checked separately. Raw tool-output inspection is complementary lead evidence reviewed in a narrow amendment; it is not relabeled as another independent browser run.

### Failure and cleanup proof

The deletion fixture changes only its qualification Go Worker's Docker CLI path. It refuses `rm -f` for one exact admitted container with exit 73. All other Docker operations delegate to the real CLI. Native stop and a valid artifact precede the refusal. The actual Go owner fails with `compute deletion is unproved` and returns no successful report while the container still exists. Only then does the test remove that exact fixture resource. `fixture-containment.json` records separate containment, not successful owner cleanup.

The admission failure fixture starts a real owner, then makes initial consumer persistence fail. Recovery describes the deterministic owner and its actual run before recreating typed consumer state. Drain settles that owner and checks its container. Public HTTP probes separately show unknown-owner and persistent-save responses with status 503 and disabled admission. Those HTTP probes use synthetic Temporal responses; they do not substitute for the real allocated-owner journey.

The final stack teardown uses `stack.py down`, not bare Compose deletion. It disables admission, reconciles retained records, waits for owners and checks exact job-container absence before stopping supporting services. `drain.json` and `shutdown-outcome.json` retain failures as failures. No failed job is reclassified as successful because a fixture was eventually removed.

### Reproduce and inspect proof

Use the README to prepare and run the Compose stack. From this demo directory, the complete host qualifier is:

```bash
.venv/bin/python tests/qualify.py --output /tmp/agent-kit-synthetic-proof
```

Use a fresh output path each time. Its `tests.log` owns the executed/skipped count. Job directories retain `consumer.json`, `consumer.events.jsonl`, owner/agent histories, supervisor observations and declared outputs. Failure fixtures additionally retain refusal, repetition and containment records. Preparation records actual versions and image/package identities in `.build/runtime.json`.

The Compose probe is `docker compose --env-file <output>/compose.env -f compose.yaml run --rm client python tests/probe_compose.py`. It retains a fresh `probe-*` directory with results and owner/child histories. This API/CLI probe does not establish browser behavior. Repeat actual fixture creation in the stock browser, record native text and tools while the owner runs, reconnect the same execution and expand both fixtures' Bash results. Inspect owner outcomes and exact resource absence separately.

Retain the deployment's build logs, `deployment.json`, `build-identity.json`, probe outputs, browser captures, `drain.json` and `services.log`. Record commands, exits and source identities. Redact workload content before sharing evidence. Safe shutdown retains these outputs by default.

### Tested build identities

| Component | Recorded identity |
| --- | --- |
| Upstream Agent Kit source | `42b79415fe9823ec387ca013af94a9fa0517e37a`, clean source-built UI |
| Native package | `96c0cd4ce9d5b0437cfa8ef4e51db476d77362c98ed00999abee1d7c31266e7c` |
| Native image | `sha256:cc586a41c5f40ee11ef3ba51f52c39ebf28a112b8984ed79973c75783b11aa5f` |
| Service image | `sha256:60e9151430d4727da702fc90791cfda34decc701c031deabe90806800b441405` |
| Integration source | `5f920742c9f4055f965bee97b356ba08a0388c0f` |

Image and wheel hashes can differ between builds. The recorded values identify the executed build, not required universal output hashes. Runtime source hashes below bind the local record beyond the baseline commit.

### Runtime source hashes for the local run

Paths are relative to the repository root. These are the changed non-Markdown inputs in the retained source inventory. Unchanged application, SDK and support files resolve to the named baseline commit.

| Path | SHA256 |
| --- | --- |
| `.github/workflows/tests.yml` | `2f5a22d9bded5484efedff51c05d7aec550973cc2044fdfa64494eee6bae4463` |
| `examples/agent-runtime-integration/agent-kit-demo/app.py` | `401863d14801456fbe5784b2cc6fd916ef431cc14446cacc133d5727a33a5714` |
| `examples/agent-runtime-integration/agent-kit-demo/cmd/worker/main.go` | `5e53715ef72db5ea007addca36894798c20b21f9bd06431737fbefdd004862ab` |
| `examples/agent-runtime-integration/agent-kit-demo/compose.yaml` | `04e33488dc8fd4023262815a10eb5b08efd974ba782443e7284524f8a1881017` |
| `examples/agent-runtime-integration/agent-kit-demo/console.py` | `c05f3bb9c932c314f09e7755e0b17654784c247706549796c0982a22ad918704` |
| `examples/agent-runtime-integration/agent-kit-demo/prepare.py` | `7db5088b11f51ea3537f391fd8895e3b9577b1a2f9ee92618c14d6dee19edac8` |
| `examples/agent-runtime-integration/agent-kit-demo/pyrightconfig.json` | `8f1335e43dfc7eda7c2173fcaa24f3525e0ad1237728e3c0d4238ad1f07eb549` |
| `examples/agent-runtime-integration/agent-kit-demo/requirements-web.in` | `b70f2744aba35358c8c2338b5d4d7af268bf6d41827093ca06260520742609ed` |
| `examples/agent-runtime-integration/agent-kit-demo/requirements-web.txt` | `7310ec3b9f63e4e9e528c634ee0ba081413fde6f6f462c5b227495c82eb2b99d` |
| `examples/agent-runtime-integration/agent-kit-demo/runtime.py` | `ef0435310c61839948a69be659b7ba82bc9d395f3fcc85439c57b851bd3e8b63` |
| `examples/agent-runtime-integration/agent-kit-demo/services/Dockerfile` | `9012d81ad65d5fddade4715aa49fc14eef2a02c8ad0b674634688842ac9b5937` |
| `examples/agent-runtime-integration/agent-kit-demo/stack.py` | `6bf1e08afba1920e2559d920ab5ed5f78b2dafbdfc09ab1924f9740e4272108b` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/docker_delete_refusal.py` | `2a9c05ffb71a13fd0acf29d5c19dc4768670540e39737ed966ad5eade72e88e2` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/model.py` | `3e9a12adb28675b6186510209327ef0c22e7044fb9b1a56cba2f56355cf9875e` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/probe_compose.py` | `b62393c8d5b623b17880855eef9b37460089134b84a01a9060327b8452eb1186` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/qualify.py` | `e71410d46d49b1bc33a0e29ad2110e296aa36464666482e828735d4555e08a8c` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/test_console_admission.py` | `3e1c22bd8f172e856d723bf809470463a19b8077bc2affb3f570e82ee3b795eb` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/test_live.py` | `9c68303cab724c44e7970b1c7fad9ae24212b2ccb7fb310f50d9495e1b316633` |
| `examples/agent-runtime-integration/agent-kit-demo/tests/test_service_config.py` | `ab5860438df39fce43b72bfe76893cac08b1a5db50d3e19c6a00349df17b234a` |
