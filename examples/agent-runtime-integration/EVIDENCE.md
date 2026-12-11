# Master evidence checklist

This checklist defines the same capability checks for every demo. Each row has one stable ID and one claim. Each demo is assessed against every row. Open a demo's evidence record for its purpose, complete checklist, limits, tests and reproduction details.

- [Fixed native Skill demo](native-skill-demo/EVIDENCE.md)
- [Agent Kit demo](agent-kit-demo/EVIDENCE.md)

✅ means that demo has its own executed proof of the complete claim. ⬜ means the complete claim is not proven, including when the feature is absent. An unchecked box is not a failed test. No demo inherits another demo's proof. Tier colors and numbers identify capability groups, not cumulative readiness levels.

## 🟦 1️⃣ Compute ownership

| ID | Invariant check | Fixed native Skill | Agent Kit |
| --- | --- | --- | --- |
| T1-01 | The Go owner allocates the job through the harness, and the Connector attaches to that admitted resource. | ✅ | ✅ |
| T1-02 | Identity checks reject incompatible package, resource or input bindings. | ✅ | ✅ |
| T1-03 | The native CLI, Skill and helper execute inside the job; Temporal Workers and orchestration execute outside it. | ✅ | ✅ |
| T1-04 | The native job receives no Temporal Worker or Namespace credential. | ✅ | ✅ |

## 🟩 2️⃣ Skills and results

| ID | Invariant check | Fixed native Skill | Agent Kit |
| --- | --- | --- | --- |
| T2-01 | The native CLI invokes a packaged Skill and its real helper. | ✅ | ✅ |
| T2-02 | Two fixture inputs produce different expected results and distinct job identities. | ✅ | ✅ |
| T2-03 | The owner validates the actual result file before reporting success; a text reply alone is insufficient. | ✅ | ✅ |
| T2-04 | A later connection reuses the admitted native execution and retained session files. | ✅ | ✅ |
| T2-05 | Caller configuration selects two different Skills and result schemas without production code changes. | ⬜ | ✅ |
| T2-06 | A real large payload is stored and decoded through the configured payload converter. | ⬜ | ✅ |

## 🟨 3️⃣ Failure and recovery

| ID | Invariant check | Fixed native Skill | Agent Kit |
| --- | --- | --- | --- |
| T3-01 | Cancellation of active work requires native process stop and checked removal of the exact owned job container. | ✅ | ✅ |
| T3-02 | A missing, stale or invalid required artifact prevents owner success. | ✅ | ✅ |
| T3-03 | Failed native-stop acknowledgement prevents owner success even when container deletion succeeds. | ✅ | ✅ |
| T3-04 | An injected refusal to delete the exact owned container prevents owner success after valid native execution. | ⬜ | ✅ |
| T3-05 | A duplicate native launch is refused. | ✅ | ✅ |
| T3-06 | Native stop includes an owned child outside the CLI's original process group. | ✅ | ✅ |
| T3-07 | An outside Python Worker loss is exercised, and the owner settles with checked cleanup. | ✅ | ✅ |
| T3-08 | Interrupted execution repeats on retained session files, and a repeat-safe fixture effect remains correct. | ⬜ | ✅ |
| T3-09 | Live consumer failure or no progress leaves the running job distinct from successful or cancelled work. | ⬜ | ✅ |
| T3-10 | An allocated owner is recovered after initial consumer persistence fails; unresolved ownership prevents teardown. | ⬜ | ✅ |
| T3-11 | Stack shutdown settles admitted owners and checks exact job-container absence before service teardown. | ⬜ | ✅ |

## 🟪 4️⃣ Live visibility

| ID | Invariant check | Fixed native Skill | Agent Kit |
| --- | --- | --- | --- |
| T4-01 | Retained logs expose actual native Skill/tool requests and helper output. | ✅ | ✅ |
| T4-02 | The caller receives the validated final result. | ✅ | ✅ |
| T4-03 | An outside live consumer observes native text and tool activity before the owner completes. | ⬜ | ✅ |
| T4-04 | The pinned upstream browser console creates both fixtures through the Go owner and displays live Skill/tool activity. | ⬜ | ✅ |
| T4-05 | The browser displays actual helper result payloads for both fixtures. | ⬜ | ✅ |
| T4-06 | Browser reconnect during execution retains the admitted job and cursor without another native launch. | ⬜ | ✅ |
| T4-07 | CLI consumer reconnect retains the admitted job and saved cursor without another native launch. | ⬜ | ✅ |
| T4-08 | An API stop/restart preserves the running execution and saved consumer, and its cursor then advances. | ⬜ | ✅ |
| T4-09 | One browser chat window continuously retains the complete conversation transcript through completion. | ⬜ | ⬜ |
| T4-10 | A cold browser context reconstructs the complete completed conversation and nested tool activity. | ⬜ | ⬜ |

## 🟧 5️⃣ Deployment and repeatability

| ID | Invariant check | Fixed native Skill | Agent Kit |
| --- | --- | --- | --- |
| T5-01 | The README documents prerequisites, required local files, start, run, checks and safe cleanup commands. | ✅ | ✅ |
| T5-02 | The recorded runtime qualification suite completes with zero skipped tests. | ✅ | ✅ |
| T5-03 | Positive type checks pass, and negative type probes reject the intended errors. | ✅ | ✅ |
| T5-04 | The tested package, image and source identities are recorded with pinned runtime dependencies. | ✅ | ✅ |
| T5-05 | Docker Compose runs separate supporting services and preserves the host command path. | ⬜ | ✅ |
| T5-06 | Hosted CI verifies the current documented runtime source. | ✅ | ⬜ |

## Evidence basis

The fixed demo's checked items use the hosted baseline at `9e344c3f92a84b0824f2c25c60cfe0f9eef4686a`, including nine live tests with zero skips. The Agent Kit checked items use the source-identified local Compose/browser verification, including 28 host tests with zero skips and actual browser journeys. Hosted baseline results do not qualify the later uncommitted Agent Kit runtime. Each demo's evidence record identifies its source, tests and limitations separately.

The comparison does not assert host confidentiality, hostile-code confinement, paid inference, general replacement-host recovery, exactly-once tool effects, qualification on all platforms or production readiness. Read each demo's own limits before use.

## Checklist maintenance

Keep each ID and claim identical in the master and every demo record. Do not change wording to fit a demo. Record a limitation in that demo's evidence and leave the check unchecked when the full claim is not proven. Changes to evidence or implementation can change a demo's status, but cannot silently change the criterion.

Add a new capability as a new ID and assess it for every demo. Preserve existing IDs. If a criterion must change, explicitly retire it and add a new ID so historical results retain their meaning. A new demo must include every active check, including unchecked items.

Use each demo's README to run it and its evidence record to reproduce checks. Retain commands, exits, executed/skipped counts, source/image identities and actual reports or histories. A skipped runtime test provides no runtime proof. Changed source requires the affected checks again. Preserve earlier failures, interrupted runs and historical results.
