# Local skill execution experiment

This report describes the synthetic Docker experiment in this directory. It tests whether the harness can own compute while the Claude Agent SDK drives a native skill inside that compute. It uses public order fixtures and a local scripted model. It does not use a hosted compute provider or paid inference.

## Verified source and evidence

The runtime source reviewed here is commit [`bdf82ee844c6e6d9f8a772a7cd69c7e77d833ff0`](https://github.com/temporal-community/sandbox-orchestration-harness/commit/bdf82ee844c6e6d9f8a772a7cd69c7e77d833ff0). Both hosted workflow runs finish successfully on that exact revision:

- [Pull request checks](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48137801182): SDK tests and native skill checks pass.
- [Push checks](https://github.com/temporal-community/sandbox-orchestration-harness/actions/runs/48137780474): SDK tests and native skill checks pass.

These links qualify the named runtime revision. They do not qualify future code changes. The commands and assertions are in the [workflow definition](../../../.github/workflows/tests.yml); the [README](README.md) supplies ordinary execution instructions.

## Execution boundary

The Go Workflow owns one Docker container through the harness SDK. The Python child Workflow uses `ClaudeSDKClient` with `TemporalTransport`. A custom Connector delegates communication through the public subprocess implementation and attaches to that existing container. It does not allocate another sandbox.

```text
Caller / starter
  -> Temporal Go Workflow
       -> harness SDK -> local Docker provider -> owned container
       -> Temporal Python child Workflow
            -> ClaudeSDKClient + TemporalTransport
                 -> integration Activities on the outside Worker
                      -> Connector + docker exec
                           -> native Claude CLI inside the container
                                -> local Skill and Python helper
```

Both Temporal Workers run outside the container. The container has the native CLI, skill package and job workspace, with no Temporal Worker or Namespace credential. Docker supplies compute; the harness still supplies lifecycle orchestration, provider admission and owned deletion. The provider uses the existing registration and lifecycle interfaces rather than a separate compute controller.

## Local SKILL.md loading

The example packages a real local plugin containing [`SKILL.md`](plugin/skills/order-summary/SKILL.md) and its [helper](plugin/skills/order-summary/scripts/summarize.py). The image places them under `/opt/native-demo/plugin`. The Python Workflow configures that local plugin path in `ClaudeAgentOptions`.

Admission checks the package and native initialization before the user turn. The native Skill reads its packaged instructions and invokes the Python helper inside the container. The helper reads the staged input and writes the result file. The local model selects actual Skill and Bash tool calls and returns observed helper output; it does not calculate a substitute result.

This proves the packaged local skill path for this example. It does not prove that an arbitrary host SKILL.md can be substituted without code changes. The skill name, prompts, scripted tool sequence and Go result schema are fixed. Changing the plugin alone is insufficient to run an unrelated skill.

## Message and result path

`TemporalTransport` is the SDK transport for communication with Claude Code. It uses Temporal Activities for process communication. The Connector reaches the CLI's input/output through Docker. The outside Python Workflow consumes SDK messages through `client.receive_response()` and checks native initialization and the final result.

The native result returns through the Python child to the Go owner. The owner also reads the result file independently and compares both results with a calculation from the supplied synthetic input. Job and input identities must match before success.

This example has no live chat or UI subscriber. SDK messages reach the Workflow; they are not automatically forwarded to an external operator conversation. The starter prints the final report, and the README explains how to inspect the local model's tool log. A live application would need a configured event publisher and an explicit outside consumer. Successful final delivery alone does not establish a live message feed.

## Synthetic outcomes and failure checks

Hosted CI runs the ordinary starter for both public inputs. `orders-a.json` returns three rows and total 14; `orders-b.json` returns two rows and total 18. The assertions also check category totals and distinct job identities. These are the example's synthetic expected values.

CI builds the pinned package, checks Go provider behavior, runs Go vet and Python checks, verifies positive types, and requires the three intended negative type errors. It then runs the ordinary two-input journey and the opt-in local lifecycle/failure suite. That suite covers cancellation, package or binding refusal, duplicate launch, helper failure, stale output, failed process-stop acknowledgement and graceful or abrupt Python Worker loss.

The SDK job separately requires fresh execution, initialization ownership, attachment cleanup and retained replay cases. Live SmolCloud allocation is disabled in that job. SmolCloud replay fixtures or fake endpoint checks are not live hosted-provider execution.

## Shutdown ownership

The owner first requests native process stop and checks the matching acknowledgement. It then calls the harness owner Stop to delete its exact container. Connection close, native process stop and compute deletion have different contracts. Resource absence alone does not prove a valid process-stop acknowledgement.

Missing acknowledgement prevents success even if deletion succeeds. Tests require owner cleanup before fallback fixture removal. Unavailable Workers, Docker or Temporal can leave cleanup pending; emergency removal contains the workload but does not convert an unproved shutdown into success.

## Limits

The integration is pinned to `7607956c80b945891e3aa96eff9fde3dcdb9f326`, with Claude Agent SDK 0.2.168 and bundled CLI 2.1.301. Preparation records the wheel, image and package identities. This report does not claim newer integration APIs or Agent Kit are exercised.

The reconnect case reuses the same container and session files after the previous native process stops. It is not replacement-host recovery or permission to repeat uncertain tool effects. The SDK client and content processing remain outside the container. Ordinary Docker execution does not establish confidentiality from the host operator.

The demonstrated result is a synthetic local integration and lifecycle experiment. Hosted provider delivery, a configurable skill runner, live application streaming, replacement recovery and confidential deployment require their own implementation and evidence.
