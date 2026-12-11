# Native Skill demo in owned local compute

Supply a synthetic order file and receive its JSON summary. The Go Workflow owns one local Docker container through `NewSandbox`. A Python child uses the existing `Connector` interface to run the native CLI in that container. The native `order-demo:order-summary` skill loads its instructions and runs its packaged Python helper. The owner checks the actual native result against the result file and an independent calculation before it stops the process and deletes the container.

The local scripted model selects real Skill and Bash calls. It returns the helper's observed output. It does not calculate the summary. The second native connection resumes the same session and reads the existing report in the same container.

The [experiment report](EXPERIMENT.md) explains the execution boundary, local skill loading, message path, synthetic CI evidence and limits.

The [evidence checklist](EVIDENCE.md) identifies the tested claims, exact hosted revision, observations and limits. The [master checklist](../EVIDENCE.md) compares proof across both demos.

Both demos consume the [shared support package](../support/README.md). Keep the parent directory when you use this example. `prepare.py` installs that local Python package and passes its source to Docker BuildKit as a named context. Go resolves the shared module through the local module replacement. Each example retains its existing dependency pins and native SDK interface.

## Prerequisites

Use Linux x86_64, Docker with its local socket at `/var/run/docker.sock`, Git, Go 1.26.2 or later, Python 3.12, `uv`, and Temporal CLI 1.9.1. Docker must use Linux containers. Dependency setup needs access to public source and package registries. Runtime execution uses an internal Docker network and a local Temporal server. It uses no paid inference or cloud resource.

Run the following commands from this directory. Keep `GOWORK=off` to use this example's Go module and the checked-out SDK at `../../../sdk`.

```sh
export GOWORK=off
python3 prepare.py
export IMAGE=$(python3 -c 'import json; print(json.load(open(".build/runtime.json"))["image"])')
export PACKAGE=$(python3 -c 'import json; print(json.load(open(".build/runtime.json"))["package"])')
export TEMPORAL_ADDRESS=${TEMPORAL_ADDRESS:-127.0.0.1:17295}
```

`prepare.py` checks out integration commit `7607956c80b945891e3aa96eff9fde3dcdb9f326`, builds a noneditable wheel and records its SHA256. It installs the locked host dependencies and builds the native image. `.build/runtime.json` records the exact image ID and package manifest hash. The guest contains native SDK `0.2.168` and bundled CLI `2.1.301`. Its package is read only, and each job has a fresh writable home and workspace.

## Run

Start the local server in one terminal:

```sh
temporal server start-dev --ip 127.0.0.1 --port "${TEMPORAL_ADDRESS##*:}" --headless
```

Create a private fixture network and start the local model in another terminal:

```sh
docker --host unix:///var/run/docker.sock network create --internal native-skill-local
export MODEL=$(docker --host unix:///var/run/docker.sock run -d \
  --network native-skill-local --network-alias model --read-only \
  --memory 128m --cpus 1 --pids-limit 32 \
  --entrypoint /opt/native-demo/venv/bin/python "$IMAGE" /opt/native-demo/model.py)
```

Start each Worker in its own terminal. Set `GOWORK`, `TEMPORAL_ADDRESS`, `IMAGE` and `PACKAGE` as above in terminals that need them.

```sh
go run ./cmd/worker
```

```sh
.venv/bin/python run_worker.py
```

Run the ordinary starter twice:

```sh
go run ./cmd/starter --input orders-a.json --image "$IMAGE" --package "$PACKAGE"
go run ./cmd/starter --input orders-b.json --image "$IMAGE" --package "$PACKAGE"
```

The first report has `rows=3`, `total=14`, and category totals `books=3`, `tools=11`. The second has `rows=2`, `total=18`, and category totals `books=-2`, `tools=20`. Each report also contains its unique job ID and the SHA256 of its exact input file. The starter prints its Workflow ID and Run ID to stderr. A successful exit requires a matching native report, an independent file read, a process-stop acknowledgement and owner deletion.

Inspect the actual tool calls and returned helper output in the local model log:

```sh
docker --host unix:///var/run/docker.sock logs "$MODEL"
```

Check the native skill replacement boundary at `plugin/skills/order-summary/SKILL.md` and its `scripts/summarize.py`. The helper accepts at most 100 orders in a 16 KiB JSON file. Each order has a category of 1 to 32 characters and a signed 32 bit integer amount. Rebuild the image and record its new identity after changing the plugin or helper. Update the fixed scripted tool selection if the skill's contract changes.

## Cancellation and cleanup

Cancel the printed parent Workflow ID through the local server:

```sh
temporal --address "$TEMPORAL_ADDRESS" workflow cancel --workflow-id PARENT_WORKFLOW_ID
```

The parent requests child cancellation, waits for bounded settlement, then separately stops native processes and deletes its owned container. A failed process-stop acknowledgement prevents success even when deletion succeeds. The CLI guard remains alive after native process stop until owner deletion. Stopping the outside Docker client alone does not prove remote process exit.

Stop both Workers and the local server with Ctrl-C after all jobs finish. Remove only the model container and fixture network created above:

```sh
docker --host unix:///var/run/docker.sock rm -f "$MODEL"
docker --host unix:///var/run/docker.sock network rm native-skill-local
```

If the Go Worker, server or Docker fails, cleanup can remain pending. Restart the local services to let the Workflow proceed. Forceful Workflow termination has no cleanup guarantee. For emergency inspection, use the exact printed job ID to find its resource, then inspect the full container ID and ownership labels before removal:

```sh
docker --host unix:///var/run/docker.sock container ls -a --no-trunc \
  --filter label=native-demo.job=JOB_ID
docker --host unix:///var/run/docker.sock inspect EXACT_CONTAINER_ID
docker --host unix:///var/run/docker.sock rm -f EXACT_CONTAINER_ID
```

Emergency removal contains the workload. It does not prove the failed Workflow's process-stop acknowledgement.

## Checks and limits

```sh
NATIVE_DEMO_IMAGE="$IMAGE" NATIVE_DEMO_PACKAGE="$PACKAGE" go test -count=1 ./...
go vet ./...
NATIVE_DEMO_IMAGE="$IMAGE" .venv/bin/python -m unittest discover -s tests -v
.venv/bin/pyright --pythonpath .venv/bin/python
.venv/bin/pyright --pythonpath .venv/bin/python tests/types/invalid.py
```

The last command must report exactly three type errors: an invalid Connector result, an invalid process and an invalid plugin injection. The other commands must succeed. Docker tests skip when their image/package environment is absent; skipped tests do not qualify the runtime.

For the complete local failure suite, keep the local server and Go Worker running. Stop the ordinary Python Worker first so the tests have exclusive use of its queue. The tests start their own Python Workers, model fixtures and isolated package variants. Both Worker-loss cases use the actual owner timer, so allow about 20 minutes for the suite:

```sh
NATIVE_DEMO_LIVE=1 NATIVE_DEMO_IMAGE="$IMAGE" NATIVE_DEMO_PACKAGE="$PACKAGE" \
  .venv/bin/python -m unittest discover -s tests -p test_live.py -v
```

These checks distinguish active helper cancellation, rejected attachment cleanup, helper failure, stale output, failed stop acknowledgement and graceful or abrupt Python Worker loss. Test fallback removal only contains failed fixtures; the assertions require owner cleanup before that fallback.

Native readiness includes control initialization and an `ADMISSION_PROBE` turn that exposes the expected skill and plugin. Admission has a 90 second application limit. Each useful turn has a 120 second limit and eight native turns at most. The child has a 420 second application limit. The Go parent waits up to 450 seconds, then allows 30 seconds for cancellation settlement. It observes each harness command or owner stop for at most 90 seconds. These timers require healthy Workers and a healthy server. They do not replace the harness's internal Activity timeouts or prove a timed-out operation's result.

This trusted local example uses synthetic public input and a fixed fake key. Complete messages, history, errors and model logs can contain that input. The Python SDK client, Temporal transport and integration Activities run outside the container; the native CLI, skill and helper run inside it. There is no guest Worker or Namespace credential. Confidential deployment, uncertain tool replay, Worker replacement recovery and hostile host isolation are outside this example.
