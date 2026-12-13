# Runtime Architecture State

This optional page shows current observed runtime state beside the stock Agent Kit console. Component roles are the main labels; implementations are subtitles. For example, Agent Kit Application uses Python Worker as its subtitle. The Temporal node uses Temporal Server as its title and Durable Execution as its subtitle. Job Sandbox contains the observed Native Connection and Claude Code process. The layout runs left to right in stable slots. Thin UV borders identify Temporal service containers; lighter UV borders identify Temporal SDK worker containers. Other resources keep neutral borders, and green marks observed activity. The role colors use the official Temporal UV and Off White palette; this worker/service key is specific to this view. It uses SvelteFlow 1.6.0 and Svelte 5.57.2, the versions in the prepared Agent Kit lockfile. Node.js 22 and npm are required to build the page. Python 3.10 or later runs the observer without extra packages.

## Full three-view demo

After you prepare the deployment and install the optional terminal environment from the parent README, build this directory with `npm ci` and `npm run build`. From the parent demo directory, run this command in an interactive Linux terminal with a configured graphical `BROWSER`:

```bash
python3 architecture/demo.py --output /absolute/prepared/output
```

This command defaults to the four-minute synthetic `showcase` fixture. It checks the existing terminal and browser prerequisites and the compiled architecture assets. It starts or reuses the matching architecture collector before Compose startup, waits for its Docker snapshots and event subscription, and opens the architecture browser page. Before it delegates, it requires that fresh page's actual EventSource response. It then calls the existing `stack.demo` launcher, which starts Compose, admits one job, opens the stock Agent Kit page and attaches the native terminal to the same admitted child. It does not start a second Claude CLI, Go owner or job.

Use `--fixture orders` for the short smoke journey. Use `--session agent-kit-UUID-native` to reconnect through the existing launcher without another admission. `--architecture-port` selects a distinct loopback port and defaults to 18032. The output directory must be the same prepared directory used by `stack.py`. The architecture page has a fresh launch UUID in its URL. The read-only server correlates the existing EventSource request's same-origin Referer with that UUID only after it flushes the first response. The entry checks the project, console and observer instance identity through `GET /api/browser-ready`; an opener exit code alone cannot pass. This proves the page script opened its source, not that the page remains continuously visible. The existing launcher keeps its own stock-page/native-readiness checks.

The collector stays alive when you press Q or close the native terminal. Its log, JSONL and identity receipt stay under the prepared output's `observers/` directory. A foreign, unreadable or old collector without page-observation capability is refused. An existing compatible collector must match the exact project and console URL. A reused manually started collector stays unowned and its shutdown is refused; stop it through its original owner. The entry does not upgrade or adopt another running process.

To stop only the observer started by this entry, run:

```bash
python3 architecture/demo.py --output /absolute/prepared/output --stop-observer
```

Supply the same `--architecture-port` if you selected a different port. Shutdown checks the retained PID, Linux process start ticks, user and exact command, then signals a Linux pidfd. A stale identity is refused. It does not kill a process guessed from a port or stop owner jobs and Compose services. Use the parent `stack.py down` command separately for checked owner cleanup and stack shutdown. Safe observer shutdown requires Linux pidfd support.

## Separate observer

From this directory, run `npm ci` and `npm run build`. Before you start the demo stack, run:

```bash
python3 observer.py --project YOUR_COMPOSE_PROJECT --console-url http://127.0.0.1:18031 --port 18032 --record /path/to/evidence/architecture.jsonl
```

Open `http://127.0.0.1:18032`. Use the same project identity and Docker socket as the demo stack. Use `--socket` to select a Unix socket other than `/var/run/docker.sock`. The observer reads Docker GET endpoints for snapshots, events and process lists. It has no execution, admission or cleanup endpoints. Docker socket access itself still grants host privileges; the route allowlist restricts this program, not the socket permissions.

The observer joins Compose containers with admitted job UUIDs and native network membership. Docker snapshots reconcile every two seconds. Docker events preserve short lifecycle transitions. The full entry opens the graph before Compose startup, so a fresh deployment starts with an empty graph. Existing resources appear as snapshots; their previous creation is not replayed as a new event. Absent or destroyed resources and their incident connectors disappear from the live graph. History retains `absent at reconciliation` separately from a captured `destroy observed` event and its `destroy_observation`. An absence after an observation gap does not claim a captured destroy.

Curved connectors and named ports show observed information direction. Configured potential routes are not drawn as connections. Container, Workflow, transport and process cards have distinct kinds. A Native Connection appears only when Docker exec inspection reports Running and validates the exact native control command and admitted job/container binding. Process cards come from Docker top snapshots and can miss short processes. The main path selects one observed Claude process; other process observations remain in resource history. A model service card does not receive a connection merely because its URL is configured.

Green movement marks source data just received. A thin idle connection remains only while the exact SDK exec is inspected running or the native observation response remains open. Short operations appear only with a fresh matching observation. When neither receiving nor sustained-channel evidence exists, the connector disappears. There is no ended-connector state on the live canvas. Source references remain in the evidence drawer. These are received application observations, not packet measurements or a claim that the guest guard is continuously attached. Unexpected native EOF or HTTP read failure closes the observation channel and records a disconnected state. An incomplete observed stream retries from its retained offset even when its owner is closed. A matching `source-ended` boundary ends following. Reconnect does not create or cancel a job.

The page selects the active or most recent observed job by default, using owner admission time when known and Docker creation time for Docker-only jobs. Old recordings without a Docker creation time prioritize present resource facts without claiming their age. If owner discovery is unavailable or has not returned a Docker-observed job, its observed sandbox, processes and verified SDK transport remain visible with an explicit owner-unavailable label. Docker observations do not construct a Workflow or native stream. Use the job selector for an earlier admission; its absent resources remain history rather than live cards. The page frames fixed layout bounds on initial load or job selection, so new resources do not move their neighbors. It does not refit on every event. Container IDs appear in the evidence drawer, not as primary labels. Select a card to open that drawer. All resources and retained history includes mounts, networks, other processes and previous service instances. Source availability stays visible below the path. If the browser loses its collector source, the live canvas clears while the last observations remain in history.

The JSONL recording retains each observation with its source snapshot and original source event. Snapshots contain event summaries; the row's `event.detail` retains the original payload once. It can contain local paths and native content; keep it with local run evidence. Open the file in the page to replay the same architecture projection over retained snapshots. Replay uses each selected row’s retained observation time, so transient paths reflect that recorded state rather than the current wall clock. Playback advances one observation every half second and suppresses movement. It does not reproduce the original intervals between observations. Return to live resumes the event view.

Stop the observer with Ctrl-C after the demo owner completes cleanup. The observer does not stop containers. Docker event history is bounded by the daemon; a snapshot after a gap proves absence but does not prove that a destroy event was captured.

Run `python3 -B -m unittest discover -s tests`, `npm test` and `npm run build` to check source truth, relationship projection and the compiled page.
