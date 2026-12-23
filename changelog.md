# Changelog

## 0.1.1.29 (2026-12-23)

- Bumped the release version to `0.1.1.29`.
- Added a hardware-backed performance qualification programme: the
  benchmark CLI `-qualify` flag samples hardware during a run and writes
  the five qualification artifacts next to `-output`; `-baseline` requires
  `-qualify` and fails the run on any violating regression threshold. See
  [docs/hardware-qualification-programme.md](./docs/hardware-qualification-programme.md).
- Audited every ignored error in production code: recoverable errors are
  now propagated (unparseable DeepSeek tool arguments, malformed task
  graphs, task-graph re-encode failures) and best-effort ignores carry an
  explicit rationale. The audit is closed in the
  [technical debt register](./docs/technical-debt-register.md#td-9--ignored-error-sweep-closed-p28).
- Fixed the dispatch benchmark fixture so the simulated node advertises a
  local-only model, removing a deterministic benchmark failure.
- Stop reporting shared host RAM as free GPU memory. A Vulkan integrated GPU
  (`unified_memory`) reported 77,452 MiB free while the host had about
  18,240 MiB available. Its free memory is now capped at the host memory
  currently available, or zero when that is unknown. The cap requires
  `vulkaninfo`; on Linux, install `vulkan-tools`.
  [Shard placement](./docs/shard-planner.md) no longer plans layers into
  memory the host does not have. Older nodes still report the uncapped value.
- Refresh free memory for each NVIDIA GPU from `nvidia-smi` every telemetry
  probe; previously only the startup reading was kept. Readings are cleared
  when the probe fails, and llama.cpp runtime readings still take precedence.
- Report the vendor of Windows NPUs whose device name omits it, using the PCI
  vendor ID. Which devices count as NPUs is unchanged.
- Shard-group creation now skips nodes whose engines another group holds and
  plans on the remaining nodes. It returns 409 only when a pinned node or the
  requested head is held, or when the model fits only with held engines.
  See [troubleshooting](./docs/sharding-troubleshooting.md#creation-is-refused).
- Library callers that plan explicit vLLM tensor parallelism across nodes
  now honor the minimum link speed. The managed group API does not use this
  mode.
- Prefer a fitting local head and use comparable link speeds, model history
  and control-call latency before node ID for [automatic placement](./docs/shard-planner.md#placement-order).
  Skip draining nodes and compare already-installed idle GGUF workers before
  installing more. NPU layer sharding requires validation on the matching engine.
- Keep healthy, verified groups loaded when reapplying identical saved pins.
  Publish recovered readiness with reserved capacity only after saving it.
  Reject recognized llama.cpp RPC handshake failures during startup even
  if local HTTP health succeeds.
- Added a [paired hardware runner](./scripts/measure-managed-shards.ps1) and
  [Phase 5 results](./docs/performance-evaluation.md#managed-single-node-versus-two-machines).
  Adding an RTX 2070 Max-Q worker to a Radeon 890M host reduced useful
  throughput from 26.42 to 9.30 tokens/s for a locally fitting 3B model.
- Ignore stale capacity probe replies and recheck queued inference targets
  before execution. Removed or unhealthy nodes cannot be readmitted by an
  older capacity probe. Placement shares one bounded execution-history read
  per plan and skips redundant registry copies. [Local routing results](./docs/performance-evaluation.md#phase-4-routing-and-scheduling)
  and [policy comparisons](./docs/scheduler-evaluation.md#phase-4-policy-comparison)
  distinguish scheduling from inference speed. Scoring defaults are unchanged.
- Publish memory-merge watermarks only after every merged record is stored.
  Before, a failed bbolt merge could leave a watermark above records it had
  not stored, and peers then skipped those records. Reopening a store
  reserves the sequences of unpublished records instead of publishing them.
  Legacy imports and merged dialogue revisions now follow the same rule,
  including when a retry finds only duplicates. No storage migration.
- Speed up memory and task-history sync without changing pages, wire bytes
  or storage formats. In the [local benchmark](./docs/performance-evaluation.md#phase-3-memory-and-task-history-sync-2026-12-20),
  a 100K-record memory merge fell from 5.53 s to 1.86 s with 75% lower peak
  and 28% lower retained heap. Both stores now publish only the derived
  routing scores instead of duplicating every performance aggregate.
  A 100K-task pull over loopback TLS fell from 3.90 s to 3.05 s with the
  same four pages. In two-sample runs, importing 100K tasks into an empty
  bbolt store took 270 s before and 7 s after; a 1M-record memory merge
  took 457 s and 37 s. Memory merges commit about 2 MiB per transaction;
  synced tasks are saved up to 256 per transaction.
- Resolve a worker's first dialogue model without holding the dialogue lock
  during engine discovery. A concurrent create keeps the dialogue it published.
- Consolidate pipeline and shard capacity checks, sync responses, peer address
  validation and backend session handling. Two-node reservations now allocate
  eight times instead of eleven in the [local benchmark](./docs/performance-evaluation.md#phase-2-reservation-and-sync-comparison).
  No new wire fields, settings or storage migration.
- Invalidate pending coordinator work on observed leadership loss, reject stale
  discovery, registration and worker responses, and recheck shard recovery
  and update rollout authority. LAN partitions can still elect independent
  winners. See the [failure-mode matrix](./docs/distributed-guarantees.md#failure-mode-test-matrix).
- Coalesce matching workflow attempts on the same worker while retained.
  Ambiguous inference failures, including first-byte timeouts and 5xx replies,
  no longer trigger automatic replay. Clients must use the documented POST
  method for `/execute` and `/models/pull`; no new headers are required.
  [Execution and recovery limits](./docs/dispatcher-retries.md) apply across
  older workers, restart and cache eviction.
- Protect completed and unresolved task attempts during replica reconciliation.
  Acknowledge only the sent task snapshot and prevent out-of-order cache
  updates from regressing persisted memory watermarks. No storage migration.
- Routing and task placement skip copying GPU, NPU and system histories into
  scheduling snapshots. The node APIs and dashboard keep the full histories.
  With 32 nodes reporting full histories, [candidate selection](./docs/performance-evaluation.md#scheduler-node-view-without-telemetry-history-2026-12-19)
  allocated 38% fewer bytes when load updates invalidated the registry cache
  between decisions, and 72% fewer with a warm cache.

## 0.1.1.28 (2026-12-19)

- Bumped the release version to `0.1.1.28`.
- Fixed paged task history occasionally appearing empty during a task update.
- Task lists now return smaller pages instead of HTTP 413 when multiple
  tasks together exceed the configured response limit but fit separately.
- The Tasks panel shows newly arrived tasks without losing loaded history
  or rolling results back when an older page arrives.
- Failed task-history requests now show a retry action instead of an empty
  history. Retrying a failed page keeps existing results and the cursor.
- The Memory tab ignores late results from earlier refreshes. If a section
  fails, you can retry it without losing results from the other sections.
- Memory and task-history pulls now stop when a peer repeats or regresses a
  page cursor or changes the snapshot boundary during a transfer.
- Task-history pushes now sort records once per transfer instead of once per
  page. The [page-splitting benchmarks](./docs/performance-evaluation.md#task-history-push-page-splitting-2026-12-18)
  measure splitting and encoding, not network latency.
- Raised the required Go toolchain to 1.27.5 for standard-library advisories
  GO-2026-7037, GO-2026-7038, GO-2026-7049, GO-2026-7051, and GO-2026-7052.
- Fixed Claude Code, Codex CLI, Gemini CLI, and OpenCode runs intermittently
  reporting "external process failed" under load after the process had
  succeeded, when stdin was closed on exit before the input writer finished.
- Fixed false process-tree termination errors on macOS when cancelled agent
  runs or stopped agent services left only processes that were already exiting
  or awaiting reaping.
- Updated macOS first-launch instructions for the current Gatekeeper approval
  flow.
- Windows and Linux releases now compress the archives, not the executables.
  UPX hid the Go platform information needed to generate and verify updates.
  Remove `MAISTR0_REQUIRE_UPX=1` from custom build jobs.
- Added the systemd user unit to rapid-iteration Linux archives and the
  README, license, changelog and security policy to macOS CLI archives.
- Raised the per-package timeout for short and shuffled tests in CI and
  `build/ci-local.*` from 120 to 300 seconds for slower Windows runners.
  Full qualification still uses 180 seconds.
- Memory-sync pagination now sorts a snapshot once when splitting it into
  pages and skips already-sent records before sorting. Splitting a 100K-record
  snapshot takes about half the time and a quarter of the allocated bytes;
  payloads, cursors, watermarks, and page limits are unchanged. See
  [docs/performance-evaluation.md](docs/performance-evaluation.md#memory-sync-hot-path-round-two-2026-12-18).

## 0.1.1.27 (2026-12-07)

- Bumped the release version to `0.1.1.27`.
- Restrict task planning, subtask execution and retries, and final synthesis to
  local/private model endpoints. Public or unclassified endpoints remain
  available to non-task APIs but are not selected by task workflows;
  downloaded models served locally remain eligible.
- Node inventory now reports additive `local_only` metadata; older nodes are
  excluded from task model selection until upgraded. Local endpoints can
  still proxy requests to paid services, so this is not an egress firewall.

## 0.1.1.26 (2026-12-07)

- Bumped the release version to `0.1.1.26`.
- Simplified same-subnet node-PIN invitations: with strict verification off,
  operators can invite and locally accept without entering fingerprints.
  Strict, off-subnet, and legacy invitations still require verification.

## 0.1.1.25 (2026-12-07)

- Bumped the release version to `0.1.1.25`.
- Allow a same-subnet node to pair with the one-use PIN without entering the
  orchestrator's SHA-256 fingerprint when strict verification is disabled.
  The node now sends an explicitly supplied PIN instead of discarding it.

## 0.1.1.24 (2026-12-07)

- Bumped the release version to `0.1.1.24`.
- Added a node-issued one-use PIN above the certificate fingerprint on the
  node's local Setup page. It persists in the native credential store across
  restarts and rotates on invitation use or after 30 minutes. Discovered-node
  invitations can use it while retaining local fingerprint confirmation and
  the legacy invitation flow. The node join form no longer opens automatically,
  leaving the Setup page visible; it can still be opened from Pairing access.

## 0.1.1.23 (2026-12-07)

- Bumped the release version to `0.1.1.23`.
- Moved the orchestrator's one-use pairing PIN section below the certificate
  fingerprint in Setup. Local-only PIN disclosure is unchanged.

## 0.1.1.22 (2026-12-07)

- Bumped the release version to `0.1.1.22`.
- Persist ejected node IDs, require a fresh pairing PIN to readmit them, and
  propagate the blocklist to paired nodes for best-effort failover. The block
  is ID-based and can be stale during partitions or mixed-version operation.

## 0.1.1.21 (2026-12-07)

- Bumped the release version to `0.1.1.21`.
- Added a built-in external-harness catalog for Claude Code, Codex, OpenCode,
  Gemini CLI, OpenHands, and Hermes. The dashboard now reports discovery,
  availability, execution boundaries, and required environment configuration;
  installed local CLIs are resolved from `PATH` when their operator-approved
  workspace and other non-secret configuration are already present.
- Added a shard reconciler shared by task, router, generate,
  OpenAI-compatible, and agent-session paths. It deduplicates concurrent
  demand, deploys local GGUF weights across the smallest fitting set of idle
  nodes, restarts failed deployments in place or plans them again on the
  remaining nodes, evicts deployments idle for fifteen minutes, and redeploys
  them on the next request. It manages the deployments it creates and groups
  created with the new optional `auto_manage` field on `POST /api/shards`
  (llama.cpp RPC or vLLM); other operator-created groups keep the manual
  lifecycle. Requests for models that are already served do not invoke it, a
  request that names a model never starts a download, unknown model names keep
  their ordinary `503`/`404` and are not recorded, and failed deployments back
  off (ten seconds to five minutes) instead of being abandoned. Shard planning
  prefers one node and otherwise selects the smallest fitting node set instead
  of spreading across every eligible node.
- Fixed central updates on Linux and macOS: the downloaded release was executed
  to read its version before it was made executable, so every central update
  failed there.
- The shard health sweep no longer waits for a request that is still running
  on a degraded group. The wait ran on the orchestrator's health loop and
  delayed offline-node detection and dashboard snapshots for as long as the
  request lasted.
- A request still running on a shard group 60 seconds after the group became
  degraded is now cancelled, so teardown and repair no longer wait for the
  dispatch timeout (30 minutes by default). Engines are still stopped only
  after the request returns. A cancelled workflow subtask fails as a retryable
  `shard_execution_failure`; a cancelled router request receives `503` or an
  interrupted stream.
- Resuming a task or approving its result is no longer applied in memory when
  the change cannot be saved. Previously the task was left `running` with
  subtasks nobody dispatched, or `synthesizing` with no synthesis running, and
  the action could not be repeated. A synthesis start that cannot be saved now
  leaves a resumable failed task.
- Resuming a task whose subtasks are all complete (after a failed or
  interrupted synthesis) now returns it to its approval gate or synthesizes
  the result before responding. Previously it returned to `running` with
  nothing left to dispatch and never finished.
- Successful engine responses are now size-limited: 8 MiB for model lists and
  engine properties and 20 MiB for non-streaming generation and chat results,
  for Ollama and every OpenAI-compatible engine. A larger response fails the
  call with a non-retryable upstream error instead of being read into memory.
  Streaming generation is unchanged.
- Fixed `maistr0 join-cluster`: the command was dispatched only after the
  normal runtime had started, so it ran a startup election and started a node
  first, and on a quorum-enabled node that had not yet joined it exited at the
  startup check before recording anything. It now runs before flag parsing
  like `create-cluster`, and a failure exits with code `2` like the other
  one-shot commands (previously `1`).
- Node configuration validation now checks `managed_engines` whether or not
  `engines` is set, and reports a violation once. The check was inside the
  `engines` loop, so a managed-engine error was missed at validation (and
  surfaced later, at engine startup) when no external engine was configured,
  and repeated once per engine otherwise.
- Added first-time vLLM deployment on demand, off by default. With the new
  optional orchestrator setting `auto_deploy_vllm`, a request that names a
  model no group serves deploys it across idle nodes whose managed vLLM
  engines already hold it in their Hugging Face cache. Nodes report those
  models in a new optional `managed_vllm_models` status field (model ID,
  profile, a digest of the files, and whether weights are cached). Only nodes
  that agree are planned together, each node's profile is read again before
  planning, the existing planner refusals apply, and nothing is downloaded.
  Engines configured with `model_path` are not offered. A task that names no
  model never selects vLLM. Proved against fake vLLM processes only; see
  `docs/vllm-on-demand-design.md`.
- Shard planning no longer places a model on a managed vLLM engine that
  reports a different model, and prefers the engine that reports the requested
  one. This also applies to operator-created groups on nodes that send the new
  report; an engine with no report is eligible as before.
- Added an ordered plan for replicating trust and membership in quorum mode
  (`docs/quorum-membership-replication-plan.md`). Its first step has failing
  tests behind the `quorum_replication_pending` build tag; no quorum write
  path is enabled.
- A dispatch attempt whose record could not be written is no longer left
  marked as running. Previously the subtask could not be dispatched again and
  the attempt was reported as an unknown outcome after a restart, although no
  request had been sent.
- Fixed a dashboard error when the cluster model list failed to load, and
  escaped planner-supplied subtask IDs and task types in the Routing view.
- Appending to a stored dialogue that can no longer be decoded now returns an
  error instead of replacing the conversation with only the new turns. Peer
  chat logs a failure to record a round instead of discarding it.
- Log records now summarize an error by the types along its wrap chain plus
  message-free details (operation names, OS error codes, application error
  kinds, fixed standard-library sentinels) instead of only the outermost type,
  which was usually `*fmt.wrapError`. Error messages are still never logged.
- Shard planning for a model that does not fit one node no longer enumerates
  node subsets. Plans are unchanged; planning a refused 20-node llama.cpp
  placement drops from about 8 s and 14 GB of allocation to about 50 µs.
- Raised the required Go toolchain to 1.27.4 for standard-library advisory
  GO-2026-6859.
- Added `build/ci-local.ps1` and `build/ci-local.sh`, which run the hosted CI
  gates locally, including Linux and macOS lint and a Linux test run in WSL.
- Removed seven unused wrapper functions from `internal/discovery`,
  `internal/netutil`, and `internal/selfupdate`.
- Made legacy trust-roster persistence crash-safe by writing owner-restricted
  temporary files, syncing them, replacing atomically, and syncing the
  containing directory on supported platforms. Failed trust additions and
  revocations now restore a consistent previous in-memory/durable state.
- Applied the node execution-capacity gate to direct generate, chat, transparent
  proxy, managed-engine proxy, and dialogue inference. Draining now rejects
  every inference-bearing proxy/dashboard route.
- Added an additive bbolt memory-sync index and bounded store-side version 2/3
  paging. Existing databases rebuild the index on first open without changing
  record buckets or wire payloads; custom stores retain the snapshot fallback.
- Added explicit `join-cluster --confirm-join` intent creation and wired
  quorum pairing to commit pending membership, add an authenticated voter, and
  then activate it. Quorum mode remains globally read-only until application
  mutations and worker authority are replicated.
- Fixed the Windows external-process runtime-limit test to allow a fresh helper
  process to initialize before enforcing a still-bounded deadline.
- Removed unreachable speculative task-hedging machinery. The accepted
  configuration keys remain inert compatibility inputs.
- Added opt-in quorum bootstrap and a staged runtime: `quorum_enabled` requires
  `protected_identity`, and an explicit, one-time
  `maistr0 create-cluster --confirm-new-cluster` command. The command records a
  persistent cluster ID and bootstrap intent. Interrupted or concurrent creation
  converges on one ID, and joined nodes can never bootstrap a second cluster.
  Quorum mode starts Raft only on the bootstrapped first voter, defaults the
  listener to `:7454`, and skips LAN election and discovery. Since voter
  admission and quorum-backed application authority are not complete, HTTP
  mutations return 503 and the application remains read-only. This is not a
  global split-brain guarantee; existing configurations are unaffected.
- Added the initial quorum membership slice for already-committed voters:
  pairing records are replicated before trust changes, ejection removes voters
  before replicated revocation, startup reconciles committed membership to both
  local trust rosters and fails closed on legacy or inconsistent pins, and node
  registration checks the committed certificate and voter state. Voter
  admission is not available, and membership handlers remain behind the
  read-only guard.
- Fixed failover discovery exclusions persisting after a node selects a
  different coordinator. Excluded peers are restored after the old election
  exits, including when coordinator recovery races election cancellation.
  Discovery remains partition-local and does not provide quorum fencing.
- Expanded local diagnostics with redacted cluster endpoints, node identity,
  discovery authentication mode, IPv4 interface snapshots, and available local
  discovery, pairing, registration, cached version status, and listener health.
  Added LAN split-cluster troubleshooting guidance; these checks do not prove
  reachability.
- Discovery listeners now retry an initial UDP bind failure, allowing a running
  node-only instance to recover when the port becomes available. Failed
  per-interface beacon binds are retried while the address remains present.
- Configured coordinator seeds now use the paired certificate's actual identity
  rather than deriving one from the host name. Registration authenticates the
  expected coordinator before sending node status; an unknown configured or
  discovered coordinator cannot silently replace an already paired coordinator
  through subnet auto-pairing.
- Wildcard listeners advertise interface-specific HTTPS addresses and retain
  recent alternate peer endpoints. Registration, worker probes, and failover
  step-down verify expected identities when using those endpoints; explicit
  advertised addresses remain unchanged. A recent authenticated worker probe
  takes precedence over an unverified registration address, and remote
  registrations must match the client's paired certificate identity.
- Startup and failover elections refuse promotion when the local discovery
  listener fails during the election window; node failover retries transient
  listener failures and cancels the election window if the coordinator
  recovers. These changes do not provide quorum or prevent partitioned
  clusters.
- Node heartbeat probes now authenticate the expected coordinator identity.
  Switching coordinators cancels an outstanding election and gives the new
  coordinator an independent failure count. A promotion already under
  construction may still complete after recovery; it rechecks the selected
  coordinator before changing the local selection.
- Added opt-in native-credential-store identities for nodes, the host
  controller, and orchestrators, with an explicit stopped-process migration
  command and stable configured orchestrator ID. Default identities remain
  ephemeral. Protected credentials fail closed, but do not provide quorum or
  prevent split brain. Native stores are accessed through the new
  `github.com/zalando/go-keyring` dependency; Linux requires an available,
  unlocked Secret Service.
- Quorum-core reads now wait for committed FSM application, and submitted
  mutations that lose leadership or encounter shutdown report an unknown
  outcome. The running application is not yet integrated with quorum.
- The quorum core now checks pinned certificates in both Raft transport
  directions, enforces TLS 1.3 and client certificates on dynamically selected
  server configurations, binds newly initialized stores to their identities,
  and rejects missing, mismatched, or corrupt persisted state. Older unbound
  consensus-core state requires explicit recovery; an automatic migration is
  not yet available. These safeguards do not enable quorum in the running
  application.
- The standalone quorum core now tracks committed voter configurations and
  fences experimental worker attempts with committed challenges and durable
  reservations. It rejects inconsistent snapshot recovery and prevents
  previously rejected challenges from being reapplied after restart.
  Application routes and external engines are not yet fenced; split brain
  remains possible.
- Bumped the release version to `0.1.1.20`.
- Replaced harness-name checks with a capability-aware agent backend registry.
  Pi remains the default; optional registrations declare resume, streaming,
  cancellation, approvals, workspace isolation, model selection, and tool
  access. Missing backends no longer block startup or hide stored session
  history, and sessions are never silently rerouted.
- Added an opt-in bounded stdio process runner for external backend adapters.
  It requires an explicit executable and approved working directory,
  limits input/output, runtime, and concurrency, and joins process trees on
  cancellation and shutdown. Its JSON and line-stream interfaces do not provide
  a sandbox or define a harness-specific protocol.
- Added an opt-in Claude Code CLI backend, enabled only by explicit executable,
  workspace, and Anthropic API-key environment settings. It pins and checks the
  supported CLI range, maps session resume and streamed text/final results, and
  runs with tools/MCP disabled and restricted configuration. It does not claim
  approvals, workspace isolation, or mAIstr0 inference access.
- Added an opt-in Codex CLI backend using `codex exec --json` and native thread
  resume. It requires the documented 0.171.x CLI policy flags and runs with a
  read-only sandbox and no approval prompts; local Codex authentication and
  transcripts stay in the configured `CODEX_HOME`. It does not use mAIstr0's
  Chat Completions endpoint or claim workspace isolation.
- Added an opt-in OpenCode server backend with explicit managed/connect
  ownership, workspace-scoped permissions, transcript reconciliation, and
  server-confirmed cancellation. It requires OpenCode server API 2.3.2.x,
  rejects loaded plugins/MCP servers, and does not claim OS-level isolation,
  streaming, or mAIstr0 provider compatibility.
- Added an opt-in Gemini CLI backend using headless `stream-json`, native
  session resume, streamed assistant/tool events, and the shared bounded
  process runner. It pins Gemini CLI 0.70.x, requires explicit Google
  authentication and a sandbox provider, and disables hooks, extensions, MCP,
  and skills through generated system settings. Gemini CLI is not routed through
  mAIstr0 inference.
- Added an opt-in OpenHands Agent Server backend using the resumable session
  WebSocket and durable event replay. It requires authenticated operator-managed
  server version 1.63.1, binds sessions to an explicitly configured
  LocalWorkspace, and confirms cancellation through server state. It does not
  launch or own the server, claim OS-level isolation, or claim mAIstr0 provider
  compatibility.
- Added an opt-in Hermes Agent API Server backend using the durable Runs API,
  SSE replay, idempotent admission, and status-confirmed cancellation. It
  requires authenticated API Server version 0.23.3; sessions and runs remain
  gateway-owned, and Hermes execution policy remains operator-controlled.
- Added a version-sourced model endpoint compatibility matrix for Claude Code,
  Codex, OpenCode, Gemini CLI, OpenHands, and Hermes. Direct translated
  compatibility endpoints now reject unknown or unsupported request fields
  rather than silently dropping them.
- Added an evidence-based qualification procedure and 12-entry status register
  for the six managed-agent and model-endpoint-client integration paths. The
  register distinguishes fake contract coverage from real qualification;
  credentialed smoke tests remain opt-in, and no new real-harness or hardware
  support claim is made.
- Added dashboard status for registered agent backends, including availability,
  declared capabilities, execution location, configured workspace, isolation,
  and approval limitations. Stop requests are shown only for backends declaring
  cancellation support and are not mistaken for confirmation that work stopped;
  uncertain outcomes are shown without exposing raw error details.
- Replaced automatic peer update polling with opt-in central updates: the
  elected orchestrator verifies and applies a signed release catalog to itself
  before announcing it to healthy nodes, which download their own
  Windows/Linux/macOS binaries from the configured HTTPS service. Explicit
  paired-peer upgrades remain available behind their separate opt-in gate.
- Added a dashboard and host-controller Upgrade action for local executable
  paths or explicitly enabled paired-peer sources. Upgrades wait for idle and
  use a five-minute, node-bound, single-use mTLS rejoin ticket stored in a
  protected local cache; strict pairing and off-subnet security requirements
  remain unchanged, and long-lived private keys are never persisted. Upgrade
  controls are available on node cards and Local Network / Setup panels,
  including stopped application nodes; phase, progress, ticket state, and
  failures are exposed through service status and node SSE updates.
- Certificate fingerprint comparisons are now case-insensitive. Structured
  security audit events record identity lifecycle, PIN operations, certificate
  validation, trust changes, and rejected peer authentication without logging
  PIN or private-key values.
- Identity private keys are now process-local and never written to disk. The
  stable node ID and trust roster persist, but each startup creates a new
  certificate, so peers must be re-paired after a restart.
- Bumped the release version to `0.1.1.17`.
- Dashboard event streams now reconnect with capped exponential backoff and
  heartbeat monitoring, and fall back to polling while the cluster tab is
  active. Reconnection receives a fresh snapshot; HTTP actions are not queued.
- The orchestrator and node-agent APIs gzip JSON responses larger than 10 KiB
  when accepted by the client, while leaving non-JSON and protocol-upgrade
  responses unchanged.
- Cluster and compatibility model lists now support case-insensitive source and
  engine filters, opt-in keyset pagination that materializes only the requested
  page, and a bounded cache of recent pages. Legacy response shapes remain
  unchanged unless pagination is requested.
- Dispatcher failures now include phase context and structured trace events.
  Preflight-only exhaustion now completes with an attempt-limit error rather
  than leaving a subtask unfinished; retry eligibility and backoff are
  unchanged.
- Side-effecting task dispatch now admits only one local active attempt per
  subtask. Lost responses, cancellation/timeouts after dispatch starts, worker
  errors, restart recovery, and orphaned replica attempts become
  `outcome_unknown`; they are not automatically retried, reassigned, or
  resumed, and the task reports that reconciliation is required. Safe
  pre-execution model-not-found retry and separate router/shard inference retry
  behavior remain unchanged. This is not cluster-wide fencing or exactly-once
  execution; separate task submissions and partitioned coordinators can still
  run duplicate work.
- Legacy plain-text HTTP errors now use a shared JSON response with a stable
  error code, retryability, and available request, node, and operation context.
  Provider-compatible JSON envelopes and streaming error bodies are preserved.
- Linux releases now include amd64 and arm64 builds. Linux/Windows executables
  are UPX-compressed, and Windows amd64 releases also include a
  self-extracting `.exe` package.
- Added native macOS menu-bar and launchd support, with arm64 and amd64
  downloads. macOS packages are unsigned and not notarized.
- Bumped the release version to `0.1.1.15`.
- Raised the default subtask dispatch timeout from 10 to 30 minutes for longer
  model generations; `dispatch_timeout_seconds` remains configurable.
- Trusted nodes no longer get a join prompt while retrying registration after
  restart. Auto-opened prompts close when a node joins automatically; prompts
  opened manually remain available.
- Bumped the build version to `0.1.1.13` for testing.
- Same-subnet auto-join now resolves configured and discovered hostnames before
  checking local interface prefixes. The coordinator still validates the
  actual connection addresses before accepting a join.
- Bumped the build version to `0.1.1.11` for testing.
- Bumped the build version to `0.1.1.12` for testing so the cluster sees this
  pairing fix as newer than `0.1.1.11`.
- The pairing-access pane now shows the active one-use PIN only to requests
  originating from the local machine, including the local HTTPS dashboard.
  Added a persisted dashboard theme toggle and removed OS-driven theme mixing.
- Bumped the build version to `0.1.1.10` for testing.
- Windows GPU/NPU telemetry and runtime-device probes now suppress child
  console windows, preventing periodic hardware sampling from stealing focus.
- Bumped the build version to `0.1.1.9` for testing.
- Peer update checks now read the running executable's reported version after
  startup and use it as the update baseline, so a restarted node only stages a
  strictly newer peer release.
- Peer update replacement now serializes helpers and checks the installed
  executable's actual version before applying an update. The executable and
  peer manifest are updated and rolled back together, preventing duplicate
  restarts and stale update metadata.
- Windows controller child processes and updater version probes no longer
  create visible console windows.
- Peer updates now compare reachable trusted manifests before downloading and
  stage the highest available version, avoiding sequential restarts through
  intermediate releases.
- Routine HTTP request access records are kept in the application log file and
  no longer printed to the console.
- Bumped the build version to `0.1.1.8` for testing.
- Pairing access now shows generated PINs in the dashboard and supports a
  cluster-wide strict-verification setting. With strict mode off, nodes may
  auto-join when their connection is on a prefix assigned to the orchestrator's
  local interfaces; strict mode requires the verified fingerprint and one-use
  PIN for new joins and re-pairs without changing existing trust.
- Added persistent dashboard runtime settings, including opt-in
  `allow_peer_updates`, and a single-binary controller mode for node Start,
  Stop, Restart, and drain-before-stop controls. See
  [node service controller](./docs/node-service-controller.md).
- Task scheduling now treats ordinary text-model tags and agent-role
  capabilities as preferences rather than hard exclusions, while preserving
  explicit hardware requirements and vision-model checks. Automatic GGUF
  recovery can plan one model across the available idle cluster devices
  instead of requiring a single node to hold the full model; curated Ollama
  and Hugging Face acquisition remains bounded to approved model sources.

## 0.1.1 (2026-10-26)

Patch release adding opt-in update/discovery authentication and consolidating
measured performance, dashboard, synchronization, and test-hardening work.

- Added opt-in Ed25519 verification for peer-update manifests, optional
  cluster-secret HMAC authentication for LAN discovery, a privacy-safe
  dashboard status label, and Windows warnings for broad identity/log-file
  ACL grants. Existing checksum-only updates and unauthenticated discovery
  remain the defaults.
- The dashboard bundles ES modules with esbuild, preserves stable asset URLs
  without duplicate embedded aliases, and negotiates gzip for SSE streams.
  Full-snapshot event data and framing remain unchanged.
- Debounced memory and task-history sync now honors the configured heartbeat
  backstop during sustained local changes instead of waiting indefinitely for a
  quiet window.
- The default task heuristic recognizes additional sequence cues, semicolon
  lists, supported coordinated actions, and researcher/reviewer roles. The
  explicit `heuristic_v1` path and existing planner goldens remain unchanged;
  see [routing evaluation](./docs/routing-evaluation.md).

## 0.1.0 (2026-10-26)

Minor release consolidating the engineering audit, characterization coverage,
measured cleanup and performance work, concurrency and trust-boundary fixes,
responsibility refactoring, operational diagnostics, and CI regression gates.
Review the security migration below before upgrading.

### CI quality gates

- Split always-on Windows/Linux short PR checks from full process/race and
  independent native-package qualification. Both release formats require both
  reusable workflows; failed/skipped dependencies cannot satisfy aggregate gates.
- Added formatting, workflow and frontend/dependency vulnerability checks;
  consolidated repeated generation/scans and redundant fake-build jobs. Actions
  are SHA-pinned with read-only defaults and monthly reviewed updates.
- Scheduled benchmarks now compare six interleaved rounds against an approved
  fixed commit with conservative timing/allocation thresholds. Noisy or missing
  evidence is explicitly inconclusive, not a code regression or false pass.
- Benchmark fixtures join HTTP handlers before asserting released capacity;
  production routing behavior is unchanged. See [CI quality gates](./docs/ci-quality-gates.md).

### Operational measurement and release readiness

- Added bounded opt-in `maistr0-bench` HTTP workloads and machine-readable
  engine-direct/single-router/multi-router synthetic comparisons. Reports keep
  environment, outcomes and timing samples, not prompts, secrets or output.
  Real-model/hardware performance remains operator qualification, not a CI claim.
- Existing router events add correlated lifecycle/terminal phases without
  changing fields/routes; consumers should tolerate unknown phase strings.
  Transparent routing contributes to existing assignment wall-time metrics.
  Dispatch logs omit raw node/model/engine identifiers.
- Dashboard utilization distinguishes missing values from measured zero and
  labels telemetry freshness; non-ready shard members no longer appear ready.
- Release publication now depends on full reusable CI, tag/source-version
  equality and native package/install/replacement acceptance. Native archives
  use normalized metadata and include security and benchmark documentation.
  Same-source replacement is not historical-version migration or signature proof.
- Corrected the supervisor crash-loop test's terminal-error observation window;
  production supervisor behavior is unchanged.

### Security migration

- New pairing requires an out-of-band verified certificate SHA-256 fingerprint
  (`--orchestrator-fingerprint` / `orchestrator_fingerprint`) and a valid one-use
  PIN on every subnet. Existing stored pins remain compatible; discovery no
  longer permits PIN-less enrollment. Invitations require verified fingerprints
  in both directions, including JSON confirmation on local acceptance.
- Peer executable updates now default off. Enable only with
  `--allow-peer-updates`; `--no-peer-updates` overrides it. Opting in still grants
  paired publishers code-execution authority; checksums are not signatures.
- Enrollment certificates must match the actual TLS leaf before trust is
  persisted. Pairing responses are bounded, redirects refused, and remote
  status omits the active PIN. Both PIN checks reject expiration equality.
- Engine API URLs and health failures no longer expose endpoint credentials or
  arbitrary upstream errors. Unchanged redacted endpoint saves retain credentials.
  Printed configuration also redacts PINs and credential-bearing URLs without
  mutating executable configuration. Managed-process logs omit raw stdout/stderr,
  retaining metadata only.
- Existing identity and log files are restricted to mode 0600 when reopened on
  POSIX. Windows deployments must enforce directory/file ACLs separately.
  See [pairing/security migration](./docs/pairing-and-security.md#default-ephemeral-identity-migration).

### Fixes

- Runtime model selection now belongs to the node inventory owner. Default-only
  properties updates immediately update cached flags, and an in-flight inventory
  refresh cannot overwrite newer disabled/default selections. Endpoint omission
  rules, API/storage formats, and inventory refresh behavior remain compatible.
- Task creation, peer submission, and resume now reject a saturated or closed
  dispatch queue with `503` instead of waiting indefinitely or hiding admission
  failure. The plain-text error identifies the persisted task; admission is
  per subtask, so previously accepted work can continue independently. Inspect
  that task before retrying creation. Already-canceled requests return `409`
  before persistence. Payloads, storage formats, queue sizes, and direct-node
  inference limit scope are unchanged.
- Canceled queued jobs enter handlers canceled; canceled execution/pipeline
  admission no longer grants capacity. Pool close now joins workers and drains
  queued references safely with concurrent submit/close.
- Agent SSE write or encoding failures cancel and join the backend instead of
  continuing work for a lost client or silently dropping an unencodable event.
- Discovery shutdown joins its reader and tolerates concurrent Close callers.
  RPC cancellation joins both copy directions; dual HTTP/TLS shutdown closes
  and joins pending classifiers and grants handlers a five-second grace.
- SIGTERM and Ctrl+C initiate cooperative application shutdown. Normal quits
  cancel/join the updater; startup election/browser delays are cancellable.
- Node shutdown owns stage expiry callbacks, request closes, and runtime
  unloads. Stage operation waits honor cancellation, duplicate opens do not
  disturb existing engine state, and shutdown races clean up new resources.
  Parallel inference tools bound fanout through the existing worker pool.

- Managed-engine starts refused by the vLLM shard-network preflight no longer
  leak an output pipe (two file descriptors) per attempt; the pipe is now
  opened only after all pre-launch checks pass.
- If a shard member's start call succeeds but its status is not `ready` (for
  example, it crashed and is auto-restarting), failed shard-group startup now
  stops that member along with the members started before it.

- `POST /api/tasks/{id}/resume` now returns `409 Conflict` for a task that is
  still running, synthesizing, or awaiting approval instead of resetting
  in-flight subtasks to pending and dispatching them a second time. Resume
  also cancels the superseded task context, so a later cancel stops all work.
- Late subtask outcomes from duplicate or superseded dispatches no longer
  reopen a finished subtask or turn a completed task into a failed one.
- Memory sync no longer hides a failed read of a bbolt memory store.
  `GET /memory/sync` (node) and `GET /api/memory/sync` (orchestrator) now
  return `500` instead of an empty `200`/`204`. Node push and pull sync
  skip or fail that pass, so no peer watermark advances past unread data.
  `memory.Store.Snapshot()` and `SnapshotForPeer` are unchanged and still log
  and return an empty snapshot on read errors.
- Shutting down a node during a failover election now ends the 15-second
  candidate window immediately and prevents the node from promoting itself
  or starting a step-down watch after its failover coordinator has closed.
- The OpenAI-compatible router no longer panics when a managed shard group
  rejects a request: it skips the missing release callback and returns the
  rejection. It also checks that the head serves the model only after the
  group's capacity is acquired. If that check fails, it releases the capacity
  and returns `503`.
- `member_count` in the orchestrator snapshot counts every registered node
  again. A `break` after the first leader had stopped the count early.
- A dialogue or harness turn that ends no longer clears the cancel handle of a
  newer overlapping turn for the same ID. Interrupting a dialogue or deleting a
  harness session cancels every in-flight turn.
- Pairing trust is rolled back when the identity file cannot be saved, so a
  peer is never trusted in memory but untrusted after a restart. A failed
  pairing join still returns `400` and consumes the PIN, but no longer leaves
  the node trusted. A failed revocation still keeps the peer revoked in memory
  and returns the error.

### Development

- Added [concurrency/resource ownership](docs/concurrency-ownership.md),
  a reproducible production AST census, deterministic saturation and cleanup
  regressions, and a real-main Linux SIGTERM subprocess test. Documented
  intentional detached jobs, panic policy, remaining connection/polling limits,
  and the allocation cost of cancellable stage ownership.

- Reduced repeated record-copy allocations during memory-sync pagination
  without changing payloads, cursors, legacy ordering, byte limits, or storage.
  Added reproducible CPU/heap/trace workloads and before/after data covering
  routing, workflows, inventory/telemetry, publication, memory, and sharding.
  See [docs/performance-evaluation.md](docs/performance-evaluation.md) for measured
  gains, unchanged peak-memory behavior, controls, and limitations.
- Added structured, privacy-safe scheduler candidate/score/capacity diagnostics
  using the existing debug log level, plus a reproducible synthetic evaluation
  harness comparing round-robin, least-loaded, capability-aware, and existing
  scoring. Recorded CPU/allocation and simulated workload results across two
  seeds; retained the current scorer because alternatives have mixed tradeoffs.
  See [docs/scheduler-evaluation.md](docs/scheduler-evaluation.md).
- Removed verified uncalled internal helpers, redundant factory/consensus state,
  and adapter forwarding methods. Shared pairing-PIN validation, trust-pin
  updates, request-ID generation, upstream status classification, and recent-task
  cache rebuilding without changing public contracts or dependencies.
- Added [docs/cleanup-inventory.md](docs/cleanup-inventory.md) with usage evidence,
  retained indirect/platform code and intentional duplication, dependency
  findings, regression coverage, and validation results.

### Documentation

- Added [docs/distributed-guarantees.md](docs/distributed-guarantees.md). It
  lists what election, trust, task, capacity, streaming, memory-sync, and
  shard-group behavior does and does not guarantee, especially under network
  partition, and names the tests that cover each guarantee.

### Compatibility

- `POST /api/tasks/{id}/resume` returns `409` for tasks that are not failed or
  cancelled. The OpenAPI spec now documents this.
- The memory sync `GET` endpoints return `500` instead of an empty success
  when the local store cannot be read.
- Request and response bodies, routes, configuration keys, and storage
  formats are unchanged.

## 0.0.24.4

Released: 2026-10-25.

### Fixes

- Fixed the flaky `TestDynamicVoterMembershipAndLastVoterProtection`
  consensus test: it now removes a follower and tolerates a leader change
  while committing the removal.
- Fixed the flaky `TestPairWithAddressContextCancelsInFlightRequest` test:
  its server now aborts the connection when a request is cancelled, instead
  of sending an implicit empty `200` that could race the cancellation.
- The dual HTTP/HTTPS peer server now reports a real serve failure from either
  listener instead of discarding the second server's result; normal shutdown
  still returns no error.
- The router stream buffer pool stores `*[]byte`, so returning a buffer no
  longer allocates.

### Development

- CI runs golangci-lint v2.15 (v2.13 cannot read Go 1.27 export data) with a
  new `.golangci.yml`. The codebase now reports zero errcheck, staticcheck,
  unused, and ineffassign issues on Linux and Windows.
- Added `internal/closeutil.Discard` for deferred best-effort closes of
  read-only resources. Other unchecked errors are now handled explicitly.
- Removed 43 unused functions.
- The node reverse proxy uses `httputil.ReverseProxy.Rewrite` instead of the
  deprecated `Director` hook. It keeps the same forwarding headers.
- `.goreleaser.yaml` uses `archives.ids` instead of the deprecated
  `archives.builds`.
- CI runs govulncheck v1.9.0. v1.1.4 panics on Go 1.27 syntax.

### Compatibility

- API routes, JSON wire formats, configuration keys, and storage formats are
  unchanged.

## 0.0.24.3

Released: 2026-10-25.

### Development

- Added `build/test-race.ps1` and `build/test-race.sh` to run the race
  detector. Both default to `./...` when given only flags. On Windows, the
  script finds the MinGW compiler and works around DLL shadowing in `PATH`
  (for example, older DLLs in `C:\Program Files\Multipass\bin` that crash
  `cc1.exe` with `0xC0000139`), so native Windows race tests run without
  changing system settings.
- Shell scripts are checked out with LF line endings on every platform.
- Development docs describe the cgo toolchain fix; native Windows race tests
  are no longer documented as unsupported.

### Compatibility

- No API, configuration, storage, or wire-format changes.

## 0.0.24.2

Released: 2026-10-25.

### Performance

- Nodes and orchestrators skip building dashboard snapshots when nobody is
  subscribed to `/api/events`. Shared publishers coalesce bursts away from
  request handlers and suppress byte-identical frames; newly connected
  subscribers still receive current state. SSE payloads and framing are unchanged.
- Reuse named HTTP timeout profiles and connection pools while retaining
  certificate pinning, redirect policies, custom timeouts, and streaming
  cancellation.

### Reliability

- Cancel and join background publishing, health, registration, discovery,
  telemetry, inventory, and adaptive synchronization work before closing shared
  stores. Owned HTTP listeners and active upstream SSE requests stop with their
  service.
- Bound peer task-list reads by the existing configured sync limit, check HTTP
  errors, and cancel in-flight reads when snapshot publishing stops.
- Split supervisor and shard planning/lifecycle responsibilities into focused
  files without changing configuration, API, or storage formats.
- Publish a shard health teardown's failed state and release its operation
  claim together after the persistence attempt, so an immediate replacement
  cannot observe `failed` and then receive a transient model-exists conflict.

### Development

- Isolate agent and orchestrator test fixtures from host engine/hardware
  probing and join background work during cleanup. Preserve existing tests
  while reducing local package runtimes.
- Add weekly/manual snapshot, scheduler, and sync-paging benchmarks with
  repeatable samples and environment metadata.
- Check generated dashboard assets for drift in Linux CI. Normalize generated
  asset line endings so Windows and Linux builds produce identical content
  hashes and gzip/Brotli sidecars.
- Refresh the engineering assessment and document local Ubuntu WSL race
  validation with Go 1.27.3.

## 0.0.24.1

### Versioning

- Add a fourth numeric iteration component for rapid releases:
  `0.0.24.1`, `0.0.24.2`, ..., `0.0.24.10`. Comparisons are numeric;
  `0.0.25` remains newer than every `0.0.24.x` iteration. The prior local
  0.0.25 development build was not a published release; install this build
  manually on any node running that development version, since automatic
  updates intentionally never downgrade.
- Accept four-component versions in peer manifests and schemas; avoid numeric
  overflow when comparing long iteration numbers. Build scripts generate
  platform bundle metadata, and release automation packages four-component
  tags without relying on SemVer-only release tooling.

### Fixed

- Persist a retryable failure on the actual shard group when a membership
  replan cannot place every selected node, instead of leaving the group stuck
  in planning because a node ID shadowed its group ID.
- Advertise ready shard text-model capabilities to the scheduler even when the
  worker reports explicit hardware-only capabilities, so writing, summaries,
  and translation are not incorrectly rejected as having no compatible model.
- Let initial workflow planning use automatic acquisition when the cluster has
  no eligible planning model; keep ordinary writing roles out of hard capability
  requirements in generated plans.
- Keep registered workers online when a combined-role host alternates worker
  and coordinator-candidate LAN announcements under the same ID. Probe the
  trusted worker address instead of treating the role change as an expired
  announcement; retain offline detection and foreign-coordinator exclusions.
- Verify automatically managed shard heads against saved model metadata on
  startup, recovery, health checks, and inference. Restore matching local GGUF
  weights when starting a stopped group whose shared head was reconfigured for
  another model; fail explicitly if the original weights are unavailable.
- Honor `dispatch_timeout_seconds` for inference HTTP calls, including shard
  planning and synthesis, instead of enforcing a separate fixed ten-minute
  client limit. Include shard request-slot waits in the budget and preserve
  caller cancellation. Remove the node-dashboard task-submission proxy's
  competing fixed timeout.
- Consume managed shard generation as SSE and flush node-proxy headers/chunks
  immediately. Log safe progress counts (including reasoning-only output)
  without prompt/answer text, reject truncated/error streams explicitly, and
  explain generation timeout failures with configuration guidance.
- Include ready shard models in automatic task planning, work execution, and
  answer synthesis. Route all stages through the managed head, serialize group
  requests, and avoid reserving already-held member slots a second time.
- Explain unavailable planning models with actionable readiness guidance.
- Allow ten minutes for managed model-head loading instead of terminating large
  distributed GGUF loads after thirty seconds. Keep RPC worker startup short,
  extend managed-start and dashboard shard-proxy deadlines, and retain
  cancellation and failed-start cleanup across restarts.
- Refresh per-device accelerator memory through the installed llama.cpp runtime,
  including Vulkan devices previously reported without free memory. Publish
  installation-time readings before planning and clear failed runtime readings.
- Let the shard wizard select its model-head node and reuse local Ollama/LM
  Studio GGUF weights without requiring an already loaded model. Persist a
  matching automatic head and preserve the explicitly selected head in planning.
- Inspect managed-worker availability before model selection and explain
  unavailable engines and inventory failures in the shard wizard.

### Added

- Version 0.0.24.1: automatically stage newer executables directly from pinned
  paired peers and apply only while the entire local process is idle. Preserve
  startup arguments/configuration, retain the previous executable, and support
  packaged Windows/Linux target bundles. Add `--no-peer-updates`; explicitly
  document the accepted unsigned-peer executable trust risk and deferred
  signing/publisher-authorization work. Existing versions require a one-time
  manual upgrade to gain bootstrap support.
- Add **Edit members** to shard-group cards: add/remove worker nodes, install
  missing RPC runtimes, drain inference, release old placement, refresh device
  telemetry, and reload the same saved model/group with comfortable-memory
  proportional placement. Retain the model head; moving weights to another
  head is not supported by membership editing. Add the protected
  `POST /api/shards/{id}/members` route and matching contracts/fixtures.
- Recover missing task models by loading compatible local GGUF weights on idle
  managed nodes, then automatically downloading a recommended public Hugging
  Face Qwen2.5 Instruct GGUF if necessary. Verify LFS SHA-256, exact size and
  GGUF metadata, persist the cache, and start a managed single-node group before
  retrying assignment. Preserve active groups and operator heads.
- Add protected `download-model` managed-engine APIs and the additive
  `huggingface` local-inventory source. Older nodes must be upgraded to download;
  existing routes, configuration defaults, and persistence formats are unchanged.
- Add dashboard and API start/stop/restart for saved shard groups. Stop drains
  inference and retains configuration; start/restart replan current memory with
  the saved model, pins, and head, retain the group ID, and protect engines owned
  by other groups.
- Extend the shard-group state enum with `stopped` (additive contract migration;
  existing records require no rewriting). Clients must accept this unavailable
  state. Stopped groups remain stopped across recovery and shutdown. Interrupted
  `stopping` records now recover to retained `stopped` groups rather than being
  deleted; reissue DELETE to remove an interrupted deletion.
- Delete failed shard groups from dashboard cards, including node-dashboard
  forwarding, duplicate-click protection, and explicit cleanup errors.
- Document shard chat usage, explicit OpenAI requests, and failed-group recovery.
- Automatically download, SHA-256 verify, install, and persist missing llama.cpp
  RPC workers when selecting nodes in the shard wizard. Support official
  Vulkan archives and custom llama-xdna.cpp release archives on Windows/Linux
  amd64. Check installer-managed workers for updates while idle, defer active
  updates, and preserve operator-configured workers and existing installations.
- Add current-orchestrator-protected worker installation APIs, with matching
  dashboard forwarding, schemas, and fixtures. Local-model discovery and
  idle-only head configuration use the same authenticated control path.
  System drivers and vLLM setup remain operator-managed.

## 0.0.24 - 2026-10-24

### Added

- Let operators Ctrl-click a healthy cluster node to open the shard-group
  setup wizard, select compatible managed engines and models, and create
  memory-aware placements with a 2 GiB per-device safety margin.
- Expose protected model-profile inspection for allow-listed GGUF files and
  cached/local Hugging Face models without returning their filesystem paths.
- Add a dashboard "Refresh view" button that re-fetches only the active tab's
  data. A browser reload now restores the active tab, sub-tab and mAIstr0 chat
  transcript for that browser tab (stored in `sessionStorage`).

### Fixed

- Make mAIstr0 chat replies readable in the light colour scheme, which
  previously showed dark text on a hard-coded black bubble.
- Remove the welcome card when the first chat message appears, so replies
  scroll inside the chat instead of overflowing the page until a reload.
- Answer read-only cluster-status questions directly from live inventory,
  health, task, shard, and version APIs instead of requiring an LLM-generated
  JSON task plan. Report common model names, offline nodes, unavailable
  inventories, and partial API failures explicitly.
- Retry invalid automatic task plans once per selected model, then try another
  eligible model. Validate JSON, graph dependencies, and task contracts before
  accepting/caching a plan; preserve cancellation and terminal error responses.
- Send LAN discovery announcements from every local IPv4 address so
  multi-homed hosts (for example a Hyper-V switch plus a bridge on one subnet)
  stay visible; previously one OS-chosen interface could leave a node's
  announcements unheard and cause a split brain.
- Stop dashboard node lists from flickering, dropping, or duplicating cards.
  The keyed DOM patcher anchored insertions on an element it had just removed
  whenever a card's live telemetry changed, so most live updates threw and
  left the Overview, Nodes, and Local network lists partially rendered.
- Log and rebind the discovery listener after UDP read errors instead of
  silently stopping discovery.
- Make a failover-promoted orchestrator step down and rejoin as a node when a
  trusted orchestrator that still answers as elected outranks it, is the one
  it replaced, or leads more members. A later failover reinstates it.
- Answer cluster-status questions from node dashboards: node agents now proxy
  read-only `GET /api/cluster/health` and `GET /api/shards` to the joined
  orchestrator, and forward the `GET /api/tasks` query string (pagination).
  Nodes without engines are reported as "none configured or detected" instead
  of "legacy node".

## 0.0.23 - 2026-10-24

### Added

- Add fake llama.cpp RPC, llama-server, and vLLM headless process binaries and
  integration coverage for managed group creation, streaming/non-streaming
  router chat, killed workers, degraded/failed teardown, and rebuild.
- Build the S3 supervisor and sharding fake binaries on Linux and Windows CI;
  retain Linux race and govulncheck gates. Generate typed shard fixtures and
  check all shard operations, schemas, and untracked fixture drift.
- Document sharding lifecycle, engine/OS CPU/GPU/NPU support requirements,
  threat boundaries, troubleshooting, and an entirely untested real-machine
  hardware validation checklist.
- Document additive RPC relay/backend member fields in the shard-group schema;
  no route, persistence format, or configuration default changes.
- Protect llama.cpp worker traffic with pinned mutual-TLS relays and require
  trusted private interfaces for distributed vLLM traffic, with an explicit
  insecure-network override and warnings.
- Add the optional `llamacpp-xdna2-npu` managed-engine profile for the
  enhanced XRT-backed llama.cpp build, including explicit XDNA device
  selection, single-sequence operation, CPU fallback, and Q4NX deployment
  guidance.

### Changed

- Split DeepSeek tools and harness execution/routing, and memory-store record,
  performance, and synchronization responsibilities into files below 500
  lines without changing public APIs, behavior, or bbolt encodings.

### Fixed

- Make Linux vLLM supervisor tests use valid model-ID configuration and wait
  for child startup evidence rather than racing process readiness.

## 0.0.22 - 2026-10-22

### Added

- Add an allow-list-backed node supervisor for llama-server, ggml-rpc-server,
  and headless vLLM workers, with paired-orchestrator lifecycle APIs, readiness
  checks, bounded restart backoff, and process-tree shutdown.
- Add typed OpenVINO, Hexagon, and FastFlowLM XDNA 2 NPU profiles with
  vendor-aware engine matching, NPU model eligibility explanations, and
  operator-only RPC validation opt-in.

## 0.0.21 - 2026-10-22

### Added

- Support optional bearer API keys for configured OpenAI-compatible engines,
  report available model size/context metadata, and document the `llamacpp`
  engine name and secret-handling behavior.
- Add an optional per-device CPU/GPU/NPU inventory with accelerator memory,
  supported backends, NUMA nodes, and network-link details while retaining the
  legacy node hardware fields.
- Report verified engine capabilities and model execution devices, match engine
  ordering and GPU/NPU model bonuses to node devices, and only credit NPU
  election strength when a ready model reports running on an NPU.

### Fixed

- Share vLLM-compatible chat request construction across generation, chat, and
  streaming, including chat temperature and max-token options.

## 0.0.20 - 2026-10-22

### Added

- Add contributor and vulnerability-reporting guidance, focused issue and
  pull-request templates, architecture and operational reference docs, and a
  short README linked to those references.
- Publish tagged Windows/Linux amd64 release archives with SHA-256 checksums;
  add a golangci-lint CI job and uploadable Go coverage reports.
- Add per-node/model transparent-router circuit breakers, separate first-byte
  and idle-stream timeouts, opt-in per-client request/concurrency limits, and
  prompt-free router metrics for attempts, failures, queue depth, latency, and
  active streams. Expose breaker states through router request events and SSE.
- Document the peer trust model and harden local dashboard access, pairing
  secret handling, certificate pin changes, inbound request limits, and TLS
  transport requirements.
- Standardize application logs on structured `log/slog` records with configurable
  levels, preserve daily rotation and seven-day retention, and correlate
  orchestrator-to-node dispatches with standard `X-Request-ID` headers.
- Add a prompt-free `--diagnostics` report with redacted configuration,
  bounded engine health probes, read-only database checks, and metadata-only
  recent error summaries.
- Require Go 1.27.3, which includes fixes for standard-library vulnerabilities
  reported by `govulncheck`.

### Fixed

- Expire idle pipeline-stage requests so lost open acknowledgements cannot
  retain node capacity indefinitely; drain requests and retire prior-plan
  stages before automatic replanning to prevent stale assignment conflicts.
- Fix the non-Windows tray build so Linux release binaries compile.

## 0.0.19 - 2026-10-21

### Changed

- Recommend local model-assisted task planning, cache successful normalized
  plans in memory, improve heuristic fan-out and synthesis, add quality/latency
  routing estimates, and support disabled-by-default p95 speculative hedging.
- Document how to verify release artifact versions and clarify that distributed
  pipeline inference remains simulated until production stage backends are added.
- Add request IDs and prompt-free request logging to production HTTP listeners,
  with a 256 MiB request-body cap layered over route-specific limits.

## 0.0.18 - 2026-10-21

### Added

- Add protocol-v2 request-local stage open/prefill/decode/close operations with
  typed binary activation tensors and verified runtime capability reporting.
- Exercise token-by-token stage dispatch and request cleanup with the simulated
  backend; ordinary llama.cpp and vLLM adapters remain non-stage-capable unless
  their runtime explicitly implements the stage protocol.
- Document the protocol-v2 stage contract and clarify that production
  llama.cpp/vLLM partial-layer backends are still pending.

## 0.0.17 - 2026-10-21

### Added

- Add a three-node simulated pipeline integration test covering contiguous
  placement, stage invocation order, and streamed OpenAI-compatible output.
- Add configured OpenAI-compatible adapters for TGI, LocalAI, MLX-LM, SGLang,
  and generic servers, plus a llama.cpp RPC deployment profile for trusted
  multi-host inference.
- Add node-side pipeline-stage loading, streaming forward and unload endpoints,
  with simulated and local HTTP stage-engine adapters.
- Add configured sharded-model placement, atomic multi-node capacity
  reservations, persisted pipeline plans, and OpenAI chat dispatch across stages.
- Show whole versus sharded models, live pipeline stages and transfer/utilization
  telemetry in the Workload view, with a control to recompute placement and load
  stages.
- Document how to configure distributed sharded models and the current PP-only
  runtime requirements and limitations.

## 0.0.16 - 2026-10-19

### Added

- Expose expanded Prometheus metrics at `/metrics` while retaining the
  `/api/metrics` alias, and add `--print-config` for normalized configuration
  output without starting services.
- Provide example systemd user and macOS launchd service definitions.
- Allow node and orchestrator configurations to tune sync page/request limits
  and timeouts while keeping the existing 64 MiB and 10-minute defaults.

### Changed

- Add reverse-proxy and metrics-scraping guidance, including the requirement to
  preserve mutual TLS for cluster traffic.
- Batch bbolt memory snapshot merges by record group and skip writes for
  unchanged dialogue records.

## 0.0.15 - 2026-10-19

### Changed

- Make the per-subtask dispatch deadline configurable, defaulting to 10 minutes
  for slower local model inference.

## 0.0.14 - 2026-10-19

### Added

- Detect unavailable orchestrators with periodic status probes and promote a
  trusted cluster node after four consecutive failures, without blocking node
  scheduling or requiring surviving members to pair again.
- Expose task dependency graphs through `GET /api/tasks/{id}/dependencies`,
  including sorted task nodes, statuses, descriptions, and dependency edges.

### Changed

- Batch periodic memory synchronization and de-duplicate buffered snapshots by
  record ID, re-queuing failed batches for retry.
- Refresh stale hardware telemetry after 30 seconds and mark unavailable GPU
  statistics explicitly so schedulers do not treat missing data as idle.
- Use atomic snapshots for built-in learned-bias and custom-profile reads in
  scheduler scoring paths.

## 0.0.13 - 2026-10-19

### Added

- Automatically provision a fitting model from the bundled Ollama catalog
  when a workflow subtask has no compatible model in the cluster.

### Changed

- Cancel model downloads when the initiating request is cancelled and allow
  longer model-pull operations than inference requests.

## 0.0.12 - 2026-10-18

### Fixed

- Make default automatic startup join an already-running orchestrator instead
  of starting a competing coordinator based on local capability. Wait one full
  discovery lease for late LAN announcements; simultaneous first starts still
  elect a coordinator by capability and stable ID.

### Added

- Add a visible join action for discovered orchestrators in the Local network
  view while retaining the context-menu action.

## 0.0.11 - 2026-10-18

### Added

- Let an unjoined node join a selected LAN-discovered orchestrator from the
  Local network context menu, using the selected coordinator's TLS identity
  and an optional one-use PIN.

## 0.0.10 - 2026-10-18

### Added

- Add an experimental durable consensus foundation with persistent cluster
  identity, mutual-TLS transport primitives, dynamic voter membership, and
  partition/restart tests. Runtime election and mutation paths are not yet
  integrated, so this release does not provide a global no-split-brain
  guarantee.

## 0.0.9 - 2026-10-18

### Fixed

- Ensure task waits do not report terminal completion before the final task
  checkpoint has been persisted.
- Correct coordinator candidate selection after switching orchestrators, and
  stop probing stale node announcements that now belong to another coordinator.
- Keep task-history sync diagnostics in the rolling log file without printing
  routine sync messages to the console.
- Persist successful dispatch attempt metadata and subtask output in one task
  snapshot, and mark in-flight attempts indeterminate when restart recovery
  finds them still running.

### Added

- Show request/attempt IDs, worker placement, status, failure class, HTTP
  status, duration, and error details for every task dispatch attempt.
- Support optional worker-local `Idempotency-Key` result replay for successful
  non-streaming generate requests; this is bounded best-effort deduplication,
  not exactly-once execution.

### Changed

- Preserve an external dispatch deadline as a timeout when it expires during a
  retry rather than reporting it as ordinary cancellation.

### Development

- Run `go test -race ./...` on the Ubuntu CI runner. Windows local race runs
  remain blocked on this host by ThreadSanitizer shadow-memory allocation
  failure (error code 87).

## 0.0.8 - 2026-10-15

### Changed

- Share node/global capacity reservations between workflow dispatch and direct
  inference routing, and expose the same cluster health/capacity view through
  the API and SSE dashboard snapshots.
- Reduce scheduler and history hot-path work with capability/readiness
  prefilters, pure score calculation, in-memory indexes, adaptive sync
  intervals, and opt-in cursor paging; split dashboard code by view and keep
  component lock and context rules documented.

### Validation

- `go test ./... -count=1`
- `go vet ./...`
- `node --test web/app_test.js`
- `.\build\build.ps1` (Windows, Linux, and Ubuntu Linux release binaries)

## 0.0.7 - 2026-10-15

### Added

- Detect and configure llama.cpp OpenAI-compatible servers, including the
  managed-server port, and filter the bundled model catalog by engine.
- Add live hardware, engine inventory, and model details to expandable node
  cards; prefer FastFlowLM on NPU-capable nodes when a model exists on multiple
  local engines.

### Changed

- Keep memory-sync diagnostics in the rolling log file without echoing them to
  the console, and reduce routine console output.
- Document local and paired-client access to the orchestrator API.

### Fixed

- Give memory synchronization a dedicated 10-minute HTTP client instead of
  the peer-control client's 5-second timeout, preventing slow transfers from
  being cut off and reported as unexpected EOF by the other node.
- Avoid detecting ordinary Windows input devices as NPUs.
- Preserve FastFlowLM identity and model names while sharing the OpenAI-
  compatible vLLM implementation.
- Use Explorer rather than `rundll32` when opening links and log files on
  Windows.

### Validation

- `go test ./... -count=1 -timeout 5m`
- `go vet ./...`
- `node --test web/app_test.js`
- `.\build\build.ps1` (Windows, Linux, and Ubuntu Linux release binaries)

## 0.0.6 - 2026-10-14

### Fixed

- Preserve LF line endings for contract fixtures on all platforms, preventing
  Windows checkout conversion from causing false golden-file test failures.
- Update CI checkout, Go setup, and Node setup actions to Node.js 24-based
  releases, removing deprecated Node.js 20 action-runtime warnings.
- Retry automatic task planning with another advertised node/model when the
  selected planning model fails, and return an explicit error if no candidate
  succeeds.
- Allow task-history and memory bootstraps to transfer histories larger than
  64 MiB using protocol-v2 cursor pages and bounded POST batches, without
  advancing peer watermarks before a transfer completes.
- Reject a single sync record that exceeds the per-request limit explicitly.

### Added

- Report per-engine model inventory status, check timestamps, and errors, while
  retaining the last successful inventory during transient probe failures.
- Add a separate transparent inference router for OpenAI, Ollama, and
  Anthropic-compatible paths, with model-aware engine selection and provider
  request/stream forwarding that does not invoke DAG planning.
- Retry task dispatch across up to five distinct node/model pairs with
  transient-failure classification, bounded deadlines/backoff, and durable
  per-attempt status in task history.
- Add stable request/attempt IDs and prompt-free router events reporting node,
  model, engine, reservation time, time to first byte, status, and failure
  class through the API and SSE snapshots.
- Report engine readiness and protocol capabilities per node and exclude
  explicitly unready engines from scheduling.
- Add integration and contract coverage for retry boundaries, cancellation,
  streaming failover safety, request forwarding, attempt persistence, and
  engine readiness.
- Regression coverage for planner model failover after a model-load failure.
- Regression coverage for multi-page transfer, watermark handling, and task
  and memory snapshots larger than 64 MiB.

### Validation

- `go test ./... -count=1 -timeout 5m`
- `go vet ./...`
- `node --test web/app_test.js`
- `.\build\build.ps1` (Windows, Linux, and Ubuntu Linux release binaries)

## 0.0.5 - 2026-10-14

### Added

- Versioned incremental synchronization for memory and task history, with
  per-record origin/sequence metadata, persisted peer watermarks, idempotent
  merges, legacy-record backfill, and full-snapshot fallback for older peers.
- OpenAPI 3.1 and JSON Schema 2020-12 contracts for the orchestrator and node
  APIs, configuration, task/scheduler structures, node status, discovery, and
  memory records.
- Exported HTTP request/response fixtures, generated scheduler scoring
  fixtures, contract drift checks in CI, and a language-neutral porting guide.
- Configuration normalization and validation, shared domain errors and worker
  pool primitives, and persistence interfaces for memory and task history.

### Changed

- Split orchestrator, node-agent, and task-manager responsibilities into
  focused components while preserving existing routes and wire formats.
- Keep legacy bbolt databases and peers compatible; synchronization metadata is
  optional and mixed-version peers continue to use full snapshots.

### Validation

- `go test ./...`
- `go vet ./...`
- `node --test web/app_test.js`
- Windows, Linux, and Ubuntu Linux release builds

## 0.0.4 - 2026-10-13

### Added

- Cross-platform CI for Go tests, vet, dashboard tests, and Windows/Linux builds.
- Process-level integration coverage for secure pairing, authenticated requests,
  streaming inference, and restoring conversations after restart.
- A system-status API and dashboard warning when persistent memory is unavailable.
- LM Studio support and automatic discovery/rescanning of local model engines.
- LAN orchestrator election based on node capability, with stable-ID tie
  breaking and a local worker on the elected orchestrator.
- Synchronization of node memory and task history across joined and peer clusters.
- Versioned incremental memory and task-history synchronization with persisted
  per-peer watermarks and full-snapshot fallback for legacy peers.
- OpenAPI 3.1 and JSON Schema 2020-12 contracts, exported HTTP golden fixtures,
  scheduler-generated assignment fixtures, and a language-neutral porting guide.
- Shared `execute_workflow` support for Pi and DeepSeek, including dependency
  scheduling, output contracts, retries, review gates, and persistent human
  approval.
- Task checkpointing, dependency-aware execution, and capability-based model
  scheduling.
- Windows NPU utilization reporting using DXCore adapter identification and
  GPU Engine counters when available.

### Changed

- Normalize node and orchestrator configuration in one place and validate all
  settings before startup, reporting each invalid value with exit code 2.
- Separate orchestrator and node-agent HTTP handlers from their server lifecycle
  and state-management code.
- Keep DXCore COM object pointers typed to avoid unsafe integer-to-pointer
  conversions in Windows NPU telemetry.
- Add opt-in model-assisted task planning with explicit subtask roles,
  dependencies, expected outputs, and approval controls while preserving
  heuristic decomposition as the default.
- Restore in-progress work after an orchestrator restart as failed with an
  interruption reason instead of presenting it as still running.

### Validation

- `go test ./...`
- `go vet ./...`
- `node --test web/app_test.js`
- Windows and Linux release builds

## 0.0.3 - 2026-10-10

### Added

- Persistent application logging with pairing/TLS diagnostics, daily rotation,
  seven-day retention, and tray-menu access to current and archived logs.
- Unified cluster overview showing current and recent tasks alongside their
  assigned nodes, with assignment selection highlighting the execution node.
- Offline member visibility, last-seen information, and CPU/memory utilization
  history alongside existing GPU telemetry.
- Pi access to the same cluster, model, task, web, math, and memory tools as
  the DeepSeek harness.

### Changed

- Classify pending, running, completed, failed, cancelled, and unknown subtasks
  explicitly; no longer count pending or cancelled work as running.
- Replace inferred worker-to-worker topology edges with explicit
  task/subtask-to-node assignments.
- Keep scheduling APIs restricted to healthy nodes while exposing known
  offline members in dashboard snapshots.
- Limit event snapshots to the 50 most recently updated tasks and avoid
  rebuilding dashboard sections when their displayed data has not changed.
- Refresh the displayed tool catalog when switching agent harnesses.

### Validation

- `go test ./...`
- `node --check web/static/app.js`
- Windows and macOS hardware-package cross-compilation

## 0.0.2 - 2026-10-06

### Added

- Native Go Pi agent runtime as the default interactive orchestrator harness,
  with DeepSeek retained as an alternative.
- Runtime harness selector that applies to new conversations while preserving
  the harness for existing conversations.
- Tabbed workspace panels for batch submission, topology, nodes, workload,
  local network, and tasks.
- Dashboard views for the interactive orchestrator, cluster workload, and
  persistent memory and learning.
- Node properties dialog for configuring model engines, default and disabled
  models, network discovery, tray/browser behavior, and memory location.
- Controls to refresh one or all nodes' model registries and visibility for
  discovered LAN peers in the cluster topology.

### Changed

- Refresh node model registries automatically so newly available models are
  reflected without restarting the node.
- Expand the README with dashboard workflows and Windows/Linux build commands.
- Document Pi runtime scope, harness configuration, workspace tabs, and
  versioned release builds.

## 0.0.1 - 2026-10-05

### Added

- Streamed model output from Ollama and vLLM/FastFlowLM through node and
  orchestrator endpoints, including OpenAI-compatible chat completions.
- Temperature and maximum-token forwarding for engines that support those
  generation options.
- Task cancellation through `POST /api/tasks/{id}/cancel`, with dashboard
  controls and a limit of 16 concurrent orchestrator dispatches.
- Combined task results assembled in subtask order.

### Changed

- Reject task submissions when any subtask cannot be assigned to a compatible
  model, rather than silently accepting partial work.
- Return isolated task snapshots to avoid exposing concurrently-mutated task
  records.
- Improve sentence decomposition and generated subtask identifiers.
- Preserve system, user, assistant, and tool roles when handling
  OpenAI-compatible chat requests.
- Use the version declared in `internal/version/version.go` in release builds;
  report semantic version strings consistently and compare legacy numeric
  versions during migration.
- Expand the README with setup, engine, API, and current task-planning details.

### Validation

- `go test ./...`
- `go vet ./...`
- `node --check web/static/app.js`
