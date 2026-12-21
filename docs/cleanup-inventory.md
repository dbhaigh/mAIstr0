# Evidence-based cleanup inventory

For the current comparison see [Phase 2 semantic consolidation](#phase-2-semantic-consolidation).
The preceding cleanup programme's measurements and deferrals are historical.

## Scope and compatibility

This records the Prompt 2 cleanup against the working tree after the
distributed-system characterization work, not against a clean release checkout.
The earlier fixes and tests are preserved and are not counted as cleanup.
No commits were created.

The cleanup removes 18 uncalled internal functions or methods, one unused
constant, two redundant fields, and three unnecessary adapter forwarding
methods. Five areas of duplicate implementation now share existing owners or
small helpers. No packages, dependencies, platform implementations, routes,
JSON fields, configuration keys, storage encodings, or generated assets were
removed or changed by this phase.

## Evidence and deletion criteria

The audit covered Go production and test code, command entry points, adapters,
HTTP handlers, dashboard source and generated-asset rules, build scripts,
workflows, configuration, and dependency manifests.

Evidence included:

- Repository-wide reference searches and a standard-library Go AST census of
  declarations, identifier occurrences, and identical function bodies. The
  census included platform-specific files and test fixtures; it did not rely
  only on the current platform's build graph.
- `go run golang.org/x/tools/cmd/deadcode@v0.52.0 -test ./...` for whole-program
  reachability from application and test entry points.
- The configured golangci-lint checks, including `unused`, and a supplementary
  `dupl` scan at an 80-token threshold. The initial duplicate scan reported 12
  reciprocal pairs. These were investigation candidates, not deletion proofs.
- Call-site inspection for interface dispatch, optional interfaces, JSON
  methods, reflection, templates, platform tags, runtime tool registration,
  subprocess fixtures, DOM handlers, and test exports.
- Focused package tests after each logical cleanup and final full validation.

An internal exported name was not assumed to be live merely because it was
exported, nor assumed dead merely because textual search found no direct call.
Before snapshots were retained outside the checkout to distinguish this phase
from existing uncommitted work.

## Removed code: before and after

### Uncalled functions and methods

Each item below had no remaining supported caller after tracing its references.
The package implementation, active entry points, and corresponding tests remain.

- [cluster/registry.go](../internal/cluster/registry.go):
  removed `Registry.MostCapableNode`, an unused alias for `Leader`.
  Callers use the retained leader-selection API.
- [consensus/node.go](../internal/consensus/node.go):
  removed `Node.WaitForLeader` and `Node.ClusterID`. Neither had callers.
  Consensus startup, election observation, and identity persistence remain.
- [consensus/tls_transport.go](../internal/consensus/tls_transport.go):
  removed `NewNetworkTransport`, an unused construction wrapper.
  The TLS stream layer and active Raft transport construction remain.
- [discovery/discovery.go](../internal/discovery/discovery.go):
  removed `Listener.FirstOrchestrator`, an unused polling alternative.
  Ranked discovery/election and readiness APIs remain.
- [logging/slog.go](../internal/logging/slog.go):
  removed the uncalled `Debugf` wrapper and unused `DefaultLevel` constant.
  Active structured logging and level configuration remain.
- [peeridentity/dualserver.go](../internal/peeridentity/dualserver.go):
  removed `ServeDual`, an unused background-context wrapper.
  Context-aware serving and the listener-based test seam remain.
- [scheduler/graph.go](../internal/scheduler/graph.go):
  removed `TaskGraph.TransitiveDependents` and its otherwise uncalled
  `Dependents` helper. Active dependency ordering is unchanged.
- [scheduler/agents.go](../internal/scheduler/agents.go):
  removed `UnregisterCustomAgentProfile`, which had no callers.
  Profile registration and lookup remain.
- [scheduler/factory.go](../internal/scheduler/factory.go):
  removed `SubAgentFactory.Get` and `List`. Returned handles are used directly;
  no caller used the factory as a handle registry.
- [deepseek/harness.go](../internal/deepseek/harness.go) and
  [deepseek/tool_registry.go](../internal/deepseek/tool_registry.go):
  removed `Harness.RegisterTool` and `ToolRegistry.Register`. The former was
  uncalled and was the latter's only caller. Typed/default registration and
  executable tool entry points remain.
- [nodeagent/engine_component.go](../internal/nodeagent/engine_component.go):
  removed the uncalled `Agent.refreshReportedModels` facade. The engine
  component's active refresh method and interface remain.
- [orchestrator/server.go](../internal/orchestrator/server.go):
  removed unused constructor `New`; configuration-aware constructors remain.
- [orchestrator/task_planning.go](../internal/orchestrator/task_planning.go):
  removed the uncalled `Server.planSubtasks` facade. The planner-owned method
  still handles actual planning.
- [version/version.go](../internal/version/version.go):
  removed unused `Number`. Version comparison and legacy numeric parsing remain.

### Redundant state

- [consensus/node.go](../internal/consensus/node.go): removed the `clusterID`
  field after removing its only reader. `LoadOrCreateIdentity` still executes:
  its persistent identity creation, validation, and errors are not discarded.
  Only its unused return value is ignored.
- [scheduler/factory.go](../internal/scheduler/factory.go): removed the `agents`
  map, its allocation, and write-only insertion after proving `Get` and `List`
  unreachable. The factory still returns handles and registers role profiles.
  The sequence mutex remains; its type is now `sync.Mutex` because there are
  no remaining read-lock operations. No new lock or hot-path allocation was added.

### Adapter forwarding bodies

Removed `LMStudio.ListModels`, `LlamaCPP.Name`, and `FastFlowLM.Name` from
their [engine adapters](../internal/engine/). Their embedded VLLM implementations
already provide the same methods and still satisfy the engine interfaces.
LMStudio's explicit backend name, llama.cpp capability discovery, and
FastFlowLM device behavior remain separate.

## Consolidated implementations

### Pairing PIN syntax

Before: configuration and node pairing maintained identical six-ASCII-digit
validators.

After: both use `config.ValidPairingPIN` in
[config.go](../internal/config/config.go). Configuration still decides separately
whether an empty value is allowed; expiration and reuse policy are unchanged.
`TestValidPairingPIN` covers accepted digits, leading zeroes, lengths,
whitespace, letters, and non-ASCII digits.

### Trust-pin updates

Before: `TrustPeer` and `TrustPeerDetails` duplicated validation and pin updates.

After: `TrustPeer` delegates to `TrustPeerDetails` in
[identity.go](../internal/peeridentity/identity.go). Existing metadata-preserving
updates, persistence rollback, and connection invalidation have one owner.
`TestTrustPeerRefreshPreservesDetails` checks both entry points, certificate
mismatch, successful replacement, persistence failure, and reopened durable state.

### Request identifiers

Before: the router duplicated random-byte and hexadecimal request-ID generation.

After: [router_handlers.go](../internal/orchestrator/router_handlers.go) calls
the existing `httpx.NewRequestID`; its duplicate helper and imports are gone.
No new ID format or error policy was introduced.

### Upstream HTTP status classification

Before: router and dispatch code had identical status-to-error classification.

After: both use `classifyUpstreamStatus` in
[dispatch_retry.go](../internal/orchestrator/dispatch_retry.go).
Existing classification tests exercise the shared implementation.
Retry budgets, timing, body limits, and streaming response-commit rules remain
owned by their respective callers.

### Recent-task cache reconstruction

Before: `Recent` and `PageRecent` each rebuilt and sorted the same cache.

After: both call `ensureRecentTasksLocked` in
[query.go](../internal/taskmgr/query.go) under their existing lock.
Updated-time descending ordering, descending ID tie-breaking, invalidation, and
defensive result cloning are unchanged. `TestRecentAndPageRecentShareCacheOrdering`
warms the cache through either API and checks ordering before and after mutation.
This is shared maintenance logic, not a claimed performance optimization.

### Compatibility stream response handling

The OpenAI SSE, Ollama NDJSON, and Anthropic SSE writers share
`compatStreamParser` for newline framing, `data:` extraction, and upstream
event decoding. They also embed `compatStreamResponse` for status handling,
header setup, upstream-error passthrough, and stream writes. Protocol headers
remain configured per writer: OpenAI buffers headers and sets keep-alive, while
Ollama and Anthropic expose `Flush` and write headers directly. Each writer
still owns its protocol envelopes and terminal frames. Characterization tests
cover mid-line and mid-UTF-8 chunk splits, empty chunks, an upstream error
followed by more output, and client disconnect propagation.

### Task-history transport

The node-agent and orchestrator share `tasksync.Transfer` for paginated
snapshot fetches, compressed page dispatch, and GET snapshot responses.
`SnapshotRequest` and `TaskSynchronization` provide common request state and
dispatch-failure completion behavior. The callers retain their own election or
coordinator checks, merge versus authoritative-replacement behavior, and
watermark advancement rules; the remote label also preserves their distinct
peer/node error prefixes. The orchestrator keeps its user-facing history-page
query path and page metrics in its handler.

### Stage readiness interface

The node-agent status and stage components share `stageReadinessProvider` for
the readiness method shape. Stage readiness still reports loaded stages that
are not unloading, while status readiness separately checks configured models
against ready runtime engine capabilities.

`BenchmarkCompatStreamWriters` ran with `-benchmem -count=10 -benchtime=200ms`
on Windows/amd64, Go 1.27.3. Benchstat reported allocations per stream of
OpenAI 87→86, Ollama 51→50, and Anthropic 113→112; bytes/op fell by 1.15%,
2.03%, and 0.70%, respectively. It found no statistically significant
time/op change for any writer.

### Memory-sync accounting wrappers

The node-agent and orchestrator now use `syncio.CountingReadCloser` and
`syncio.CountingResponseWriter` from one internal package. Characterization
tests first verified that both copies counted observed bytes, propagated each
write result, and retained the first write error.

`BenchmarkMemorySyncCountingIO` ran with `-benchmem -count=10 -benchtime=200ms`
on Windows/amd64, Go 1.27.3. Both reader and response-writer cases remained at
0 B/op and 0 allocs/op. Benchstat found no significant time/op change
(reader 2.881→2.894 ns/op, p=0.403; writer 2.120→2.127 ns/op, p=0.796).

### Managed engine start/restart handlers

Start and restart now use the same generic request helper for strict body
decoding, operation-error mapping, and status encoding. Their route-level
paired-orchestrator authentication remains in the existing middleware.
Characterization tests cover auth-before-decode, invalid-body responses, and
the not-found operation response for both routes.

`BenchmarkManagedEngineStartRestartHandlers` ran with
`-benchmem -count=10 -benchtime=200ms` on Windows/amd64, Go 1.27.3. Both
handlers remained at 2,551 B/op and 24 allocs/op. Benchstat found no
statistically significant time/op change (start 1.580→1.727 µs/op, p=0.315;
restart 1.679→1.807 µs/op, p=0.105). These control operations are not a hot
path, and the extraction adds no measured allocations.

### Duplication scan follow-up

The pinned `dupl` scan at threshold 80 found 27 clone groups before these
follow-ups and 25 after. The removed groups were the compatibility streaming
writer parser and managed start/restart handler sequence. The counting wrappers
were not counted at this threshold; their extraction was justified by the
identical implementations and characterization tests.

## Retained indirect uses and compatibility paths

- `OpenAICompatibleProvider.Model` in
  [provider.go](../internal/piagent/provider.go) remains despite the final
  whole-program scan reporting it unreachable from current roots.
  [agent_loop.go](../internal/piagent/agent_loop.go) explicitly checks the
  optional `interface{ Model() string }` to populate assistant metadata.
  Removing the concrete method would change supported provider behavior.
- Raft store methods such as `FirstIndex`, `StoreLog`, `SetUint64`, and
  `GetUint64` in [bolt_store.go](../internal/consensus/bolt_store.go) implement
  third-party interfaces. A lack of direct calls is not evidence of dead code.
- `TaskGraph.UnmarshalJSON` is invoked by `encoding/json`. JSON-tagged fields,
  reflection-based tool arguments, contract fixtures, and template inputs remain.
- The [consensus package](../internal/consensus/) is not the LAN-election startup
  implementation, but contains tested persistence and consensus functionality.
  Its apparent absence from LAN startup is not sufficient evidence for deletion.
- Legacy version parsing in [version.go](../internal/version/version.go)
  preserves comparisons with older version strings.
- Platform-specific files, unsupported-platform fallbacks, tray entry points,
  and subprocess test programs remain. Native and cross-platform paths were
  considered before removing declarations.
- Dashboard source uses ES modules bundled by esbuild into a classic browser
  script. The embed contains the page, hashed JS/CSS, and Brotli sidecars;
  stable `/app.js` and `/style.css` URLs resolve through the server, and gzip
  is generated and cached on demand. Generated files remain committed for
  `go:embed` and are checked for drift in CI.

## Duplication retained or deferred

### Different semantics: retain separate ownership

- [workpool](../internal/workpool/) already shares bounded dispatch/peer work.
  Worker execution semaphores, node dispatch gates, pipeline slots, and long-lived
  shard reservations enforce different lifetimes and external capacity rules.
  Pipeline reservations acquire global slots; shard reservations do not.
- [httpx](../internal/httpx/) already shares client and transport profiles.
  Bootstrap/pinned trust, download redirects, context-bounded streaming, and
  short health-check versus longer inference timeouts are intentional policies.
  Two one-line pinned failover client constructions do not justify another
  configurable abstraction.
- Domain categories and ordinary HTTP mapping already use
  [apperr](../internal/apperr/) and shared HTTP helpers. OpenAI, Ollama,
  Anthropic, and SSE error envelopes remain protocol-specific.
- `background.Wait` checks cancellation before and after timer completion;
  the orchestrator's `sleepWithContext` has different simultaneous-ready
  selection semantics. They were not substituted silently.
- OpenAI-compatible adapters already share VLLM protocol handling. llama.cpp
  `/props` enrichment, FastFlowLM XDNA2 fallback, and Ollama protocol handling
  remain backend-specific.
- CLI diagnostics clear the memory path before validation to avoid filesystem
  effects. Startup and print-config role/address/memory overlays differ.
  Shared flag-heavy configuration plumbing would obscure those differences.
- Node-peer and orchestrator task-sync callers retain different
  authority/merge policies and observable error prefixes around the shared
  `tasksync.Transfer`. Snapshot, incremental, and watermark sync paths also
  have distinct failure/advance rules.
- bbolt and in-memory adapters intentionally implement the same store contract
  separately. Legacy fixtures and common semantics tests protect parity.
- Shell and PowerShell scripts support native workflows; release paths also
  distinguish semantic versions from four-component numeric package versions.

### Similar code: defer low-value abstractions

These are not claimed to be semantically impossible to consolidate:

- Small session/shard bucket-enumeration and in-memory copy loops have different
  typed owners, buckets, and results. Generic storage plumbing is not warranted.
- Local and remote model handlers remain separate because their control flow
  differs. Node-local handlers in
  [api_handlers_models.go](../internal/nodeagent/api_handlers_models.go) refresh
  or rescan local engine inventory and apply enabled/default-model selection.
  Orchestrator handlers in
  [api_model_handlers.go](../internal/orchestrator/api_model_handlers.go)
  aggregate cluster models and ready shard models; handlers in
  [api_node_handlers.go](../internal/orchestrator/api_node_handlers.go) proxy a
  selected node's model state and preserve its response status/body. OpenAI and
  Ollama model endpoints also project that inventory into different wire
  shapes. These data sources, side effects, response contracts, and error paths
  are not identical, so a shared handler would not preserve equivalent flow.
- Prefill/decode dispatch and repeated narrow dependency-interface shapes
  remain separate where their ownership or lifecycle differs.
- Memory cache loading and uncached experience queries resemble one another,
  but have different ownership and query-limit behavior.

## Dependencies

[go.mod](../go.mod) and [go.sum](../go.sum) are unchanged.
`go mod tidy -diff` found no drift. All five direct dependencies remain justified:

- `getlantern/systray`: supported Windows tray integration.
- `hashicorp/raft`: consensus implementation and tests.
- `santhosh-tekuri/jsonschema/v6`: contract validation tests; test-only use
  does not make a module dependency redundant.
- `bbolt`: persistent stores.
- `x/sys`: platform/hardware integration.

The 17 explicitly indirect requirements remain transitively needed.
The dashboard's esbuild development dependency remains its build tool.
Analysis tools were invoked with pinned `go run ...@version` commands; no
analysis dependency was added to the project.

## Measured performance follow-up

The initial inventory identified allocation-heavy paths for measurement; later
work implemented and characterized focused changes without removing defensive
ownership copies or changing synchronization and scoring semantics. Full
methodology and raw comparisons are in
[performance evaluation](./performance-evaluation.md).

- The 100K memory-page transfer fell from **101,865 to 1,837 allocs/op
  (-98.20%)** and **500.5 to 354.7 MiB/op (-29.13%)**, with the serialized
  payload unchanged. `snapshotSince` allocations fell by **70.68–90.62%**
  across the measured watermark cases.
- Orchestrator `BuildSnapshot` fell from **591.2 to 514.8 KiB/op** and
  **1,624 to 619 allocs/op**; node-agent snapshot construction fell from
  **317.1 to 248.7 KiB/op**. The queued publisher request remains at
  **0 B/op and 0 allocs/op**.
- Scheduler assignment with 1,000 candidates fell from **452.8 to 363.7
  us/op**, **773.2 to 147.9 KiB/op**, and **26 to 24 allocs/op**, retaining
  deterministic scoring and eligibility rules.

The memory timing samples varied and included slower results after the
allocation change, so the recorded wins are allocation/byte reductions, not a
general latency or peak-memory claim. Remaining work should start with the
controlled-host timing follow-up in the performance evaluation; existing
copies still protect snapshot ownership and wire-frame isolation. Matched
binary-size measurements are recorded in the
[lean baseline](./lean-baseline.md) and show a 4.0–4.3% increase rather than
no regression.

## Verification

Focused package tests passed after each logical cleanup. Final evidence:

- `go build ./...`: passed.
- `go vet ./...`: passed.
- `go test -p=1 -count=1 -timeout=120s ./...`: passed on Windows, including
  discovery and process-level integration tests.
- `go test -race -count=1 ./...`: passed in WSL Linux with exit code 0.
  This is Linux race evidence, not a claim of native Windows race validation.
- `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run`:
  passed with zero issues using the repository configuration.
- `node --test web/app_test.js`: passed, 58 tests.
- `go mod tidy -diff`: passed with no manifest drift.
- `go generate ./contracts ./internal/scheduler`: passed with no fixture drift.
- `npm --prefix web run build` in WSL: passed and reproduced tracked assets.
- Linux amd64, Linux amd64 with the `ubuntu` tag, and Darwin arm64 cross-builds
  with CGO disabled passed before the final platform-neutral classifier/cache
  consolidation. The final native build and full Linux race suite cover those
  later changes; these are cross-build checks, not cross-platform runtime tests.
- `git -c core.safecrlf=false diff --check`: passed.

### Failures observed during validation

An initial native full run and one focused run timed out in managed
llama.cpp shard lifecycle testing. The pre-cleanup source overlay passed the
focused test; therefore this is not evidence that the failure reproduced on
the baseline. The current focused test subsequently passed twice, and the
final isolated full native suite passed. No cleanup change was made to mask
the timing-sensitive failure.

A prior Windows run reported a `TestListenerWaitReady` collision while UDP
port 7999 was already bound. The current test binds to `127.0.0.1:0` and
checks the assigned ephemeral port; production discovery still uses 7999. The
final native suite ran without simultaneous WSL network tests and passed. No
unrelated processes were terminated.

A previous WSL dashboard build reproduced the tracked assets. In the latest
validation, WSL could not use the shared Windows `@esbuild/win32-x64` package;
the native Windows build succeeded and reproduced `web/static` byte-for-byte.
No dependencies were reinstalled.

These observations remain operational/test-isolation follow-ups, not proven
production regressions or reasons to weaken tests.

### Upgrade/rejoin and final validation

The latest validation ran on Windows/amd64 with Go 1.27.3:

- `go build ./...` and `go vet ./...`: passed.
- `go test -p=1 -count=1 -timeout=180s ./...`: passed.
- `.\build\test-race.ps1 -GoTestArgs @('-p=1','-count=1','-timeout=180s','./...')`:
  passed.
- `go test -short -shuffle=on -count=1 -timeout=120s ./...`: passed.
- The restart-ticket and two-node upgrade/rejoin integration tests passed.
- `.\build\build.ps1` passed and produced version `0.1.1.17` for Windows
  amd64, Linux amd64, Linux arm64, and Ubuntu amd64. The Windows, Linux amd64,
  and Ubuntu executables reported the expected version; the arm64 binary was
  cross-compiled. UPX was unavailable, so the binaries are uncompressed.
- `go generate ./contracts ./internal/scheduler`: passed with no generated
  fixture drift.
- `npm --prefix web run build`: passed with byte-identical generated assets.
  The combined dashboard and workflow Node tests passed (84 tests);
  `npm --prefix web run typecheck` passed, and the npm audit found zero
  vulnerabilities.
- The pinned golangci-lint run reported zero issues; govulncheck found no
  vulnerabilities; actionlint passed.
- `python scripts/check_doc_links.py` checked 41 files successfully, and
  `git diff --check` passed.
- All 591 tracked and untracked Go files pass gofmt after normalizing Windows
  CRLF line endings. Four pre-existing formatting differences were normalized
  in [apperr.go](../internal/apperr/apperr.go),
  [dispatcher_execution.go](../internal/orchestrator/dispatcher_execution.go),
  [dispatcher_execution_test.go](../internal/orchestrator/dispatcher_execution_test.go),
  and [streaming.go](../internal/compat/openai.go) (since moved to
  `internal/compat/openai.go`); these edits are
  formatting-only.
- A native Windows `go mod tidy -diff` emitted a full `go.sum` diff with
  `core.autocrlf=true`; Git reports both `go.mod` and `go.sum` unchanged.

The matched release-binary size criterion is not met: the release-style builds
grew by 4.09% on Linux and 4.33% on Windows. The sizes and methodology are
recorded in the [lean baseline](./lean-baseline.md).

## Phase 2 semantic consolidation

Baseline: the working tree on `main` at `3762995` **with** the earlier
scheduling and Phase 1 changes, before changing Phase 2 production code.
Comparing directly to the commit would also count that earlier work.
Phase 2 touched 56 production Go paths (including replacements), 18 Go test
paths and seven documentation paths. No component gained a new worker loop,
cache, module dependency or public protocol.

### Before and after

- **Size:** 61 production directories on both sides. Go files 377 to 378;
  physical lines 87,590 to 86,962 (-628); non-comment token lines 77,904
  to 77,295 (-609). Function declarations with bodies 3,442 to 3,413.
- **Duplication:** `dupl` production groups 23 to 10; whole-tree groups
  including tests 45 to 32. Independently, exact body groups 23 to 10.
  These measures overlap; do not sum them.
- **Dependencies:** 1,014 to 1,012 unique directory/import pairs. Internal
  pairs **increased** from 236 to 237: the orchestrator now uses `memorysync`
  directly instead of maintaining a second wire implementation. Repeated
  standard-library imports fell by three net. The 55 repository packages
  reachable from the Windows `cmd/maistr0` build were identical. All nine
  direct modules remain required, including `testify` and `jsonschema` in
  tests. No change to the module files.
- **Interfaces:** 131 to 126 explicit expressions and 399 to 366 member
  entries. Named interfaces rose from 84 to 85: the worker link names
  its trust and state contracts once for the field and constructor, and
  the coordinator reuses `tasksync.Client` rather than redeclaring it.
- **Cyclomatic complexity:** aggregate 18,963 to 18,713 (-250); maximum
  99 to 99. Removing repeated branches did not simplify the largest function.
- **Allocations:** two-node pipeline and shard reservations each went from
  11 to 8 allocations/op. The [paired runs and profiles](./performance-evaluation.md#phase-2-reservation-and-sync-comparison)
  do not establish lower sync latency or retained heap.
- **Statement coverage:** 27,420/40,639 (67.472%) to 27,384/40,316
  (67.923%, +0.451 percentage points). The denominator shrank by 323;
  the number of covered statements also fell by 36. A repeat of the
  refactored tree before test-only close cleanup covered 27,382 statements.
  These are matched subset measurements, not full repository coverage.

The same Go AST/token survey covered `cmd`, `internal` and `web`, all OS
variants, excluding generated Go, tests, `testdata`, `testutil`, vendored
code and `node_modules`. It normalized CRLF, counted lines containing
non-comment tokens, and grouped complete bodies with at least 35 tokens
ignoring whitespace, comments and semicolons but retaining names and literals.
Complexity starts at one per function declaration and adds `if`, `for`,
`range`, `&&`, `||` and each non-default switch/select clause, including
decisions in nested literals. `go run github.com/mibk/dupl@v1.1.0 -files
-threshold 80` read the same file list; `-threshold 80 .` included tests.
`go list -deps ./cmd/maistr0` supplied the native package comparison.

### What moved and what stayed local

- **Admission:** pipeline and persistent shard reservations duplicated
  validation, capacity probes, ordered locking, rollback and release.
  The [dispatch gate](../internal/orchestrator/multi_node_capacity.go)
  implements the existing pipeline port directly. Minimum membership,
  errors and global slot lifetimes remain distinct. [Tests](../internal/orchestrator/pipeline_capacity_test.go)
  check the caller's slice, duplicates, stale targets, first blocked gate,
  all-or-none acquisition and repeated release.
- **Sync:** the coordinator and worker both selected pages and encoded the
  same response. [One transport](../internal/memorysync/snapshot.go) owns
  that work and the task/memory GET header grammar. The coordinator uses its
  store directly, not the task recovery component. [Continuation tests](../internal/memorysync/transport_test.go)
  append between pages and check the pinned upper bound; endpoint tests cover
  authorization order, error prefixes, 413, empty continuation, absent stores,
  metrics and no watermarks on read failure. Task push preparation, GET
  selection and merge authority remain distinct.
- **Persistence:** [bbolt](../internal/memory/boltstore_records.go) shares
  copying before batch writes, deletion and enumeration inside a read
  transaction. [In-memory](../internal/memory/inmemory_records.go) enumerates
  under the read lock. [Six cases](../internal/memory/memory_test.go) cover
  sessions, shard groups and intents on both adapters: input and output
  ownership, key order, deletion and the existing nil/empty distinction.
  Validation, keys and buckets stay with the record type.
- **Worker:** the link no longer carries two state references or a model
  provider. Prefill/decode share the [request lifecycle](../internal/nodeagent/stage_component.go),
  not the engine operation. Existing stage tests cover busy-step cancellation,
  idle expiry and close. The new [dialogue probe](../internal/nodeagent/dialogue_overlap_test.go)
  failed before the fix with `model discovery called while holding dialogue state`.
  Explicit and implicit creation now resolve defaults outside the lock. A
  competing create wins over an unpublished fallback.
- **Admission versus identity:** [peer identity](../internal/peeridentity/identity.go)
  validates the common HTTPS origin shape for trust, rejoin, pairing,
  control, membership and peer upgrades. Optionality, trimming, size limits,
  pinned transport and caller errors remain local. Lifecycle and settings
  reuse the TLS coordinator check without replacing loopback enforcement.
  [Caller tests](../internal/nodeagent/authority_characterization_test.go)
  distinguish the current coordinator from other paired or unknown callers.
  Configuration and the supervisor share the existing DNS-free loopback
  predicate; relay and configuration tests cover bind restrictions.
- **Backends:** `agent` owns [CLI IDs and events](../internal/agent/cli_session.go),
  [mapping paths](../internal/agent/session_mapping.go) and explicit
  [session copy contracts](../internal/agent/message_clone.go).
  `execution` owns resolved-directory checks. Tests cover non-v4 native
  IDs, stream cancellation, terminal metadata, mapping names and errors,
  workspace boundaries, absent memory and nested tool state. Backend locks,
  persistence, native identifiers and deep-copy differences remain local.
- **Platform:** Linux and Darwin use the same [replacement lock](../internal/selfupdate/replacement_lock_unix.go).
  The serialization test ran on Linux and Windows; Darwin was cross-compiled
  only. Process-tree shutdown remains platform- and owner-specific.

`go run golang.org/x/tools/cmd/deadcode@v0.52.0 -test ./...` reported
four candidates before and one after. Reference and dispatch checks found
no production use of `orchestratorLink.setLocalOrchestratorID` or the two
context-free `Server.callNodeGenerate*` forwards. Removed the setter and
unneeded client overloads; the direct test now exercises the context-aware
path. Retained Pi's optional `Model` method and the update helper invoked
from `testdata` (see [indirect uses](#retained-indirect-uses-and-compatibility-paths)).

The ten remaining structural groups are four backend state/interrupt
sequences, three signing/CLI sequences, one cache-versus-query loop, one
local/remote model route pair and one ranking pair. Sharing them would
require passing locks or persistence policy, obscuring distinct formats,
or parameterizing short handlers. Pipeline ranking prefers layer count
then score; NPU placement prefers free bytes then node and device. No common
ranking rule follows from similar sort syntax. Similarly, engine-specific
readiness, supervisor restart backoff, ambiguous inference retry safety,
and Pi/DeepSeek event metadata are not interchangeable. Keep the existing
HTTP profiles, error mapping and bounded workpool. Reusing memory fetch
buffers was [previously rejected](./performance-evaluation.md#memory-snapshot-receiver-assembly-2026-12-18):
less allocation left more live memory without a convincing timing gain.

### Phase 2 qualification

Go 1.27.5, `GOFLAGS=-buildvcs=false`, uncached runs. Full suites were run
separately to avoid competing process-readiness tests.

- `go build ./...`, `go vet ./...` and `go mod tidy -diff` passed.
  `go test -p=2 -count=1 -timeout=600s ./...` and
  `.\build\test-race.ps1 -p=2 -count=1 -timeout=600s .\...` passed 59
  packages each. Linux WSL `go test -race -count=1 -timeout=600s ./...`
  passed 57. No race reports. All 50 named [Phase 1 cases](./distributed-guarantees.md#failure-mode-test-matrix)
  also passed in a separate selection.
- `go test -p=2 -count=1 -timeout=600s -covermode=atomic -coverprofile=<output> <packages>`
  used the same 65 packages (58 tested) on both sides. Six
  `internal/agent/execution` subprocess tests failed only when instrumented
  on Windows, both before and after. This package alone was excluded
  from the matched profiles, **not** the ordinary or race tests. Count
  each profile block's statements once when its execution count is positive.
- `go generate ./contracts ./internal/scheduler` left all 68 fixtures
  byte-identical. `go test -count=1 ./contracts ./internal/scheduler`
  passed. `node --test web/app_test.js` passed all 98 tests.
- `golangci-lint` v2.15.0 initially identified four unchecked read-side
  closes in authority test fixtures. They now use `closeutil.Discard`;
  `run --timeout=5m` reported zero issues for Windows, Linux and Darwin.
  LF-normalized `gofmt -l` passed for 711 Go files.
