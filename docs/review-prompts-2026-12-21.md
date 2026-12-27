# Review prompt series — 2026-12-21

Self-contained prompt pack derived from the December 2026 audit
(`docs/audit-2026-12.md`, `docs/technical-debt-register.md`,
`docs/performance-opportunities.md`, `docs/dry-opportunities.md`) plus one
new finding from the 2026-12-21 whole-repository review: the Phase 9
hardware-qualification code shipped without callers or tests.

**Review baseline:** `f17e72b` (2026-12-21), release 0.1.1.28, clean
working tree. Verified this session: `go build ./...`, `go vet ./...`,
`go test -count=1 ./...` (exit 0, 67 packages), `node --test
web/app_test.js` (98/98), doc-link check clean. Build requires
`GOFLAGS=-buildvcs=false` on this Windows host.

**Ground rules (apply to every prompt):**

- Read `AGENTS.md`, `CONTRIBUTING.md`, the named paths, and their current
  callers/tests before editing. Check for intervening fixes; if the issue no
  longer reproduces, report the evidence instead of changing code.
- Prefer small, behavior-preserving changes. Preserve API and storage
  formats, authority checks, lock order, and cancellation. No new
  dependencies, no broad rewrites, never update a golden merely to make a
  failing test pass.
- Update `docs/` and `changelog.md` for user-visible changes; update
  `contracts/` with tests for wire-format changes.
- Run the relevant checks after each prompt: `go build ./...`,
  `go vet ./...`, `go test ./...`, `node --test web/app_test.js`, and
  `python scripts/check_doc_links.py` when docs change. Run
  `go test -race` for concurrency changes.
- One prompt per session. Stop for review after implementing; do not commit
  or push unless directed.

**Strengths that must not regress:** shared sync infrastructure
(`syncpage.Pager`, `tasksync.Transfer`, `memorysync.Exchange`), the
orchestrator decomposition into `internal/{router,pipeline,quorum,
provisioning,compat,harnessmgr,election,shardgroup}`, the contract-drift
CI gate, fuzz targets, and the benchmark-gate policy.

---

## P26 — Fix the dispatch benchmark fixture (TD-7 / PERF-20) — DONE 2026-12-22

Implemented and verified: failure reproduced first, `LocalOnly: true` added
to the fixture model, both dispatch benchmarks pass
(`BenchmarkDispatchWithContextSimulated` ~319 µs/op,
`BenchmarkDispatchExecuteSubtaskSimulated` ~287 µs/op at benchtime=10x),
full `go test ./internal/orchestrator` green. Uncommitted per the pack
rules; awaiting review.

**Scope:** `internal/orchestrator/performance_benchmark_test.go`.

**Finding:** `BenchmarkDispatchWithContextSimulated` fails every run with
"assigned model is not a local inference endpoint". Root cause verified at
`f17e72b`: `newPerformanceOrchestrator` (around line 152–161) registers the
simulated node with `Models: []engine.Model{{Name: benchmarkModel, ...}}`
but never sets `LocalOnly`, while `dispatcher_execution.go` (around line
325) requires `model.LocalOnly && node.EngineReady(model.Engine)` for local
task assignment. This is a test-fixture bug, not a production defect.

**Change:** Set `LocalOnly: true` on the benchmark fixture's simulated
`engine.Model`. Test-only; no production code changes.

**Acceptance criteria:**

- `go test ./internal/orchestrator -run
  'BenchmarkDispatch(WithContext|ExecuteSubtask)Simulated' -bench .
  -benchtime=10x` passes both dispatch benchmarks.
- Full `go test ./internal/orchestrator` still green; no other benchmark
  behavior changes.
- Note the before/after benchmark numbers in the session report.

## P27 — Wire and test the Phase 9 qualification code — DONE 2026-12-22

Implemented and verified: qualification wired into `cmd/maistr0-bench`
behind `-qualify` (hardware sampler active during the run; artifacts
written next to `-output`); `-baseline` requires `-qualify` and failing
thresholds fail the run; default path unchanged. Added
`internal/benchrun/qualification_test.go` (10 tests, race-clean) exercising
all writers/readers, matrix status, comparative percentages, threshold
violations and floors, sampler lifecycle, and HTML verdicts. Two production
bugs found and fixed by the new tests: `GenerateComparativeAnalysis`
panicked on nil `MeanMS`; `EvaluateRegressionThresholds` compared a
nanosecond floor against millisecond values (unit mismatch, violations
could never fire). Dry local run against a stub server produced all five
artifacts; `-h` documents the flags. Uncommitted per the pack rules;
awaiting review.

**Scope:** `internal/benchrun/qualification.go`, `internal/benchrun/profiles.go`,
`cmd/maistr0-bench/main.go`, possibly `.github/workflows/benchmarks.yml`.

**Finding (new this review):** the 2026-12-21 Phase 9 commit added ~1,047
lines — `HardwareSampler`, `GenerateComparativeAnalysis`,
`WriteQualificationReport`/`ReadQualificationReport`,
`WriteComparativeReport`, `WriteHardwareSamples`,
`WriteRegressionThresholds`, `GenerateHTMLReport`/`WriteHTMLReport` — with
**no callers** outside the package (`cmd/maistr0-bench/main.go` only calls
`benchrun.Run`) and **no tests** (only `run.go` is covered by
`run_test.go`). As committed this is unverified scaffolding.

**Change:**

1. Add unit tests for the qualification/report writers in
   `internal/benchrun` (round-trip `WriteQualificationReport` →
   `ReadQualificationReport`, comparative-analysis thresholds, HTML report
   contains the regression-threshold verdicts, hardware sampler start/stop
   lifecycle).
2. Wire the qualification flow into `cmd/maistr0-bench` behind a flag (e.g.
   `--qualify`): after a run, sample hardware, build the comparative
   analysis, apply regression thresholds, and write the JSON + HTML
   deliverables described in `docs/hardware-qualification-programme.md`.
3. Keep the default (non-qualify) path behavior unchanged.

**Acceptance criteria:**

- `go test ./internal/benchrun ./cmd/maistr0-bench` green, with the new
  writers actually exercised.
- `cmd/maistr0-bench --help` documents the new flag; a dry local run
  produces a qualification report file.
- Update `docs/hardware-qualification-programme.md` deliverables section to
  match the wired entry point. Doc-link check passes.

## P28 — Ignored-error audit (TD-1) — DONE 2026-12-23

**Scope:** the 389 `_ =` sites in production (non-test) Go files,
concentrated in `internal/orchestrator` (11 files),
`internal/nodeagent/supervisor` (9), and ~5–6 each in `internal/selfupdate`,
`internal/memory`, `internal/taskmgr`, `internal/nodeagent`.

**Change:** Classify each site as deliberate deferred-close vs genuine
silent error. Where an error could hide a real failure, add explicit
handling or a rationale comment. Do not add a new lint rule unless the
classification pass identifies a real gap the existing config misses.

**Acceptance criteria:**

- Every package touched keeps its test suite green; new unit tests cover any
  newly-handled error path.
- The session report counts sites by classification and lists every site
  changed, grouped by package.
- Effort estimate ~2 days; treat as a per-package sequence of small commits
  within this one prompt if needed.

## P29 — Extract the shared backend-registration cleanup (DRY-R1) — DONE 2026-12-26

Implemented and verified: the repeated optional-backend cleanup loop in
`NewWithConfig` (five configure-failure blocks plus the startup-failure
block) is extracted into one `closeOptionalBackends` helper. `server.go`
shrinks by 13 net lines (36 removed, 23 added). Per-backend capability and
execution-profile differences stay local. Failure-path error text is
byte-identical (same `errors.Join` composition and per-context wording);
full orchestrator suite green with the existing registration tests passing
unchanged.

**Scope:** `internal/orchestrator/server.go` `NewWithConfig`.

**Finding:** six near-identical ~30-line blocks (claudecode, codexcli,
opencode, geminicli, openhands, hermes) repeat the same error-cleanup loop
over already-registered optional backends (~150 lines of duplication).

**Change:** Extract only the identical cleanup loop into one small helper.
Keep per-backend capability/env differences local. Do **not** introduce a
generic backend-registration abstraction.

**Acceptance criteria:**

- Full orchestrator suite green; net line reduction in `server.go`.
- Behavior identical on failure paths: existing backend-registration tests
  pass unchanged.

## P30 — Profile the router streaming hot path (PERF-3) — DONE 2026-12-26

Measurement-only, no fix applied. CPU profile: ~28% cgo netpoll I/O,
~22% scheduler parking, router code <6% of samples — no CPU hotspot.
Block profile: the only recurring contention is the cluster registry's
single RWMutex (`IncrementLoad` 6.9%, `cachedNodeStatuses` 5.6% of
accumulated blocking), small relative to the I/O-bound batch wall clock.
Allocations ~3.4 MB per 100-stream batch, stream buffers already pooled.
Decision and full evidence recorded in
[performance-evaluation.md](./performance-evaluation.md#router-streaming-hot-path-profile-2026-12-26).

**Scope:** `internal/orchestrator` router streaming; measurement-only
first, fix only if the profile identifies a clear bottleneck.

**Finding:** `BenchmarkTransparentRouterStreamingConcurrent100` ~3.64 ms/op
median (100 concurrent streams); `handleRouterRequest` is the top
cyclomatic-complexity function (gocyclo 105).

**Change:** Profile under CPU profiling (and `-race` where feasible) to
determine whether the cost is lock contention in shared router state or
per-stream allocation. If a fix is warranted, reduce shared mutable state
via immutable snapshot ownership per the repo's engineering directives.

**Acceptance criteria:**

- Session report contains the measured profile and the decision with
  evidence; no optimization without a demonstrated bottleneck.
- If fixed: benchmark-gate policy numbers improve or hold, race detector
  clean, streaming integration tests green.

## P31 — Group the orchestrator Server struct fields (TD-5 / DRY-R6) — DONE 2026-12-26

Implemented and verified: the 37 flat `Server` fields are grouped into five
embedded ownership sub-structs (`clusterState`, `routingState`, `identityState`,
`stateStores`, `syncState`) in `internal/orchestrator/server.go`. Pure
refactor — no exported API change (all fields unexported), no behavior change.
Go's embedded-field promotion keeps every existing `s.field` access and every
composite literal compiling unchanged (verified with a minimal Go 1.27.5 probe
that promoted field names work in keyed literals), so no call sites or test
literals were touched. Gates: `gofmt -l` clean on the changed file,
`go build ./...`, `go vet ./...`, full `go test -count=1 ./...` exit 0,
`go test ./internal/orchestrator` green (100.5s), contract fixture diff clean.
Uncommitted per the pack rules; awaiting review.

**Scope:** `internal/orchestrator` `Server` struct (~40 fields).

**Change:** Group related fields into named sub-structs (e.g. sync,
routing, lifecycle) to clarify ownership. Pure refactor; behavior
unchanged. Medium risk — one sub-struct group per commit.

**Acceptance criteria:**

- Full orchestrator suite + benchmark gate show no allocation or timing
  regression beyond gate noise tolerance.
- Field count on the flat `Server` struct measurably reduced; no exported
  API change.

## P32 — Repository housekeeping — DONE 2026-12-26

Disposition:

1. `agents/codebase-refactoring-improvements`: verified fully merged into
   `main` (PR #8, merged 2026-12-19). Local + remote branches deleted.
2. `dependabot/github_actions/actions-7e289de391` (PR #5): zero diff against
   `main`, PR already merged. Stale remote branch deleted.
3. `verify/benchmark-go1275-9007c3e3`: remote branch already deleted upstream
   (pruned during this session's fetch). Obsolete — 29 commits behind main,
   Darwin process-tree work superseded.
4. `perf-stability` and `stream-failure-terminators` local branches were left
   untouched (out of P32 scope; both unmerged).
5. PR #7 (`actions-301d9de95a`, action pin bumps): rebased onto current main
   (`fba5dbf`, clean rebase) and force-pushed to the remote branch with owner
   approval; CI re-ran green (ubuntu + fuzz smoke + shared quality checks
   passed, macOS/Windows pending). Pin bumps are valid, same major versions.
   Local working-tree duplicate of the pin edit was reverted.
6. Untracked gitignored binaries `maistr0` / `maistr0.exe` (46 MB total)
   deleted from the repo root (owner approved).
7. Stale `wt_head` worktree removed: its directory was gone but metadata
   remained (malformed `gitdir` path `C:/c/Users/...` blocked `git worktree
   prune`); `.git/worktrees/wt_head` deleted manually. Its tip `280f0b9` was
   already an ancestor of `origin/main`. `git worktree list` is now clean.

**Scope:** branch hygiene and workspace noise.

**Change:**

1. Delete `agents/codebase-refactoring-improvements` (local + remote):
   verified fully merged into `main`.
2. Review the three `dependabot/github_actions/*` branches (action pinning
   updates, ~11 lines each, unmerged since Oct–Dec); merge the still-valid
   ones or close them with a comment.
3. Review `verify/benchmark-go1275-9007c3e3` (29 commits behind main,
   Darwin process-tree changes); merge if still needed, otherwise close.
4. Remove the untracked 36 MB `maistr0` / `maistr0.exe` binaries from the
   working tree (gitignored; keep only if actively needed for local runs).

**Acceptance criteria:**

- `git branch -a` shows no stale merged branches; every removed branch's
  disposition is recorded in the session report.
- No tracked-file changes unless a dependabot update was merged.

---

## Sequencing rationale

Lowest-risk first: P26 (one-line test fix) → P27 (additive tests/wiring) →
P28 (audit, low runtime risk) → P29 (small extraction) → P30 (measure
before fixing) → P31 (medium-risk refactor, only after P30 data exists) →
P32 (hygiene, can run any time but kept last to avoid interleaving with
code changes).