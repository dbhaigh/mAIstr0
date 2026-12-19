# Improvement prompt series — refreshed 2026-12-18

This self-contained prompt pack is maintained against the current repository.
The original review snapshot from 2026-12-11 is retained below for history;
its completion claims and measurements are superseded by this refresh.

**Review baseline:** `e4b5392` (2026-12-18), release 0.1.1.27.
The [0.1.1.28 changelog](../changelog.md#01128-2026-12-19) covers the resulting fixes.

## Completed prompts P19 to P25

This pass covered task history, paged synchronization and dashboard refreshes,
not the entire product. After the earlier P11 and P15 work recorded below,
P19–P24 were implemented in order. P25 was measurement-only.

- **P19:** `PageRecent` keeps the cache protected from validation or rebuild
  through page selection. The concurrent test checks 2,000 reads of one
  permanent task; the focused suite passed 20 repetitions.
- **P20:** Task and memory pulls reject stalled or regressing cursors and
  changed bounds. A bad second page stops the pull without importing
  partial tasks or updating peer watermarks.
- **P21:** Paged tasks use the configured budget up to 64 MiB. Handler tests
  traverse three tasks exactly once at 8,192 and 4,096 bytes and verify
  HTTP 413 for a single task that cannot fit.
- **P22–P23:** The Tasks panel reconciles loaded pages and a bounded live
  window by ID, ignores older updates, and distinguishes request failures
  from empty results. Retrying a continuation preserves the cursor.
- **P24:** Memory sections render and retry independently. Deferred-response
  tests cover stale successes and errors, search resets and pagination.
- **P25:** [Receiver measurements](./performance-evaluation.md#memory-snapshot-receiver-assembly-2026-12-18)
  found fewer allocated bytes but more retained heap and no demonstrated
  latency gain. The slice-reuse overlay was discarded.

The observations below come from temporary Go test overlays with synthetic
data and Node VM probes of the dashboard source, not a live cluster. The
existing task-manager, memory-sync, shared pager, two history handler tests
and 89 dashboard tests passed at the review revision. These probes describe
specific cases, not production failure rates.

The original prompts below are an audit trail, not an outstanding queue.
Use their reproducers and acceptance criteria when investigating a regression.

### Execution rules for P19 to P25

- Read `AGENTS.md`, `CONTRIBUTING.md`, the named paths and their current
  callers/tests. Check for intervening fixes. For P19–P24 reproduce first,
  add a focused failing regression test, then make the smallest correction.
  If the case no longer reproduces, report the evidence instead of refactoring.
- Preserve API and storage formats, compatibility paths, authority checks,
  lock order and cancellation. No new dependencies, broad rewrites, raw
  content in diagnostics, or changes to goldens or gate baselines. Update
  relevant docs and `changelog.md` for user-visible changes.
- Run focused checks first. For dashboard changes run `npm --prefix web run
  typecheck` and `npm --prefix web run build`; regenerate rather than hand-edit
  the embedded assets. For implementation changes run `go build ./...`,
  `go vet ./...`, `go test ./...`, `node --test web/app_test.js`, and the
  documented race checks for concurrency changes. Report the reproducer,
  changed files, before/after behavior, exact results, skipped checks and
  remaining risks. Stop for review; do not commit or push.

### P19. Keep task-history reads consistent during writes

**Observed:** With one permanent task, a writer changing its timestamp and
invalidating the cache under the manager lock, 239 of 10,000 unfiltered
first-page reads returned zero items in one run. This is a gap between lock
acquisitions, not evidence of an unsynchronized memory access.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> Fix `Manager.PageRecent` in `internal/taskmgr/paging.go`. It releases the
> lock after checking or rebuilding the cache and reacquires it to iterate.
> `invalidateRecentTasksLocked` in `model.go` can clear the slice in between.
> Compare `Recent` in `query.go`. Ensure the cache is valid under the same
> lock that protects its use, including the rebuild path. Keep the shared
> read fast path; do not clone all history, upgrade a held read lock, or
> return mutable task pointers. Extend `recent_cache_test.go` or `paging_test.go`
> with a bounded concurrent reader/writer case using one always-present
> matching task. Join the writer, avoid sleeps, exercise warm and invalidated
> states, and assert every first page contains that task. Preserve timestamp
> and ID ordering, filters, byte limits, cursors and clone isolation. Run
> `go test -count=20 ./internal/taskmgr -run 'Recent|PageRecent'` and the
> orchestrator history handler tests. A clean race detector alone is not proof.

### P20. Require forward progress and a fixed snapshot during sync

**Observed:** In three-response memory pulls a repeated continuation cursor
was accepted and a changed upper watermark of 4 replaced the initial 3.
Both returned success. The [sync protocol](./memory-sync.md) specifies a
fixed upper watermark; the test did not demonstrate lost production records.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> In `internal/memorysync/exchange.go`, make `Exchange.FetchPages` enforce the
> documented fixed upper watermark and forward progress for both task and
> memory pulls. Trace `syncpage.fill`, the bbolt pager, both `Transfer.Fetch`
> adapters and the memory body's final-watermark fallback before editing.
> Compare per-origin positions, not encoded strings. A continuation must
> advance at least one position without losing prior progress. Distinguish
> the initial request's peer watermarks from its page cursor. Reject a
> repeated or regressing cursor or conflicting upper bound before merging
> that page or requesting another. Do not let a conflicting terminal body
> silently override the pinned upper bound. Preserve legitimate mixed-version
> fallbacks, legacy numbering, empty v3 responses, compression, byte/status
> accounting and cancellation. Use finite fake responses in
> `internal/memorysync/transport_test.go` and a task adapter or caller test.
> Assert a bad second page stops at two requests, returns an attributed error
> without record content, and cannot advance persisted peer watermarks.
> Include a successful multi-origin transition and a valid final page.
> Run `go test ./internal/memorysync ./internal/tasksync ./internal/memory ./internal/orchestrator ./internal/nodeagent`.

### P21. Size task pages against the response budget

**Observed:** With three tasks containing 3,000-character descriptions,
`GET /api/tasks?page_size=3` returned 200 (10,860 bytes) at the default
limit but 413 at 8,192 bytes. A one-task page including its cursor fit
(3,880 bytes). The handler selects items against 64 MiB even when the writer
enforces a smaller configured limit.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> Fix only the paged task-list branch in `internal/orchestrator/api_task_handlers.go`.
> Trace `PageRecent`, `historyPagePayloadLimit`, `writeHistoryPage` and the
> analogous memory handlers. Use a consistent effective budget for selection
> and final encoding, respecting the configured response limit and the
> documented 64 MiB ceiling. Account for the cursor/envelope; do not raise the
> configured cap or bypass the final encoded-size check. In
> `history_paging_test.go`, use `httptest` with an 8,192-byte limit and three
> individually fitting tasks that exceed it together. Request three, follow
> each cursor and assert HTTP 200, each complete body within budget, every ID
> exactly once in order and no terminal cursor. Also cover one oversized task
> (413), default sizing, filter-bound cursors, legacy arrays and sync-header
> requests. Do not change replication limits or invent new response fields.
> Run `go test ./internal/orchestrator ./internal/taskmgr ./contracts`.

### P22. Show newly arrived tasks without reverting newer results

**Observed:** After loading an empty history, merging live task A left the
list empty. With A already loaded, merging B and completed A omitted B.
An older running A then replaced completed A. The server's live snapshot
contains only the most recent 50 tasks, not the entire filtered history.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> Trace `internal/orchestrator/server_snapshot.go`, `web/src/app.ts`
> (`applySnapshot`, `mergeLiveTaskHistory`, refresh and load-more), and
> `web/src/components/task-list.js`. Make the open Tasks panel reflect new
> matching tasks even after an empty first page. Reconcile updates by ID
> without allowing an older snapshot or delayed page to overwrite a newer
> task. Preserve already loaded older pages, active filters, deduplication,
> ordering and the server-issued continuation. Absence from a 50-task
> snapshot is not deletion. Avoid unlimited history growth or a new fetch
> for every event. In `web/app_test.js` drive the real snapshot-to-render
> path with empty-to-first, new plus updated, newer-then-older, a status
> filter transition, and a delayed page overlapping live updates. Assert
> visible rows and successful continuation, not just the backing array.

### P23. Distinguish a task-history error from an empty list

**Observed:** Rejecting the first history fetch logged `task history refresh
failed` but rendered **No tasks submitted yet.** The reset clears rows before
fetching and the `finally` block renders them as an ordinary empty result.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> In `web/src/app.ts` and `web/src/components/task-list.js`, represent failed
> history requests separately from successful empty results. Keep state and
> types consistent in `web/src/shared/state.js` and `web/src/shared/types.ts`.
> Show an accessible, non-sensitive failure message and a way to retry. Do
> not present another filter's rows as current. A failed load-more must keep
> existing rows and its retry cursor. A stale rejection must not clear the
> current loading state or overwrite a newer success. Extend `web/app_test.js`
> to check first-load failure, successful empty and filtered-empty results,
> load-more failure followed by retry, and out-of-order completion. Verify
> the rendered text, busy state and retry URL; do not change task submission
> or the HTTP contract.

### P24. Prevent stale or partial memory refreshes from hiding valid data

**Observed:** Delaying the first insights response until the second refresh
finished caused the first refresh to repaint older insights and facts.
Separately, when only insights failed, new facts reached state but were
never rendered. Individual page generations do not guard the outer render.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> Fix refresh ownership in `web/src/views/memory.js`. Trace `refreshMemory`,
> `fetchMemoryHistoryPage`, `loadMoreMemoryHistory` and the debounced search.
> Ensure only the current refresh can publish results or errors, including
> insights. Let successful sections render if a sibling fails; replace each
> failed section's skeleton with an accessible error and retry path. Preserve
> per-list cursors, deduplication, search parameters and legacy arrays. Use
> deferred promises in `web/app_test.js`, not timers: finish refresh B before
> A's insights resolve, reject a stale request, fail only insights, then fail
> only experiences. Assert current DOM content, loading flags, and working
> pagination for the successful lists. Verify a retry clears the error.

### P25. Measure the cost of assembling received memory snapshots

**Hypothesis only:** `memorysync.Transfer.Fetch` accumulates four record
slices and then appends them into a second snapshot. The existing
`BenchmarkMemoryHistoryPageTransfer` measures page generation and encoding,
not this receiver. P18's rejected encoding prototype is unrelated.

> Follow "Execution rules for P19 to P25" in `docs/improvement-prompts-2026-12.md`.
> This is a measurement-only task. In `internal/memorysync` benchmark the
> actual `Transfer.Fetch` path with deterministic 10K and 100K mixed-record
> snapshots split into 1 MiB pages. Prepare fixtures outside the timer;
> provide fresh response bodies and bounded request tracking per iteration.
> Verify record order/counts, final watermarks, status and byte accounting.
> Profile allocations to separate JSON decoding, accumulation and the final
> slice copies in `transport.go`. Compare against a temporary variant that
> reuses the accumulated slices only if ownership permits it. Check empty
> results still encode arrays rather than null, including a v3 204. Report
> matched repeated samples with benchstat, allocations and peak live memory;
> distinguish in-process measurements from network latency. Discard the
> experimental production change. Recommend a separate implementation only
> if parity holds and the comparison shows a material benefit. Do not change
> the benchmark gate or its baseline.

## Current review and prompt status

The review confirms that the main structural and performance phases from the
December 11 pack have since landed. P0–P10 are complete: startup composition
and precedence tests, fuzz smoke coverage, restricted-environment subprocess
flags, dangerous-path tests, orchestrator subsystem moves, shared paging and
transport primitives, the DeepSeek boundary, memory-sync optimization, and
the expanded benchmark gate. Do not rerun those prompts as new work.

The earlier claim of triplicated paging code is now stale. `internal/syncpage`
owns the common cursor/page algorithm; task and memory stores adapt their record
types, and `internal/memorysync.Exchange` is shared by task and memory
transports. The DeepSeek adapter package has also been removed after its
boundary was resolved. The large orchestrator extraction is complete; its
remaining package size is not evidence that more code should be split without
a concrete ownership boundary.

The review does not recommend source deletion based only on line or clone
counts. The prior dead-code and duplication inventory removed proven-unreachable
helpers and records why remaining sync, streaming, and update paths retain
different authority, merge, or protocol behavior. Require the same call-graph
and semantic evidence for future deletions.

P17 is complete: `tasksync.Transfer.Dispatch` calls `taskmgr.SplitTasks`,
which uses `syncpage.Pager` to prepare records once per bulk push.
`PageTasks` remains stateless for independent HTTP page requests.

The old P11–P16 descriptions below are historical and must not be replayed as
written. The scoped dashboard cleanup (P11) is complete;
route-to-OpenAPI drift checking is already implemented in
`contracts/contracts_test.go`; and race-detector issues should only be changed
when reproduced as code failures. The update-path map (P12), security
claim-to-test map (P14), matched binary/startup re-check (P16), and current
production-duplication audit are complete below. They did not justify
extracting update helpers, adding security tests, setting a binary-size budget,
or merging semantically distinct clone groups. P18's one-pass encoding
prototype was measured and rejected because it regressed latency and
allocations. P13 is complete.

**P11 completed before P19:** Four snapshot tests now share a single test
module with one clock and EventSource simulation. `node --test web/app_test.js`
retained all 89 test names and 552 assertion lines. Combined test source
fell from 3,147 to 3,068 lines; typecheck passed and rebuilding the bundle
produced no drift. No production change or new dependency was needed.

**P15 locally qualified before P19:** On Go 1.27.5, three consecutive native
Windows `.\build\test-race.ps1 -GoTestArgs @('-count=1','-timeout=300s','./...')`
runs passed (59 tested packages each), as did the Linux qualification command
`go test -race -count=1 -timeout=180s ./...` under Ubuntu WSL (57 tested
packages). Neither historical issue reproduced. No test was weakened or
platform caveat removed. Local results do not establish hosted CI status.

### P17. Reuse the shared pager for task-history push splitting

> In `internal/taskmgr`, make `SplitTasks` sort and prepare its records once
> using the existing `syncpage.Pager`, following `memory.SplitSnapshot`.
> Factor task-record construction so `PageTasks` and `SplitTasks` use the same
> mapping. Keep `PageTasks` stateless for the GET snapshot handler. Preserve
> per-origin watermarks, legacy sequence assignment, deterministic duplicate
> ordering, nil-task filtering, byte accounting, oversized-record errors, page
> order, and JSON output. Add a focused parity test comparing split pages with
> the existing repeated-`PageTasks` behavior, plus a benchmark covering shuffled
> 10K and 100K histories with 1 MiB pages and per-page JSON marshaling. Collect
> before/after samples with benchstat; do not add the new benchmark to
> `build/benchmark-gate.json` unless the approved baseline is requalified.
> Acceptance: focused tests and package tests pass, benchmark output shows the
> page count and allocations, and the repository's build, vet, test, dashboard,
> and contract-drift checks pass.

> **Status:** Implemented and measured. With 1 MiB pages, the 10K case improved
> from 15.04 to 11.31 ms/op and 12.71 to 10.01 MiB/op; the 100K case improved
> from 585.3 to 108.8 ms/op and 274.43 to 55.32 MiB/op. Page counts were
> unchanged. See the [full benchmark record](./performance-evaluation.md#task-history-push-page-splitting-2026-12-18).

### P18. Measure single-pass memory page encoding

> Investigate the measured duplicate-encoding cost in memory snapshot pushes.
> The 2026-12-18 `SplitSnapshot` profile attributes about 40% of CPU to
> per-record JSON sizing and 38% to marshaling completed pages; `MarshalPages`
> then wraps those page values for transport. First profile the current
> `memory.SplitSnapshot` and `memorysync.MarshalPages` path with representative
> 10K/100K fixtures. Prototype a design that carries encoded record bytes through
> page sizing and assembles each final wrapped page once. Keep the current
> implementation unless repeated benchmarks show a material win with comparable
> allocation/peak-memory results. Preserve JSON field order/escaping and empty
> arrays, wrapper/envelope byte limits, page boundaries, error behavior,
> watermarks, and decoded wire contracts. Compare output against the current
> implementation on characterization fixtures, including escaping, omitted
> fields, empty kinds, and oversized records. Do not add a pool or retain
> scratch buffers without evidence. Acceptance: report paired benchstat and
> allocation results on the 10K/100K `MemorySnapshotSplit` workloads; retain
> only a measured, parity-tested change; run memorysync contract tests, full Go
> checks, dashboard tests, and fixture-drift validation. Do not move the
> approved benchmark baseline without its documented requalification.

> **Status:** Prototype rejected. Exact-byte parity tests passed, but benchstat
> measured 10K time/bytes/allocations at 17.96 ms, 10.92 MiB, 121 versus
> 23.89 ms, 28.88 MiB, 10,326; 100K measured 159.4 ms, 65.04 MiB, 554.5
> versus 187.1 ms, 231.41 MiB, 101,857. No production code was retained.
> See [the full measurements](./performance-evaluation.md#rejected-memory-page-single-pass-encoding-2026-12-18).

## Completed review follow-ups (reviewed 2026-12-18)

The prompts below are kept as an audit trail. Their findings and completion
decisions are recorded after each prompt.

### A. Map executable-update flows before extracting shared code

> In this repository, trace the four update mechanisms listed in
> `docs/code-review-2026-12.md` through their current entry points, verification,
> staging/apply, rejoin, rollback, and cleanup paths. Produce
> `docs/update-paths.md` with state diagrams and a transition-to-test matrix.
> Search existing tests before adding any. Identify only truly identical
> verification/apply steps; extract a helper only when both callers have the
> same inputs, failure semantics, trust policy, and lifecycle. Preserve
> signature/digest verification, explicit opt-in, rejoin-before-restart, and
> recovery behavior. Acceptance: every transition has a named automated test
> or an explicit reason; shared extraction, if justified, removes duplicate
> production code without introducing a generic workflow framework; relevant
> package and full repository checks pass.

> **Status:** Completed. [Update paths](./update-paths.md) maps the central,
> peer, local-executable, and controller paths to state transitions and tests.
> `applyRequestedUpgrade` already owns the common idle/rejoin/replacement
> lifecycle; source-specific trust and controller authority are not identical,
> so no additional helper was extracted.

### B. Close security-claim coverage gaps, not covered behavior

> Map each material security claim in `README.md` and
> `docs/pairing-and-security.md` to the current tests. Start with the existing
> PIN, fingerprint, loopback-only, logging-redaction, signed-update, digest, and
> rejoin tests in `internal/peeridentity`, `internal/logging`,
> `internal/selfupdate`, and `cmd/maistr0`. Add a test only for a named,
> untested claim/transition. Do not copy test fixtures or validation logic
> between packages if an existing shared helper owns the behavior. Acceptance:
> a concise claim-to-test map, no unexplained material claim gaps, deterministic
> tests, and unchanged fail-closed behavior.

> **Status:** Completed. The [claim-to-test map](./security-claim-coverage.md)
> covers the material positive claims. Existing tests already cover pairing,
> trust, discovery, redaction, signed-update, digest, and rejoin paths. No
> named untested security transition justified another test; operational and
> timing claims are called out as not unit-testable.

### C. Requalify binary-size and startup-cost evidence

> Measure the current release-style `cmd/maistr0` artifact and startup path
> against a clean baseline using the exact same Go version, GOOS/GOARCH, tags,
> linker flags, and build command. Record raw sizes and repeated startup
> measurements; separate binary size from cold-start latency and do not infer
> either from dependency counts. Verify whether `internal/consensus` is in the
> actual CLI dependency graph before proposing removal. Add a CI budget only if
> matched results support a stable threshold and normal toolchain/release
> changes can be handled explicitly. Acceptance: reproducible comparison,
> evidence-based recommendation, no removed product functionality merely to
> meet an arbitrary line or byte target.

> **Status:** Completed. Matched release-style Windows/Linux amd64 sizes differ
> by 0.0251%/0.0228%; 30 warmed `--version` launches show overlapping
> process-start distributions. No size budget is justified. The CLI graph
> includes `internal/consensus`, and an unstripped build has linked Raft
> symbols; the older contrary statement in `lean-baseline.md` is superseded.
> See [re-measurement details](./performance-evaluation.md#release-binary-size-and-cli-startup-re-check-2026-12-18).

### D. Re-evaluate remaining production duplication

> Re-run the repository's pinned duplicate-code scan and compare its production
> clone groups with `docs/cleanup-inventory.md`. For each remaining group,
> inspect callers and failure/authority/locking semantics. Consolidate only
> behaviorally identical code behind the narrowest existing owner; keep
> protocol-specific writers, distinct authority/merge rules, platform
> implementations, and persistence adapters separate where behavior differs.
> Add focused parity tests before changing owners. Acceptance: report clone
> groups before/after, net production LOC removed (if any), targeted tests,
> and proof that wire/storage contracts and error behavior are preserved.

> **Status:** Completed. The pinned `dupl@v1.1.0 -threshold 80` scan found 45
> groups, matching the prior scan. Remaining production candidates include
> storage-adapter parity, backend-specific protocol code, platform locks, and
> capacity reservations with different semantics. The closest update-signing
> pairs retain distinct validation and error behavior. No production lines
> were removed, so no parity tests or contract changes were needed.

The security and update prompts are primarily maintainability/risk work, not
runtime speedups. Task-history paging is the retained performance change; P18
is documented as rejected above.
Do not claim whole-system speed gains from a synthetic microbenchmark; profile
the actual changed path and report allocation, CPU, peak-memory, and end-to-end
latency separately.

## Historical verification snapshot — 2026-12-11

The following describes `main` @ `e4d1734`, not the current review baseline.
It was measured on Windows/amd64 with `GOFLAGS=-buildvcs=false`:

- Clean HEAD: `go build ./...`, `go vet ./...`, and full `go test -count=1 ./...`
  all **green**, including `cmd/maistr0` and the 50–63 s `internal/integration`
  package (cross-checked in a detached scratch worktree at HEAD).
- The working tree did **not** build: untracked `cmd/maistr0/startup.go`
  (325 lines) redeclares `startupElectionWindow` and `configPrintOptions` from
  `main.go`. It is a WIP extraction of the 700-line `main()` and is the sole
  cause of the tree's only test failure
  (`TestUpgradeRejoinTwoNodeLocalCluster`).
- Structure: ~86K tracked Go lines total; `internal/orchestrator` 78 prod files /
  19.5K non-test LOC, `internal/nodeagent` 40 files / 14.0K LOC; `Server` struct
  49 fields; 295 test files vs 370 production files; zero TODO/FIXME/HACK and
  zero `nolint` in production code; zero `func Fuzz` targets; 6 registered git
  worktrees, 4 of whose branches are 0 commits ahead of `main`.

## Strengths to preserve (do not regress these)

1. **CI quality gates** — SHA-pinned actions, gofmt gate, contract-drift gate
   (`go generate` + `git diff --exit-code`), govulncheck, golangci-lint with
   documented exclusions, actionlint, dependency-review, npm audit, plus
   meta-tests policing the workflows themselves (`build/workflow-policy.test.mjs`)
   and a policy-validated benchmark regression gate (`build/benchmark-gate.json`).
2. **Contract-first discipline** — 2,078-line OpenAPI spec, 59 schemas, 68
   fixtures, `contracts/PORTING.md`, CI fixture-drift gate.
3. **Hygiene signals** — no TODO/FIXME/nolint in prod code, justified lint
   exclusions, deliberate `.gitignore`, archived measurement JSONs.
4. **Lean dependency surface** — 9 direct deps. The October baseline's claim
   that `internal/consensus` was excluded from the CLI dependency graph and
   binary is superseded: the current graph includes consensus and an unstripped
   CLI build contains linked Raft symbols. Do not remove it for size alone;
   see the [matched re-check](./performance-evaluation.md#release-binary-size-and-cli-startup-re-check-2026-12-18).
5. **Security depth with honesty** — mTLS + cert pinning, in-memory-only keys,
   logger redaction, docs that state what the system is *not*. The three
   `InsecureSkipVerify` uses are the deliberate pin-verified pattern.
6. **Documented concurrency model** — lock order in AGENTS.md, ownership comments,
   concurrency census, `background.Group` lifecycle.
7. **Measured performance culture** — benchstat baselines, pprof artifacts,
   benchmark gate, honest profile-guided wins (100K-record memory transfer
   490→292 ms, −52.8% allocs) with explicit caveats.
8. **Test density** — characterization goldens, deterministic fake engines,
   shuffled-test runs, race-detector CI.
9. **Local-first product shape** — single static binary, embedded dashboard, no
   cloud dependency.

## Weaknesses this pack targets

1. God packages: `internal/orchestrator` 19.5K LOC / 78 files, `internal/nodeagent`
   14.0K LOC / 40 files; `Server` carries 49 fields.
2. 700-line `main()` (`cmd/maistr0/main.go:43–742`).
3. Zero fuzz targets despite untrusted surfaces (~228 HTTP routes, Ollama-compat
   stream parser, msgpack/bbolt sync decoders, cert/PIN parsing).
4. Triplicated paged-sync machinery in `internal/taskmgr`, `internal/memory`, and
   `internal/nodeagent` — ~1,900 lines of parallel watermark/paging logic.
5. Coverage holes on dangerous paths: `cmd/maistr0` 30.5%, `internal/selfupdate`
   28.4%, contract exporters and `deepseekadapter` 0%.
6. Frontend testing weak spot: one 3,147-line `web/app_test.js`; 26 JS files /
   5,632 lines vs 2 TS files; no lint config beyond `tsc --noEmit`.
7. Two parallel DeepSeek implementations (`internal/deepseek` 3.1K LOC vs
   `internal/agent/deepseekadapter` 125 LOC, 0% coverage), boundary undocumented.
8. Worktree/branch sprawl: 6 worktrees; 4 `dbhaigh-*` branches 0 commits ahead.
9. Test portability: subprocess `go build`/`go test` calls don't propagate build
   flags; suite green only with `GOFLAGS=-buildvcs=false` in restricted envs.
10. Residual weight: 1.25 MB archived JSON tracked; four executable-update
    mechanisms with a partially-tested combined state machine; ~15 MB release
    binary growing ~4%/cycle with no budget.

## Ground rules for every prompt below

Respect the repo's own conventions (AGENTS.md, CONTRIBUTING.md):

- Small, behavior-preserving changes. Prefer one risky refactor per session.
- Never update a characterization golden merely to make a failing test pass.
- Wire-format changes require OpenAPI/schema/fixture updates with tests;
  `git diff --exit-code -- contracts/fixtures` must stay clean for
  behavior-preserving work.
- Preserve the documented lock order and mutex-ownership rules.
- Run `GOFLAGS=-buildvcs=false go test ./...` (plus `go vet`, `go build ./...`,
  `node --test web/app_test.js`) before proposing any change is done.
- Keep prompts, keys, PINs, and private material out of logs and examples.

---

## Historical prompt text — superseded where marked above

The following P0–P16 wording is retained as a review record. Do not execute it
without consulting the current status above; several tasks are complete, and
the original acceptance facts and measurements are stale.

## Phase 0 — Immediate (minutes each; unblock everything else)

### P0. Resolve the broken WIP `startup.go`

> The working tree has an untracked `cmd/maistr0/startup.go` that redeclares
> `startupElectionWindow` and `configPrintOptions` from `main.go`, breaking
> `go build ./...` and `TestUpgradeRejoinTwoNodeLocalCluster`. Decide: either
> finish the extraction (move those two declarations out of `main.go` into
> `startup.go`, keep behavior identical) or remove the file. Acceptance:
> `GOFLAGS=-buildvcs=false go build ./... && go vet ./... && go test -count=1
> ./cmd/... ./internal/integration/...` all green; no behavior change.

### P1. Prune dead worktrees and merged branches

> Remove the four `dbhaigh-*` worktrees under
> `C:/Users/ahaigh/source/repos/copilot-worktrees/mAIstr0/` and their branches —
> all are 0 commits ahead of main and already merged (verify with
> `git rev-list --count main..<branch>` before deleting). Keep
> `copilot-prewarm-reimagined-fortnight` only if it has unmerged work; otherwise
> prune it too. Acceptance: `git worktree list` shows only the main checkout;
> `git branch -a` shows only `main` and the open dependabot branch.

## Phase 2 — Test hardening (fastest risk reduction per line written)

### P2. Fuzz the untrusted surfaces

> Add Go fuzz targets for the highest-risk parsers: the Ollama-compat stream
> parser (`internal/orchestrator/compat_stream_parser.go`), compat request
> decoding, the msgpack/bbolt sync payload decoders in `internal/memory` and
> `internal/taskmgr`, and certificate fingerprint/PIN parsing in
> `internal/peeridentity`. Seed corpora from existing `contracts/fixtures/`. Add
> a short `-fuzztime` smoke job to `.github/workflows/ci.yml` following the
> existing action-pinning conventions. Acceptance: each target runs ≥10 s
> crash-free locally; CI job added; no production code changed unless a crash is
> found (then fix + regression test).

### P3. Coverage on the dangerous paths

> Raise coverage where incidents would be expensive: (1) `cmd/maistr0` —
> table-driven test for the flag-vs-runtime-settings-vs-default precedence matrix
> for every persistent option (pairs naturally with the finished `startup.go`
> extraction); (2) `internal/selfupdate` — composition-level tests for the
> central-update state machine: happy path, signature failure, digest mismatch,
> rejoin-unavailable before restart, helper-cleanup crash recovery. Report
> before/after coverage per package. Acceptance: both ≥60% statement coverage;
> all new tests deterministic; no golden updated just to pass.

### P4. Make the suite portable

> Every test helper that shells out to `go build`/`go test` must propagate
> `-buildvcs=false` (or set `GOFLAGS` in the child env) so the suite passes where
> the git binary is restricted. Document the sanctioned procedure in
> `docs/development.md`. Acceptance: full suite green with git execute access
> denied; zero new skips on Linux CI.

## Phase 3 — Structural refactors (one per session, highest risk)

### P5. Land the `main()` split

> Complete the composition-root refactor started in `startup.go`:
> `parseStartupOptions` owns flag definition, parsing, runtime-settings loading,
> and the precedence merge; `main()` becomes pure composition under ~100 lines.
> Extract role/election wiring, orchestrator startup, node startup, and
> tray/browser handling into tested units. Acceptance: `main()` <100 lines;
> `runtime_settings_flags_test.go` passes unchanged;
> `go test ./cmd/... && go vet ./...` green.

### P6. Orchestrator package split

> Split `internal/orchestrator` (78 files, 19.5K LOC) along the cohesive file
> groupings that already exist: move `pipeline_*`, `router_*`, and quorum/pairing
> files into subpackages with narrow exported interfaces; keep HTTP route
> registration in `orchestrator`. Constraints from AGENTS.md: preserve the
> documented lock order, no behavior change, no contract/fixture drift. One
> subsystem per commit, full test run between commits. Acceptance: package drops
> below ~12K LOC; `go test ./...` green; `git diff --exit-code --
> contracts/fixtures` clean.

### P7. Deduplicate the sync machinery (biggest code reduction)

> Extract one shared paged-sync implementation (watermark advance, page fetch,
> parity checking) used by `internal/taskmgr`, `internal/memory`, and the
> `nodeagent` handlers, keeping per-store adapters and existing bucket/key
> formats. Use the existing `sync_page_parity_test.go` as a conformance suite run
> against both stores through a shared harness. Target: net removal of several
> hundred lines and a single place for protocol changes. Acceptance: single
> paging implementation; parity tests pass for both stores; wire format unchanged
> (fixture diff empty); `nodeagent` updated to the shared API.

### P8. Resolve the DeepSeek duplication

> Decide and document the boundary between `internal/deepseek` (3.1K LOC
> routing-side harness) and `internal/agent/deepseekadapter` (125 LOC, 0%
> coverage): write a short ADR in `docs/` stating which owns what; if the adapter
> is redundant, fold it into the agent registry and delete it; bring the surviving
> path above 50% coverage. Update AGENTS.md's architecture section. Acceptance:
> ADR merged, one implementation per side of the boundary, coverage reported.

## Phase 4 — Speed, efficiency, less code

### P9. Memory-sync hot path, round two

> The profile-guided work already cut the 100K-record transfer 40%
> (`docs/performance-evaluation.md`), but `snapshotSince` still dominates the sync
> allocation profile and peak RSS didn't improve. Analyze the remaining copy
> points in `internal/memory/sync_pages.go` and `snapshotSince`:
> streaming/iterator-based page construction, reuse of scratch buffers, and
> reducing the 25.8 MiB-per-request working set for the 90%-consumed case.
> Preserve watermarks, mixed-version behavior, and wire format. Acceptance:
> benchmark-gate baselines updated with measured improvement on
> `BenchmarkMemoryHistoryPageTransfer`; no peak-memory claim without measurement.

### P10. Extend the performance gate to the remaining hot paths

> Extend `build/benchmark-gate.json` coverage to the shard reconciler hot paths
> (intent deduplication, smallest-fitting-node-set placement) and the
> router/streaming path, following the existing baseline conventions. While there,
> resolve the open question from `docs/lean-baseline.md` rank 4: the 100-stream
> benchmark's sustained-load 502s — either characterize capacity properly or
> document the supported limit. Acceptance: new baselines committed; gate fails on
> regressions beyond the existing thresholds.

### P11. Frontend uplift with a code-reduction bias

> Optional maintainability work, not a runtime optimization: the current
> `web/app_test.js` is 2,989 lines and `web/src/shared` has 8 JavaScript files
> and 1 TypeScript file. Split tests only along clear view/component ownership,
> preserve all assertions and the current `node --test web/app_test.js` CI
> behavior, and avoid bulk migration to TypeScript or adding lint tools solely
> for language/tool adoption. Do not change production code unless a concrete
> duplicate or defect is established. Acceptance: no lost test coverage,
> `node --test web/app_test.js` and the bundle-drift gate pass, and the change
> reduces ongoing maintenance cost without adding abstraction.

### P12. Update-path map and state machine

> Produce `docs/update-paths.md`: enumerate all four executable-update mechanisms
> (central orchestrator-led, peer-publisher opt-in, manual node upgrades,
> host-controller restart) as explicit state machines — trigger → verification →
> apply → rejoin → rollback — with a coverage matrix showing which transitions
> have integration tests. Add tests for every untested transition, or record a
> documented reason for skipping. Where two mechanisms share verification or apply
> code, extract the shared step (code reduction follows from the map).
> Acceptance: doc merged; matrix has no unexplained gaps; shared extraction
> removes rather than adds code.

## Phase 5 — Enhance the strengths (compounding advantages)

### P13. Consumer-driven contract check

> **Done.** `contracts/contracts_test.go` now checks registered orchestrator
> and node-agent routes against `contracts/openapi.yaml` and rejects missing
> operations and stale registrations. Do not implement this prompt again;
> retain the bidirectional route test as a contract guardrail.

### P14. Security-claim regression suite

> Map every security claim in `README.md` and `docs/pairing-and-security.md` to at
> least one automated test, adding tests where missing: PIN one-time semantics,
> re-pair required after restart, stale-pin connection termination, logger
> redaction completeness (table of secret shapes), dashboard loopback-only
> binding. Add a docs↔test cross-reference table. Acceptance: every claim maps to
> ≥1 test; cross-reference table committed.

### P15. Race/qualification stability

> Root-cause the documented race-detector issues (Windows TSan error 87,
> intermittent WSL node-agent failure per `docs/development.md`), or replace flaky
> tests with deterministic simulated-engine equivalents. Acceptance: three
> consecutive green race runs via `build/test-race.ps1` and the CI race job;
> resolved caveats removed from AGENTS.md.

### P16. Binary size and cold-start diet

> The release-style binary is ~15 MB and growing ~4% per release cycle with no
> budget. Add a size-budget check to the benchmark-gate machinery (or a simple CI
> step comparing against a committed ceiling); investigate `-ldflags` trimming,
> `internal/consensus`/raft exclusion from the CLI graph (already true — keep it
> true via a dependency guard test), and startup-path allocation. Acceptance: size
> check fails on regressions; a documented guard test proves raft stays out of the
> shipped CLI dependency graph.

---

## Historical sequencing rationale (2026-12-11)

- **P0 → P1 first** (minutes each): unblock the build, remove dead weight.
- **P2–P4** are test-only or test-infrastructure changes: the fastest risk
  reduction per line written, and they make every later refactor safe.
- **P5–P8** are the structural work, ordered by risk: the `main()` split is nearly
  free (already ~80% done in `startup.go`), then the orchestrator split, then the
  sync dedup (largest code reduction: one paging implementation replacing ~1,900
  triplicated lines), then the DeepSeek boundary. One per session with a full test
  run between commits, per the repo's own convention.
- **P9–P12** deliver the speed/efficiency goal. The repo's measured wins so far
  came from allocation reduction on the memory-sync and scheduler paths — P9
  continues the one proven hot path rather than speculating.
- **P13–P16** compound existing strengths: the contract gate becomes real drift
  detection, security claims become executable, and the measured-perf culture
  gains a binary-size budget.

## Highest-value work — historical ranking from 2026-12-11

The original ranking was based on `e4d1734` and is superseded by the current
status above. P2 (fuzzing), P7 (shared sync paging/transport), and P9
(memory-sync optimization) are complete. See the current status above rather
than treating P11–P18 as an outstanding queue.

*Original pack generated 2026-12-11 against `main` @ `e4d1734`.*