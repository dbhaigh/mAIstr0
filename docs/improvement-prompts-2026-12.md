# Improvement prompt series — 2026-12-11

Self-contained instruction pack for an LLM agent working on this repository.
Companion to (and partially superseding) [`code-review-2026-12.md`](./code-review-2026-12.md):
that review's claims were re-verified independently on 2026-12-11 and hold; where a
prompt here overlaps one from that document, this pack reflects the current state
(their Phase A1 cleanup is already done, several items have moved).

**Baseline reviewed:** `main` @ `e4d1734`, release 0.1.1.27.

## Verification status at review time

Measured on Windows/amd64 with `GOFLAGS=-buildvcs=false` (the repo's documented
restricted-environment requirement):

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
4. **Lean dependency surface** — 9 direct deps; `hashicorp/raft` + 8 transitives
   reachable only through `internal/consensus` and excluded from the shipped CLI
   binary (measured in `docs/lean-baseline.md`).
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

> Uplift dashboard testing without growing the codebase: split `web/app_test.js`
> (3,147 lines) into per-view/component test files; migrate `web/src/shared/*.js`
> (26 files, 5,632 lines) to TypeScript incrementally — migrate a module only if
> the migration lets you delete code (dead branches, duplicated shape-checking) —
> and add state-transition tests for the pairing dialog and task list. Keep
> `npm run typecheck` green at every step and add an ESLint config only if it
> surfaces real deletions. Acceptance: `node --test` passes with the new layout;
> net line count of `web/src` does not increase; CI bundle-drift gate still passes.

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

> Strengthen the contract-first advantage: add a build-time/test check that every
> route registered in the orchestrator/nodeagent handler tables exists in
> `contracts/openapi.yaml`, failing CI when code drifts ahead of the spec (the
> current gate only checks fixture regeneration). Acceptance: a deliberately added
> undocumented route makes the check fail; probe route removed afterward.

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

## Sequencing rationale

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

## Highest-value new work relative to what the repo already planned

The repo is unusually self-aware — it already ran a lean/DRY/fast baseline, a
December 2026 review with its own prompt series, and a profile-guided
optimization pass. Relative to that existing plan, the highest-value additions
here are **P2 (fuzzing — still zero targets)**, **P7 (sync dedup — the biggest
"less code" win)**, and **P9 (memory-sync round two — the only hot path with
proven headroom)**. Everything else largely codifies or extends plans the repo
already has; where a prompt here duplicates `code-review-2026-12.md`, prefer the
wording in this pack (current-state aware).

*Generated 2026-12-11 against `main` @ `e4d1734` (release 0.1.1.27).*