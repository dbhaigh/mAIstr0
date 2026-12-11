# Code review — 2026-12-10

Scope: full tree at `main` (release `0.1.1.21`), 663 Go files / ~155K lines
(294 test files), TypeScript dashboard, contracts directory, CI workflows,
and documentation. Verified by running `go build`, `go vet`, and the full
`go test ./...` suite locally: everything passes with
`GOFLAGS=-buildvcs=false` (the only failures are subprocess test builds that
do not propagate build flags in environments where the git binary is
restricted — see weakness 7).

---

## Top 10 strengths

1. **Best-in-class CI quality gates.** SHA-pinned actions, gofmt gate,
   contract-drift gate (`go generate` + `git diff --exit-code`), govulncheck,
   golangci-lint with *documented* exclusions, npm audit, actionlint,
   dependency-review, 3-OS matrix, shuffled tests, and an aggregate
   required-checks job. Most repos this size have none of this.
2. **Contract-first architecture.** 2,078-line OpenAPI spec, 59 JSON schemas,
   68 fixtures, `PORTING.md` for language-neutral reimplementation, and CI
   that fails on fixture drift. Wire format is treated as a first-class
   product.
3. **Security depth with honesty.** mTLS with certificate pinning
   (`peeridentity`), TLS 1.3 floor enforced, keys kept in memory only,
   secret-redaction regexes in the logger, and docs that openly state what the
   system is *not* ("discovery and election are not consensus", unsigned/
   notarized binaries).
4. **Exceptional test density.** 294 test files vs 369 production files, plus
   characterization tests, golden fixtures, deterministic fake engines, and
   `httptest` coverage. The full suite passes locally.
5. **Typed error taxonomy.** `internal/apperr` gives 15 error kinds with
   retryability classification, request context, and one consistent
   typed-error→HTTP mapping used across both servers.
6. **Documented concurrency model.** Lock ordering is written down
   (AGENTS.md), mutex ownership is commented at declaration sites,
   `background.Group` owns lifecycle, and `hub.Publisher` keeps serialization
   off request paths. There is even a `concurrency-census.json`.
7. **Documentation culture with historical honesty.** Lean baseline with
   measured coverage per package, an engineering improvement plan that labels
   itself a historical record, recorded CI limitations, and disciplined
   changelogs. This is rare.
8. **Pluggable agent-backend architecture.** Eight backends (Claude Code,
   Codex, Gemini CLI, OpenCode, OpenHands, Hermes, DeepSeek, pi) behind a
   registry with per-backend adapters and a discovery/qualification catalog.
9. **Fail-closed self-update.** Signed release verification, digest checks,
   disabled-by-default opt-in, staged replacement helper with per-OS locking,
   and rejoin-availability checks before restart.
10. **Genuine local-first design.** Single static binary, embedded dashboard,
    LAN discovery/election, cross-platform packaging with service controllers
    — no cloud dependency, and the trust model is documented rather than
    implied.

## Top 10 weaknesses

1. **God packages.** `internal/orchestrator` is 78 production files /
   19.4K LOC in one package; `internal/nodeagent` is 40 files / 13.8K LOC.
   The `Server` struct carries ~50 fields. In Go, package = compile-time
   visibility boundary, so everything sees everything; this is the biggest
   structural risk.
2. **701-line `main()`.** `cmd/maistr0/main.go` lines 43–743 is one function.
   Flag parsing, runtime-settings merging, role resolution, the election
   window, node/orchestrator wiring, tray, and browser launch are all inline;
   only helpers (`loadOrchestratorConfig`, `redact*`, `runOrchestrator`) were
   extracted. This is the repo's highest-churn file and helps explain the
   composition root's 30.5% coverage.
3. **Zero fuzz testing.** No `func Fuzz` target exists anywhere, despite
   untrusted-input surfaces including: 228 HTTP routes across the two servers,
   the Ollama-compat stream parser (`compat_stream_parser.go`),
   msgpack/bbolt sync payload decoding, certificate/PIN handling in
   `peeridentity`, and GGUF provisioning. Go's native fuzzing is cheap to
   adopt and this is the highest leverage-per-line gap in the test strategy.
4. **Frontend is the testing weak spot.** The backend has 294 test files; the
   dashboard has exactly one 3,037-line `web/app_test.js`. Typing is split:
   `app.ts` is typed, but components/views/shared are plain `.js` with a
   single `types.ts`, and there is no lint config beyond `tsc --noEmit`.
   User-visible regression risk concentrates in the least-protected layer.
5. **Duplicated sync machinery.** Paged synchronization is reimplemented three
   times: `internal/taskmgr` (`sync.go` + `sync_pages.go`), `internal/memory`
   (`sync.go` 695 lines + `sync_pages.go` 267), and `internal/nodeagent`
   (`task_sync.go` + `memory_sync.go`) — ~1,900 lines with parallel
   watermark/paging logic. Every protocol change must be made in three places;
   fixtures constrain the wire format, but the code shares no page-walk
   implementation.
6. **Coverage holes exactly where incidents would happen.** Per the project's
   own lean baseline: `cmd/maistr0` 30.5%, `internal/selfupdate` 28.4%,
   `cmd/updatebundle` and the contract exporters 0%,
   `internal/agent/deepseekadapter` 0%. The executable self-update path — the
   most dangerous code in the product — is the least tested at composition
   level.
7. **Test portability gap.** Tests shell out to `go build`/`go test`
   subprocesses without propagating build flags; in restricted environments
   (sandboxes, some CI agents, AV-locked corporate machines) they fail with
   VCS-stamping errors — verified locally: the full suite is green only with
   `GOFLAGS=-buildvcs=false`. AGENTS.md also documents race-detector flakiness
   (Windows TSan error 87, intermittent WSL node-agent failure). The suite is
   robust on Linux CI and fragile off that path.
8. **Repo hygiene debt.** ~10 stale branches on origin (last touched Oct 6–25,
   all now merged), an empty `cmd/maistr0-controller/` directory, ~1.2 MB of
   measurement JSON checked into `docs/` (`end-to-end-benchmarks.json` 772K,
   `concurrency-census.json` 480K), and a 73 MB `.git`. Individually minor;
   collectively they slow every clone, grep, and review.
   *Status 2026-12-10 (A1): stale local and remote branches deleted (six
      merged branches removed from origin; the open dependabot PR branch kept),
      empty directory removed, measurement JSONs archived to `docs/archive/`
      with regeneration paths documented and `docs/concurrency-census.json`
      gitignored.*
9. **Two parallel DeepSeek agent implementations.** `internal/deepseek`
   (2,793 LOC: agent loop, harness loop, tool registry, routing) coexists with
   `internal/agent/deepseekadapter` (125 LOC, 0% coverage). The boundary
   between "routing-side agent harness" and "node-side backend adapter" is not
   documented in AGENTS.md's architecture section, and one of the two is
   likely redundant.
10. **Update-path sprawl.** Four distinct executable-update mechanisms (central
    orchestrator-led, peer-publisher opt-in, manual node upgrades,
    host-controller restart), plus goreleaser, custom macOS build scripts, the
    `updatebundle` tool, a four-segment version scheme (`0.1.1.21`), and a
    72 KB changelog. Each mechanism is individually fail-closed, but the
    combined state machine is hard to reason about and only partially covered
    by integration tests.

---

## Prompt series

Run these one at a time, roughly in this order. They respect the repo's own
rules (AGENTS.md/CONTRIBUTING: small behavior-preserving changes, contracts
updated with tests, goldens never updated just to pass).

### Phase A — Hygiene (low risk, do first)

**A1. Repo cleanup sweep**

> Clean up repository hygiene in this repo: delete stale merged branches (local
> and origin) older than 30 days, remove the empty `cmd/maistr0-controller/`
> directory, and move the large measurement JSON files out of `docs/` into a
> gitignored generated location with a regeneration script (keep the
> human-readable `.md` summaries). Run
> `python3 scripts/check_doc_links.py` and fix any broken links. Acceptance:
> clean branch list, doc-link check passes, no information lost (archive to
> `docs/archive/` per repo convention if needed).

**A2. Split the 701-line `main()`**

> Refactor `cmd/maistr0/main.go`: extract the 701-line `main()` into testable
> units — flag parsing + runtime-settings precedence merge, role/election
> wiring, orchestrator startup, node startup, tray/browser handling — each with
> unit tests. Behavior must be identical; `main()` should end under ~100 lines
> of pure composition. Verify with `go test ./cmd/... && go vet ./...` and the
> existing `runtime_settings_flags_test.go` passing unchanged.

### Phase B — Test hardening

**B1. Fuzz the untrusted surfaces**

> Add Go fuzz targets for the highest-risk parsing surfaces: the Ollama-compat
> stream parser (`internal/orchestrator/compat_stream_parser.go`), compat
> request decoding, the msgpack/bbolt sync payload decoders in
> `internal/memory` and `internal/taskmgr`, and certificate fingerprint parsing
> in `internal/peeridentity`. Seed each with corpus entries from existing
> fixtures. Add a CI job running each target for a short `-fuzztime` smoke.
> Acceptance: all targets run ≥10s crash-free locally, and the CI job is added
> to `.github/workflows/ci.yml` following the existing pinning conventions.

**B2. Frontend test uplift**

> Uplift dashboard test coverage: split `web/app_test.js` (3,037 lines) into
> per-view/per-component test files under `web/`, migrate
> `web/src/shared/*.js` to TypeScript incrementally (keeping
> `npm run typecheck` green at each step), and add state-transition tests for
> the pairing dialog and task list. Acceptance: `node --test` passes with the
> new file layout, typecheck covers the migrated modules, CI bundle-drift gate
> still passes.

**B3. Coverage on the dangerous paths**

> Raise coverage on the two weakest critical paths: (1) `cmd/maistr0` — add a
> table-driven test for the flag-vs-runtime-settings-vs-default precedence
> matrix for every persistent option; (2) `internal/selfupdate` — add
> composition-level tests for the central-update state machine: happy path,
> signature failure, digest mismatch, rejoin-unavailable before restart, and
> helper-cleanup crash recovery. Report before/after coverage per package.
> Acceptance: both packages ≥60% statement coverage, all new tests
> deterministic.

**B4. Make the suite portable**

> Fix test portability: every test helper that shells out to `go build`/
> `go test` must propagate `-buildvcs=false` (or set `GOFLAGS` in the child
> env) so the suite passes in environments where the git binary is restricted.
> Document the sanctioned run procedure in `docs/development.md`. Acceptance:
> full suite green with git access denied (simulate by revoking execute on the
> git binary or unsetting PATH to it), zero new skips on Linux.

### Phase C — Structural refactors (one per session, highest risk)

**C1. Orchestrator package split**

> Begin splitting `internal/orchestrator` (78 files, 19.4K LOC) using only the
> file groupings that already exist as cohesive subsystems: move `pipeline_*`,
> `router_*`, and the quorum/pairing files into subpackages with narrow
> exported interfaces, keeping HTTP route registration in `orchestrator`.
> Constraints from AGENTS.md: preserve the documented lock order, change no
> behavior, no contract/fixture drift. Acceptance: `internal/orchestrator`
> drops below ~12K LOC, `go test ./...` green,
> `git diff --exit-code -- contracts/fixtures` clean. Do this as a series of
> small commits, one subsystem per commit.

**C2. Deduplicate the sync machinery**

> Extract one shared paged-sync implementation (watermark advance, page fetch,
> parity checking) used by both `internal/taskmgr` and `internal/memory`,
> keeping per-store adapters and the existing bucket/key formats. Use
> `sync_page_parity_test.go` as the conformance suite run against both stores
> through a shared harness. Acceptance: single paging implementation, parity
> tests pass for both stores, wire format unchanged (fixture diff empty),
> `nodeagent` handlers updated to the shared API.

**C3. Resolve the DeepSeek duplication**

> Decide and document the boundary between `internal/deepseek` (routing-side
> harness, 2.8K LOC) and `internal/agent/deepseekadapter` (0% coverage): write
> a short ADR in `docs/` stating which owns what, fold the adapter into the
> agent registry if redundant, and bring the surviving path to >50% coverage.
> Update the AGENTS.md architecture section accordingly.

**C4. Map the update paths**

> Produce `docs/update-paths.md`: enumerate all four executable-update
> mechanisms as explicit state machines (trigger → verification → apply →
> rejoin → rollback), with a coverage matrix showing which transitions have
> integration tests. Then add tests for every untested transition, or record an
> explicit documented reason for skipping. Acceptance: doc merged, matrix has
> no unexplained gaps.

### Phase D — Enhance the strengths

**D1. Consumer-driven contract checks**

> Strengthen the contract-first advantage: add a build-time check that every
> route registered in `orchestrator`/`nodeagent` `HandleFunc` tables exists in
> `contracts/openapi.yaml`, failing CI when code drifts ahead of the spec (the
> current gate only checks fixture regeneration). Acceptance: a deliberately
> added undocumented route makes CI fail in a test run; remove the probe route
> afterward.

**D2. Security-claim regression suite**

> Map every security claim in `README.md` and `docs/pairing-and-security.md`
> to at least one automated test, adding tests where missing: PIN one-time
> semantics, re-pair required after restart, stale-pin connection termination
> via `TrackPinnedPeerConnection`, logger redaction completeness (table of
> secret shapes), dashboard loopback-only binding. Add a docs↔test
> cross-reference table to `docs/pairing-and-security.md`.

**D3. Race/qualification stability**

> Root-cause the documented race-detector issues (Windows TSan error 87,
> intermittent WSL node-agent failure in `docs/development.md`), or replace the
> flaky tests with deterministic simulated-engine equivalents. Acceptance:
> three consecutive green race runs via `build/test-race.ps1` and the CI race
> job; remove resolved caveats from AGENTS.md.

**D4. Extend the performance gate**

> Extend the existing benchmark-gate machinery (`build/benchmark-gate.test.mjs`,
> `benchmarks.yml`) to cover the shard reconciler hot paths (intent
> deduplication, smallest-fitting-node-set placement) and memory-sync page
> throughput, with recorded baselines following the repo's existing baseline
> conventions. Acceptance: new baselines committed, gate fails on regressions
> beyond the threshold convention already used elsewhere.

---

## Overall

This is an unusually disciplined codebase for 155K LOC — the contract
discipline, CI gates, and security honesty put it ahead of most projects twice
its size. The real risks are structural (god packages, the giant `main`,
triplicated sync code) and the test gaps cluster precisely where failures would
be most expensive (self-update, composition root, untrusted parsers). Phases
A–B are safe to start immediately; C1 in particular should get its own session
with a full test run between commits.

*Review generated 2026-12-10 against `main` @ `8e8df0e` (release 0.1.1.21).*