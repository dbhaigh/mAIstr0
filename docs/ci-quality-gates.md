# CI quality gates and regression prevention

## Audit and changes

The Phase 9 audit covered every workflow, Go build tags and platform adapters,
Go 1.27.3 requirements, Node/esbuild lockfiles, contract/schema tests, lint,
both release paths, and the native package verifier.

- Contract generation and Go vulnerability scanning previously ran on both
  operating systems. They now run once in shared PR checks. Schema/HTTP contract
  tests still execute inside the Windows, Linux, and macOS Go suites.
- Standalone fake-binary build jobs duplicated builds already performed by
  supervisor and shard-process tests. Full qualification still builds and runs
  those fakes, including Linux-only vLLM fixtures; the redundant jobs are removed.
- PRs previously ran full process/race/package qualification in the same matrix.
  Fast tests now use Go's explicit short mode. Fake-engine discovery, supervisor
  and process integration tests opt out; full qualification still runs them.
  Other deterministic HTTP/distributed tests remain in PRs.
- Every-package build/vet, formatting, workflow syntax checks, frontend audit,
  dependency-diff review, immutable action pins and explicit aggregate checks
  replace incomplete or implicit gates.
- Native package acceptance is independent of unit-test jobs. Failed unit tests
  do not prevent packaging from being tested, and neither can publish a release.

The Windows/Linux matrix check names are retained and macOS is added as a
third native build/test target. The former separate
lint check is incorporated into **Shared quality checks**. All PR events run
without path filters; there is no `pull_request_target`, `continue-on-error`,
ignored test exit code, or success-shaped missing-baseline fallback.

## Required PR checks

[CI](../.github/workflows/ci.yml) runs on every PR, main push, manual dispatch,
and reusable release call:

- **Shared quality checks**: gofmt; local Markdown links and heading anchors;
  generated fixture drift including unexpected
  files; reproducible dashboard drift; Node dashboard and benchmark-gate tests;
  golangci-lint v2.15.0; govulncheck v1.9.0; npm audit at high severity; actionlint
  v1.7.10. Actionlint checks workflow syntax/expressions/job dependencies, not
  external shellcheck or pyflakes execution.
  Standard-library policy tests also prevent mutable action refs, broad default
  write permissions, inherited release secrets, privileged PR triggers and
  explicit error suppression and executable packing that hides Go update
  metadata from being reintroduced.
- On PRs, pinned Dependency Review rejects newly introduced moderate-or-higher
  dependency vulnerabilities and retries incomplete dependency snapshots for up
  to 120 seconds. API/feature availability errors are not ignored. All declared
  dependency changes, including transitive licenses and redistribution duties,
  require explicit human review in the [PR checklist](../.github/PULL_REQUEST_TEMPLATE.md).
  There is no approved legal SPDX allowlist, so CI does not claim legal approval.
- **Test and build (ubuntu-latest/windows-latest/macos-latest)**: `go build ./...`,
  `go vet ./...`, `go test -short -count=1 -timeout=300s ./...`, and
  `go test -short -shuffle=on -count=1 -timeout=300s ./...`. The per-package
  timeout was 120 seconds until hosted Windows runners, where bbolt disk syncs
  are slow, took 75–105 seconds for `internal/memory`, `internal/orchestrator`,
  and `internal/consensus` and occasionally exceeded it.
- **Fuzz smoke (one job per target)**: each Go fuzz target covering the
  untrusted sync, compatibility-stream, and fingerprint parsing surfaces runs
  for 30 seconds with `-fuzztime`, seeded from committed contract fixtures and
  any corpora under `testdata/fuzz/`. Targets live next to the code they
  exercise (`compat_fuzz_test.go`, `sync_fuzz_test.go`, `graph_fuzz_test.go`,
  `trust_fuzz_test.go`); a failure fails this job and therefore Required CI.
- **Required CI**: always evaluates all upstream job results and fails for
  failure, cancellation or skip. It has no token permissions and no checkout.

**Repository setting still required:** the read-only GitHub inspection on
2026-10-26 reported `main` as unprotected and no repository rulesets. After these
workflows land, configure branch protection/rulesets to require **Required CI**.
Remove obsolete standalone lint/fake-build required contexts if configured
later. Workflow files alone cannot enforce merge protection, and requiring a
new context before its workflow is published would block all merges. No remote
repository settings were changed by this work.

## Full qualification and release acceptance

[Qualification](../.github/workflows/qualification.yml) runs on main pushes,
weekly, manually, and as a release prerequisite; it is not a required long PR
job. Authors changing concurrency/process/storage behavior should run it locally
or manually before merge.

- Windows/Linux full `go test -count=1 -timeout=180s -coverprofile=coverage.out
  -covermode=atomic ./...`, retaining process tests and coverage artifacts.
- Full Linux `go test -race -count=1 -timeout=180s ./...`. Native Windows race
  testing is supported locally through the MinGW-aware helper, not silently
  claimed for an unconfigured hosted Windows C toolchain.
- Independent Windows/Linux `verify-release.ps1` jobs build and archive twice,
  check byte reproducibility, extract the package, start it in an isolated home,
  and verify identity and memory survive same-source binary replacement.
- Linux cross-builds the arm64 CLI, smoke-tests the Windows self-extractor,
  validates GoReleaser v2.15.0 and builds every package with `-tags=ubuntu`
  and cgo disabled. There are no `ubuntu`-specific source files today; the tag is
  retained for the existing release variant, not treated as accelerator proof.
- **Qualified** always requires both full tests and independent packaging.
  Both numeric-iteration and semantic [release paths](../.github/workflows/release.yml)
  require fast CI plus full qualification and a tag matching the source version.

The native verifier's PowerShell commands check each Go/tar exit code explicitly.
Other workflow scripts select Bash, whose Actions invocation enables `-e` and
`pipefail`, including command substitutions. Artifact/cleanup steps use
`always()` to preserve failure evidence; they do not override earlier failures.
Missing acceptance manifests fail upload rather than becoming proof of success.

## Timing and allocation regression policy

The approved [policy](../build/benchmark-gate.json) fixes baseline commit
`1eff3ee77566b72b5caf0ea82c4207143cd809b6`, which adds the intent-dedup
benchmark to the memory-sync paging baseline on the Go 1.27.5 toolchain.
This revision reports the snapshot fixture's 100 nodes and 50 tasks after
resetting the benchmark timer, matching the current workload. Updating the
SHA, workloads, toolchain or thresholds requires reviewed requalification,
not automatic replacement by the latest successful or failing run.

The [scheduled workflow](../.github/workflows/benchmarks.yml) uses a single
Ubuntu 24.04 amd64 runner for each comparison, not cross-run hardware timings.
[The standard-library Node runner](../build/benchmark-gate.mjs) compiles both
checkouts first and alternates baseline/candidate order across six rounds,
200 ms per benchmark, GOMAXPROCS=2, cgo disabled and identical Go versions.
It checks the complete case set, required metrics, repetition counts, fixture
node/task counts, and exact approved baseline before comparing.

- Timing regression: candidate median is **over 50% slower**, adds **over
  100 microseconds/op**, and its minimum exceeds the baseline maximum.
- Material timings whose range exceeds 50% of their median, or suspected
  regressions with overlapping ranges, are **inconclusive**, not code regressions.
- Timing below the 100 microsecond floor is reported but not gated. A run with
  no material timing cases is inconclusive, not a timing pass.
- Allocations: median grows over 15%, by over 256 B/op or over one allocation/op
  respectively, with non-overlapping sample ranges. Zero baselines are handled
  explicitly without infinite ratios.
- Exit codes: **0 passed**, **1 confirmed regression**, **2 inconclusive or
  invalid comparison**. Missing/noisy/unsupported evidence cannot turn green;
  environmental/tool failures are distinguished from measured regressions.

Every run retains raw Go JSON samples, medians/ranges, status per metric,
source commits/dirty state, CPU, OS, Go/Node versions and test parameters for
90 days. The 100-request direct/single/multi-router matrix remains a separate
synthetic diagnostic, not a real-model latency gate. The policy is deliberately
insensitive to microsecond-level hosted-runner fluctuations and does not claim
that within-run pairing eliminates every environmental effect.

The [2026-12-17 Go 1.27.5 qualification](https://github.com/dbhaigh/mAIstr0/actions/runs/50110889140)
compared the baseline with candidate `dc09c90` on Ubuntu 24.04 amd64. Across
six rounds per side, all 12 cases passed both allocation checks. Six timings
passed and six were below the timing floor. The workloads and thresholds were
unchanged. The separate synthetic routing matrix also completed successfully.

The 2026-12-18 requalification moved the baseline from `b82e43e` to `cbb42b9`
after [memory-sync paging round two](./performance-evaluation.md#memory-sync-hot-path-round-two-2026-12-18)
improved `BenchmarkMemoryHistoryPageTransfer`. It also added
`BenchmarkMemorySnapshotSplit`, which covers the `SplitSnapshot` push path, to
the memory group. Both runs used the unchanged runner on WSL2 Ubuntu 24.04
linux/amd64 with Go 1.27.5 and Node 22:

- **Old policy, `b82e43e` against `cbb42b9`:** passed. All 12 cases passed
  both allocation checks; five timings passed and seven were below the timing
  floor. The 100K page-transfer median fell from 162.0 to 133.8 ms/op and from
  371.9 to 249.6 MB/op, with non-overlapping ranges. An earlier attempt on the
  same host was inconclusive because the baseline's `BuildSnapshot` timings
  spanned 50.3% of their median, just over the noise limit.
- **New policy, `cbb42b9` against itself:** passed. All 14 cases passed both
  allocation checks; seven timings passed and seven were below the floor.

Thresholds and the existing workloads did not change. These are local paired
runs; the scheduled hosted workflow re-checks the baseline on GitHub's
Ubuntu 24.04 runners.

The 2026-12-18 P10 requalification moves the baseline to `1eff3ee` so the
new intent-dedup benchmark exists in both checkouts. It adds
`BenchmarkShardReconcilerIntentDeduplication`,
`BenchmarkPlanMinimumNodeSet`, the router/slow-stream cases from
`BenchmarkProfileRouting`, and `BenchmarkTransparentRouterStreamingConcurrent100`.
The 100-stream case is a synthetic capacity-boundary diagnostic; its configured
worker and orchestrator capacity are both 100. Benchmark source and policy
thresholds otherwise remain unchanged. On WSL2 Ubuntu 24.04 linux/amd64 with
Go 1.27.5 and Node 22, the six-round self-baseline qualification passed all 31
cases: all 31 passed both allocation checks, 12 timings passed, and 19 were
below the timing floor. Both sides were `1eff3ee`; this verifies the workload
and policy rather than claiming a before/after performance gain. The scheduled
hosted workflow will compare future changes with this pinned baseline.

## Local validation record

Go 1.27.3 validation on 2026-10-26:

- `go build ./...` and `go vet ./...`: passed on Windows and Linux.
- `go test -short -count=1 -timeout=120s ./...`: passed on Windows and Linux.
- `go test -p=1 -count=1 -timeout=180s ./...`: passed on Windows.
- `CGO_ENABLED=0 go build -tags=ubuntu ./...`: passed on Linux.
- Final full race suites passed, run sequentially: Windows
  `.\build\test-race.ps1 -GoTestArgs @('-p=1','-count=1','-timeout=180s','./...')`,
  then Linux `go test -race -count=1 -p=1 -timeout=180s ./...`.
  An initial Windows race attempt timed out in shard-fixture HTTP cleanup,
  without a data-race report. Three isolated lifecycle repetitions passed;
  fixture teardown now stops the orchestrator producer before node HTTP
  fixtures, and the final full suites passed. This does not establish a
  Windows runtime defect or justify ignoring later timeouts.
- All 70 Node tests passed: 61 dashboard, six comparison-tool, three workflow
  policy tests. The synthetic router cleanup regression passed ten repetitions.
- golangci-lint, actionlint, govulncheck, exact GoReleaser v2.15.0 configuration
  checks, and npm audit passed. All 66 generated fixture hashes remained unchanged.
- The actual paired performance runner passed 12 cases, six rounds per side,
  against the approved baseline. Re-evaluating those samples with the final
  stricter invalid-metric/allocation-overlap checks also passed.
- Independent Windows package verification passed two-build/archive
  reproducibility and packaged install/replacement. Linux Go/tar package
  equivalence is recorded in [the preceding acceptance run](./end-to-end-benchmarks.md);
  Linux PowerShell is unavailable locally, so the Ubuntu PowerShell wrapper
  remains a hosted CI check, not a claimed local pass.
- Formatting normalizes checkout CRLF differences plus one existing gofmt
  correction; no production behavior or dependency manifests changed.

These are local results, not hosted Actions or PR dependency-diff review
evidence. Merge protection remains an administrator task; hosted release
publication status must be checked separately.

## 2026-11-30 follow-up: hosted CI was failing

Every hosted run on `main` from 2026-11-01 to 2026-11-30 failed, across five
releases, while local validation on Windows passed. `main` is unprotected, so
nothing blocked the merges. The causes, all now fixed in the working tree:

- **Shared quality checks** stopped at golangci-lint with 141 findings, so the
  later vulnerability and workflow checks never ran. Eighty-five were `ST1005`
  reports for error strings that begin with product names (Claude Code, Codex,
  Gemini CLI, Hermes, Raft); that check is now excluded with a comment in
  [.golangci.yml](../.golangci.yml). The rest were fixed, including findings
  that exist only for Linux or macOS build tags.
- **Linux and macOS tests** failed in three places that a Windows run cannot
  reach. The first is a product defect: a central-update download ran its
  staged file to read the version before making it executable, so central
  updates could not work on Linux or macOS. The other two are test defects
  (Windows-only absolute paths; a build into a redirected home directory).
- **Windows tests** had a consensus test that added voters without tolerating a
  leadership change during the membership change.
- The once-skipped vulnerability scan reported standard-library advisory
  GO-2026-6859; the minimum was raised to Go 1.27.4 at that time. See
  [go.mod](../go.mod) for the current requirement.
- Five documentation links pointed at a heading that had been renamed. The
  link checker existed but was not a CI step; it is now part of **Shared
  quality checks**.

**Follow-up:**

1. Protect `main` and require **Required CI**, as described under
   [Required PR checks](#required-pr-checks). This is the control that would
   have stopped the failures above from merging.
2. The old Go 1.27.3 baseline became inconclusive when the snapshot fixture
   reporting and toolchain changed. See the [Go 1.27.5 baseline](#timing-and-allocation-regression-policy)
   for its replacement. The baseline is deliberately not updated automatically.

To keep this from recurring, [development](./development.md#build-and-test)
documents `build/ci-local.ps1` and `build/ci-local.sh`, which run these gates
locally, including the Linux and macOS lint and a Linux test run through WSL.

## Reproduce locally

Run the [local pre-push checks](./development.md#pre-push-checks) with
`.\build\ci-local.ps1 -Wsl` (Windows) or `./build/ci-local.sh` (Linux/macOS).
The hosted matrix, fuzz jobs and PR dependency review are separate. Individual
checks from the repository root include:

```sh
go build ./...
go vet ./...
go test -short -count=1 -timeout=300s ./...
go test -short -shuffle=on -count=1 -timeout=300s ./...
go generate ./contracts ./internal/scheduler
node --test web/app_test.js build/benchmark-gate.test.mjs build/workflow-policy.test.mjs
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run --timeout=5m
go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.10 -shellcheck= -pyflakes=
go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...
npm --prefix web audit --audit-level=high
```

Formatting must leave `gofmt -l` empty; generation must leave tracked and
untracked fixtures/bundles unchanged. Use `npm --prefix web ci` and
`npm --prefix web run build` for a fresh Linux web checkout. Do not replace
shared cross-platform node_modules just to run a native rebuild; see
[development](./development.md) for local environment constraints.

Full tests and package checks remain the commands in
[development](./development.md) and [package acceptance](./end-to-end-benchmarks.md).
For the paired performance gate on Linux:

```sh
baseline="$(node -p 'require("./build/benchmark-gate.json").baseline_commit')"
git worktree add --detach /tmp/maistr0-baseline "$baseline"
node build/benchmark-gate.mjs build/benchmark-gate.json /tmp/maistr0-baseline "$PWD" /tmp/maistr0-new-comparison
git worktree remove /tmp/maistr0-baseline
```

Use new output/worktree paths and the Linux Go binary in WSL. Create/remove the
worktree with Linux git when measuring in Linux; a Windows gitdir pointer is not
a valid Linux baseline. Existing measurement files are never overwritten.

## Permissions, caching and hardware boundaries

All external actions are pinned to verified upstream commit SHAs with version
comments; monthly [Dependabot](../.github/dependabot.yml) action updates keep pins
reviewable. Go caches are keyed by the resolved toolchain, OS/architecture,
go.mod and go.sum. Only the npm download cache is shared, keyed by lockfile;
node_modules and platform executables are not cached across operating systems.
Cached tests cannot hide a run: Go test commands use `-count=1`.

Workflows default to `contents: read`, checkout never persists credentials, and
aggregate jobs have no permissions. Only the trusted tag-publication job gets
`contents: write`; release tokens are scoped to publish steps, never PR jobs or
test/package jobs. Protect release tags and review workflow/pin changes.

Published targets include Windows amd64, Linux amd64/arm64 and macOS amd64/arm64. The macOS
packages are unsigned and are not notarized. Default/scheduled tests use fake
engines and processes, not accelerator inference or live downloads. Native
Windows vLLM is explicitly unsupported. GPU/NPU combinations, real model
throughput, historical-version upgrade migration, signed/notarized distribution,
and GUI installation are not qualified by these jobs; follow the opt-in
[hardware checklist](./hardware-validation.md). Setup/download/API outages and
unsupported environments must be reported as such, never as test passes.
