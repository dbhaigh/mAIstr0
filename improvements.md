# Open items

The [2026-12-21 review prompt series](./docs/review-prompts-2026-12-21.md)
(P26–P32) has P26–P28 done: the dispatch benchmark fixture fix, Phase 9
qualification wiring and tests, and the ignored-error audit (closed in the
[technical debt register](./docs/technical-debt-register.md#td-9-ignored-error-sweep-closed-p28)).
P29 (backend-registration cleanup) is done: the shared optional-backend
close loop in `NewWithConfig` is extracted into `closeOptionalBackends`;
`server.go` shrinks by 13 net lines and the failure-path error text is
unchanged (suite green, existing registration tests pass unchanged).
P30 (router streaming profiling) is done: measurement-only — the
benchmark is I/O-bound (cgo netpoll + scheduler parking dominate), the
registry lock shows minor contention with no end-to-end hotspot, and
allocations are modest; no fix applied, evidence in
[performance-evaluation.md](./docs/performance-evaluation.md#router-streaming-hot-path-profile-2026-12-26).
P31 (orchestrator struct refactor) is done: the 37 flat `Server` fields are
grouped into five embedded ownership sub-structs; pure refactor, no exported
API change, full suite and gates green (uncommitted, awaiting review).
P32 (repository housekeeping) is done: the merged agents branch and a
stale dependabot branch were deleted, the obsolete benchmark verification
branch was already gone upstream, PR #7 (valid action pin bumps) was rebased
onto main and force-pushed with CI green, the two local gitignored build
binaries were removed, and a stale `wt_head` worktree registration was
cleaned up. No outstanding items remain in this queue.

The [December improvement series through P25](./docs/improvement-prompts-2026-12.md#completed-prompts-p19-to-p25)
has no outstanding implementation prompts. P19–P24 addressed task paging,
sync and dashboard refreshes. The [P25 receiver experiment](./docs/performance-evaluation.md#memory-snapshot-receiver-assembly-2026-12-18)
reduced allocated bytes but retained more memory without a demonstrated
latency gain. No production optimization was retained.

The [scheduler node view follow-up](./docs/performance-evaluation.md#scheduler-node-view-without-telemetry-history-2026-12-19)
removed the extra telemetry-history copy from placement. It measures both
cached selection and selection after load updates invalidate the cache.

See the [lean baseline](./docs/lean-baseline.md) for historical measurements
and ranked follow-up opportunities. The current prompt pack and completed
implementation records are in
[improvement prompts](./docs/improvement-prompts-2026-12.md). The update
lifecycle map is in [update paths](./docs/update-paths.md), and the security
claim-to-test map is in [security claim coverage](./docs/security-claim-coverage.md).
Task-history results, rejected memory-page encoding, and the matched release
binary/startup re-check are recorded in
[performance evaluation](./docs/performance-evaluation.md).

The completed phase plan and historical prompts are in the
[October 2026 archive](./docs/archive/improvements-2026-10.md).
