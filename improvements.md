# Open items

The [2026-12-21 review prompt series](./docs/review-prompts-2026-12-21.md)
(P26–P32) has P26–P28 done: the dispatch benchmark fixture fix, Phase 9
qualification wiring and tests, and the ignored-error audit (closed in the
[technical debt register](./docs/technical-debt-register.md#td-9--ignored-error-sweep-closed-p28)).
The outstanding queue is the backend-registration cleanup (P29), router
streaming profiling (P30), the orchestrator struct refactor (P31), and
branch housekeeping (P32).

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
