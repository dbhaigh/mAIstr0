# Open items

The [2026-12-21 review prompt series](./docs/review-prompts-2026-12-21.md)
(P26–P32) is the current outstanding queue: the dispatch benchmark fixture
fix, Phase 9 qualification wiring and tests, the ignored-error audit, the
backend-registration cleanup, router streaming profiling, the orchestrator
struct refactor, and branch housekeeping.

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
