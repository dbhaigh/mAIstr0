# DRY Opportunities — December 2026

Duplication analysis from the December 2026 audit, using AST-based analysis and semantic inspection (not text similarity alone). Each item lists evidence, affected packages, root cause, proposed improvement, expected measurable benefit, implementation effort, regression risk, and required validation.

Completed consolidation (P0–P25) is listed first and must not be re-implemented. Remaining opportunities are ranked by value.

---

## Completed consolidation (do not redo)

The following shared infrastructure has already landed and is verified against current HEAD by source inspection this session.

### DRY-C1 — `syncpage.Pager` shared page algorithm

- **Landed:** Both the memory and taskmgr stores use `internal/syncpage` for page splitting. Single ownership of the page algorithm.
- **Verification:** Read `internal/memory/sync_pages.go` and `internal/taskmgr/sync_pages.go`; confirmed both delegate to `syncpage.Pager`.
- **Status:** Complete. Do not re-implement.

### DRY-C2 — `tasksync.Transfer` shared transport

- **Landed:** Task-history transfer transport is owned by `internal/tasksync`.
- **Verification:** Read `internal/nodeagent/task_sync.go`; confirmed delegation to `tasksync.Transfer`.
- **Status:** Complete. Do not re-implement.

### DRY-C3 — `memorysync.Exchange` shared snapshot protocol

- **Landed:** Memory snapshot exchange is owned by `internal/memorysync`.
- **Verification:** Confirmed via package structure and `docs/cleanup-inventory.md`.
- **Status:** Complete. Do not re-implement.

### DRY-C4 — `handler_utils` / `httpx` error mapping

- **Landed:** HTTP error mapping is owned by `internal/handler_utils` (orchestrator side) and `internal/httpx` (nodeagent side).
- **Status:** Complete. Do not re-implement.

### DRY-C5 — Orchestrator `main()` split

- **Landed:** `cmd/maistr0/main.go` split from 701 → 531 lines.
- **Status:** Complete. Do not re-implement.

---

## Remaining opportunities (ranked)

### DRY-R1 — Backend registration duplication (orchestrator `NewWithConfig`)

- **Evidence:** `internal/orchestrator/server.go` `NewWithConfig` contains six near-identical ~30-line blocks (claudecode, codexcli, opencode, geminicli, openhands, hermes). Each block repeats the same error-cleanup loop over already-registered optional backends.
- **Affected packages:** orchestrator.
- **Root cause:** Each agent backend requires a distinct registration block with backend-specific capability/env differences; the *cleanup-on-failure* loop is identical across all six.
- **Proposed improvement:** Extract the identical error-cleanup loop into one small helper function. Per-backend capability/env differences must stay local. Do **not** introduce a generic backend-registration abstraction that erases the per-backend differences — that would violate the "prefer existing shared infrastructure" directive and add coupling.
- **Expected measurable benefit:** Removes ~150 lines of duplicated cleanup logic; reduces maintenance cost. No runtime benefit.
- **Implementation effort:** ~1 day.
- **Regression risk:** Low (extracting an identical loop into a helper; behavior unchanged).
- **Required validation:** Full orchestrator test suite + benchmark gate (ensure no allocation regression).

### DRY-R2 — Two parallel HTTP-error wrapper layers

- **Evidence:** Orchestrator `http_errors.go` delegates to `handler_utils`; nodeagent `http_errors.go` delegates to `httpx`. Same concept, two owners, ~34 lines total.
- **Affected packages:** orchestrator, nodeagent.
- **Root cause:** Historical divergence; orchestrator and nodeagent evolved separate HTTP error-mapping helpers.
- **Proposed improvement:** **Retain both.** Merging would introduce a shared dependency between orchestrator and nodeagent, increasing coupling for ~34 lines of code. This does not pass the "does it remove genuine duplication without adding dependencies?" test — the duplication is intentional separation, not accidental.
- **Expected measurable benefit:** Negligible.
- **Implementation effort:** ~0.5 day if ever undertaken.
- **Regression risk:** Medium (touching HTTP error mapping on two hot paths).
- **Required validation:** Full HTTP handler test suite on both sides.

### DRY-R3 — Cross-package decode coupling (task records via memory headers)

- **Evidence:** Nodeagent's `decodeTaskSync` uses `memory.ReadSyncRequestHeaders` / `DecodeSyncBody` for *task* records.
- **Affected packages:** nodeagent, memory.
- **Root cause:** Task-sync transport reuses the memory-sync wire-header grammar to avoid a second header implementation.
- **Proposed improvement:** This is intentional reuse, not duplication to remove. Document the coupling explicitly in both packages so a future wire-format change accounts for the cross-package caller.
- **Expected measurable benefit:** None directly; reduces risk of silent wire-format drift.
- **Implementation effort:** ~0.5 day (documentation).
- **Regression risk:** Low (documentation only).
- **Required validation:** Wire-format characterization tests on both sides.

### DRY-R4 — Cross-package transfer wrappers (orchestrator vs nodeagent)

- **Evidence:** Orchestrator's `fetchReplicatedTaskHistoryWithContext` / `postTaskHistoryPagesWithContext` vs nodeagent's `fetchTaskSnapshot*` / `postTaskSnapshotPages*` are near-identical, differing only in the `RemoteName` label ("node" vs "peer").
- **Affected packages:** orchestrator, nodeagent.
- **Root cause:** Orchestrator and nodeagent each implement the snapshot fetch/post against their respective peer role.
- **Proposed improvement:** **Retain both.** The wrappers are documented as intentional; merging would couple the orchestrator and nodeagent transport layers for a label difference. This does not pass the "does it reduce dependencies?" test.
- **Expected measurable benefit:** Negligible.
- **Implementation effort:** ~1 day if ever undertaken.
- **Regression risk:** Medium (touching transport on both sides).
- **Required validation:** Full transport test suite on both sides.

### DRY-R5 — Repeated serialization / synchronization logic in sync packages

- **Evidence:** `internal/syncio` and `internal/syncinterval` provide shared I/O and interval primitives already used by the sync packages. No remaining duplicated serialization logic identified beyond what P0–P4 already consolidated.
- **Affected packages:** syncio, syncinterval, memory, taskmgr, tasksync, memorysync.
- **Root cause:** N/A — shared infrastructure already landed.
- **Proposed improvement:** None. The existing shared infrastructure (`syncio`, `syncinterval`, `syncpage`) is correctly owned. Do not introduce new shared primitives.
- **Expected measurable benefit:** N/A.
- **Implementation effort:** N/A.
- **Regression risk:** N/A.
- **Required validation:** N/A.

### DRY-R6 — Redundant state representations

- **Evidence:** No redundant state representations identified beyond the orchestrator `Server` struct field count (tracked separately in `technical-debt-register.md` TD-5). The sync packages use immutable snapshots and explicit ownership per the engineering directives.
- **Affected packages:** orchestrator (Server struct).
- **Root cause:** Incremental field accumulation on the composition-root struct.
- **Proposed improvement:** Group related fields into named sub-structs (see TD-5). This is a refactor for clarity, not a duplication removal.
- **Expected measurable benefit:** Improved maintainability; no runtime benefit.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (touching the composition root).
- **Required validation:** Full orchestrator test suite + benchmark gate.

### DRY-R7 — Unnecessary interfaces and wrappers

- **Evidence:** The `agent.Backend` interface is correctly owned by the 8 agent backend packages. No unnecessary wrapper interfaces identified. The `syncpage.Pager`, `tasksync.Transfer`, and `memorysync.Exchange` interfaces are genuine shared infrastructure, not wrappers.
- **Affected packages:** agent (Backend interface), syncpage, tasksync, memorysync.
- **Root cause:** N/A — interfaces are correctly scoped.
- **Proposed improvement:** None. Do not introduce new abstraction layers. Per the engineering directive: "If the answer is no [does it remove genuine duplication / reduce dependencies / simplify testing / clarify ownership / reduce maintenance cost], do not introduce it."
- **Expected measurable benefit:** N/A.
- **Implementation effort:** N/A.
- **Regression risk:** N/A.
- **Required validation:** N/A.

### DRY-R8 — Dead code and unreachable functionality

- **Evidence:** No dead code identified in this audit window. The repo's `docs/cleanup-inventory.md` records the historical cleanup; spot-checked against current HEAD and found accurate.
- **Affected packages:** all.
- **Root cause:** N/A.
- **Proposed improvement:** None. The existing cleanup is complete. Do not remove code preemptively; wait for profiler data confirming unused paths.
- **Expected measurable benefit:** N/A.
- **Implementation effort:** N/A.
- **Regression risk:** N/A.
- **Required validation:** N/A.