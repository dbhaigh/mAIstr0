# Technical Debt Register — December 2026

Ranked technical-debt items from the December 2026 audit. Each item lists evidence, affected packages, root cause, proposed improvement, expected measurable benefit, implementation effort, regression risk, and required validation.

Debt is ranked by **(expected benefit × confidence) / (effort × regression risk)**, then by regression risk as a tiebreak. Items already landed in P0–P25 are excluded (see `audit-2026-12.md` §3).

---

## TD-1 — Ignored-error sites in cleanup paths

- **Evidence:** 389 `_ =` sites in production code, concentrated in `internal/orchestrator` (11 files), `internal/nodeagent/supervisor` (9 files), and 5–6 each in `internal/selfupdate`, `internal/memory`, `internal/taskmgr`, `internal/nodeagent`. Sampling shows these are deliberate deferred-close patterns in `Cleanup()` methods, but the count warrants a targeted audit to confirm none silently drop real errors.
- **Affected packages:** orchestrator, nodeagent/supervisor, selfupdate, memory, taskmgr, nodeagent.
- **Root cause:** Go's `defer` with explicit error discard for best-effort cleanup; no lint rule distinguishes deliberate from accidental discards.
- **Proposed improvement:** Audit each site; classify as deliberate deferred-close vs genuine silent error. Add explicit handling (or a documented `//nolint`-style rationale comment) where missing. Consider a CI lint rule that flags new `_ =` in non-test code.
- **Expected measurable benefit:** Eliminates a class of silent-failure bugs; reduces future debugging cost. No direct runtime benefit.
- **Implementation effort:** ~2 days.
- **Regression risk:** Low (adding error checks to existing cleanup paths; behavior unchanged on the happy path).
- **Required validation:** Existing test suite + new unit tests exercising error paths; CI lint rule if added.

## TD-2 — Two parallel HTTP-error wrapper layers

- **Evidence:** Orchestrator `internal/orchestrator/http_errors.go` delegates to `handler_utils`; nodeagent `internal/nodeagent/http_errors.go` delegates to `httpx`. Same concept, two owners, ~34 lines total.
- **Affected packages:** orchestrator, nodeagent.
- **Root cause:** Historical divergence; orchestrator and nodeagent evolved separate HTTP error-mapping helpers.
- **Proposed improvement:** Retain both unless one owner is being touched anyway. Merging would introduce a shared dependency between orchestrator and nodeagent, increasing coupling for ~34 lines of code. **Do not merge** unless a future change already requires touching one of the owners.
- **Expected measurable benefit:** Negligible (code-size reduction only).
- **Implementation effort:** ~0.5 day if ever undertaken.
- **Regression risk:** Medium (touching HTTP error mapping on two hot paths).
- **Required validation:** Full HTTP handler test suite on both sides.

## TD-3 — Cross-package decode coupling (task records via memory headers)

- **Evidence:** Nodeagent's `decodeTaskSync` uses `memory.ReadSyncRequestHeaders` / `DecodeSyncBody` for *task* records — shared header grammar with surprising ownership.
- **Affected packages:** nodeagent, memory.
- **Root cause:** Task-sync transport reuses the memory-sync wire-header grammar to avoid a second header implementation.
- **Proposed improvement:** Document the coupling explicitly in both packages. A future change to either store's wire headers must remember this caller. Do not refactor unless the wire format is being changed anyway.
- **Expected measurable benefit:** None directly; reduces risk of silent wire-format drift.
- **Implementation effort:** ~0.5 day (documentation) if undertaken.
- **Regression risk:** Low (documentation only).
- **Required validation:** Wire-format characterization tests on both sides.

## TD-4 — gofmt CRLF checkout artifact

- **Evidence:** `gofmt -l` flags ~130 files. Root cause: `core.autocrlf=true` produces a CRLF working tree while HEAD blobs are LF. Verified via `git show HEAD:internal/version/version.go` (LF in index, CRLF in working tree).
- **Affected packages:** all (checkout artifact, not code).
- **Root cause:** Git `core.autocrlf=true` on this Windows host.
- **Proposed improvement:** **Do not mass-reformat.** CI on Linux produces LF checkouts where these files are correctly formatted. If a consistent local view is desired, set `core.autocrlf=false` or add a `.gitattributes` with `* text eol=lf`.
- **Expected measurable benefit:** None (cosmetic; CI is already correct).
- **Implementation effort:** ~0 (configuration only).
- **Regression risk:** Low, but mass-reformatting would produce a large noisy diff and is prohibited.
- **Required validation:** `gofmt -l` clean on a Linux CI checkout.

## TD-5 — Orchestrator `Server` struct field count

- **Evidence:** `Server` struct carries ~40 fields; orchestrator imports 44 internal packages (highest fan-in).
- **Affected packages:** orchestrator.
- **Root cause:** Incremental subsystem additions accumulated fields on a single composition-root struct.
- **Proposed improvement:** Group related fields into named sub-structs (e.g., sync, routing, lifecycle) to reduce the flat field count and clarify ownership. This is a refactor, not a behavior change.
- **Expected measurable benefit:** Improved maintainability and testability; no direct runtime benefit.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (touching the composition root).
- **Required validation:** Full orchestrator test suite + benchmark gate (ensure no allocation regression from field regrouping).

## TD-6 — Largest production files (complexity hotspots)

- **Evidence:** `peeridentity/identity.go` (1,510 LOC), `nodecontrol/controller.go` (1,214 LOC), `agent/opencode/backend.go` (1,107 LOC), `agent/geminicli/backend.go` (1,073 LOC), `nodeagent/orchestrator_link.go` (953 LOC).
- **Affected packages:** peeridentity, nodecontrol, agent/opencode, agent/geminicli, nodeagent.
- **Root cause:** Domain logic accumulated in single files as features were added.
- **Proposed improvement:** Split by responsibility once a complexity profiler confirms the hotspots. Do not split preemptively; wait for `gocyclo` data (roadmap Phase 1).
- **Expected measurable benefit:** Reduced cyclomatic complexity in the top functions; improved testability.
- **Implementation effort:** ~2 days per file (estimate; confirm with profiler data first).
- **Regression risk:** Medium (moving code between files within a package is low-risk if the package boundary is unchanged).
- **Required validation:** Package test suite + benchmark gate.

## TD-7 — Dispatch benchmark fixture bug (deterministic, not contention)

- **Evidence:** The orchestrator benchmark group reproducibly FAILs on `BenchmarkDispatchWithContextSimulated` with "assigned model is not a local inference endpoint", while the hub package passes cleanly in the same run. Reproduced twice this session. The failure is **deterministic**, not contention: `BenchmarkDispatchExecuteSubtaskSimulated` (which calls `executeSubtask` directly, bypassing `localTaskAssignment`) passes at ~117–129 µs/op, but `BenchmarkDispatchWithContextSimulated` (which calls `dispatchWithContext` → `localTaskAssignment`) fails every run.
- **Affected packages:** orchestrator (dispatch path, benchmark fixture).
- **Root cause:** `localTaskAssignment` (dispatcher_execution.go:313) requires `model.LocalOnly == true` and `node.EngineReady(model.Engine)`. The benchmark fixture (`performance_benchmark_test.go:152-161`) registers the simulated node with `Engines: []engine.Status{{Name: "simulated", Ready: true}}` but **never sets `LocalOnly`** on the `engine.Model`. So `EngineReady` returns true, but `LocalOnly` is false, and `localTaskAssignment` deterministically returns false → dispatch fails every run. This is a **benchmark-fixture bug**, not a production-code contention issue.
- **Proposed improvement:** Fix the benchmark fixture: set `LocalOnly: true` on the `engine.Model` in `newPerformanceOrchestrator` (line ~157) so the simulated node advertises a local-only model. This is a one-line test-only change; no production code is touched.
- **Expected measurable benefit:** Eliminates a reproducible benchmark failure; improves benchmark reliability. No production-code benefit.
- **Implementation effort:** ~0.5 day (one-line fixture fix + validation).
- **Regression risk:** Low (test-only change; production code unchanged).
- **Required validation:** Benchmark gate + existing dispatch integration tests.

## TD-8 — Task-history transfer retained heap (peer-v2 path)

- **Evidence:** `BenchmarkTaskHistoryTransfer10K/peer-v2` retains ~21,030,936 B/op (the full 10K-task JSON body). The peer-v3 page-split path reduces wire bytes to ~86 KB but retains ~22 MB/op total (dominated by the in-memory task store, not the transfer encoding).
- **Affected packages:** nodeagent (task sync), taskmgr.
- **Root cause:** peer-v2 path encodes the full task-history body in one allocation; peer-v3 page-split already landed (P17) and reduced wire bytes by 97%.
- **Proposed improvement:** For the residual peer-v2 retained heap, switch to streaming encode or reuse buffers. Note: peer-v3 is the preferred path; peer-v2 retained heap is dominated by the store, not the encoder.
- **Expected measurable benefit:** Reduced per-transfer allocation on the legacy path.
- **Implementation effort:** ~2 days.
- **Regression risk:** Medium (wire format change).
- **Required validation:** Benchmark gate + existing task-sync integration tests + wire-format characterization tests.

## TD-9 — Ignored-error sweep (CLOSED, P28)

- **Evidence:** Full-tree audit of `_ =` / `, _ :=` / `if err := ...; err != nil { return err }` error discards across `cmd/` and `internal/` (54 sites in scope).
- **Resolution:** Every site was classified. Recoverable errors were propagated or wrapped; best-effort sites were justified with an inline comment explaining why the failure cannot change the outcome. No silent error swallow remains without justification.
- **Categories resolved:**
  - **Propagated/wrapped:** cleanup failures that affect shutdown correctness (`nodecontrol` agent shutdown, `nodecontrol` peer-close cleanup), recoverable write/flush errors, and `errors.Join` accumulation in relay/cluster close paths.
  - **Justified best-effort:** `os.Exit`-adjacent flush attempts, `CloseWrite` on an already-closing connection, best-effort state clears where a failure does not change the run outcome.
  - **Documented unreachable:** `scheduler.TopologicalSort` `AddEdge` (Validate runs first, so the error is unreachable); `hardware` `Glob` ignores (static literal patterns cannot be malformed); `nodeagent` relay `SetDeadline` on a just-accepted open connection and relay `io.Copy` (proxy termination is normal).
- **Validation:** `go build ./...`, `go vet ./...`, and `go test ./...` all pass. The documentation-only follow-up commit (`4348bed`) is comment-only — verified zero non-comment lines changed.
- **Status:** CLOSED. No further ignored-error work outstanding.
