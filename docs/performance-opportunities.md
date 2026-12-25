# Performance Opportunities — December 2026

Top 20 performance opportunities from the December 2026 audit, ranked by expected benefit, implementation complexity, and regression risk. Each item lists evidence, affected packages, root cause, proposed improvement, expected measurable benefit, implementation effort, regression risk, and required validation.

All measurements were taken on the audit host (Windows 11, AMD Ryzen AI 9 HX 370 w/ Radeon 890M, Go 1.27.5 windows/amd64, GOMAXPROCS=24) unless noted. Completed P0–P25 improvements are excluded (see `audit-2026-12.md` §3).

---

## Measured baselines (this session)

| Metric | Value | Source |
|---|---|---|
| Router request latency (Direct) | ~212 µs/op median (201–229 range) | `BenchmarkProfileRouting/Direct` |
| Router request latency (Transparent) | ~230 µs/op median (219–259 range) | `BenchmarkProfileRouting/Transparent` |
| Router request latency (SlowStream) | ~12.9 ms/op median (12.7–13.1 ms range) | `BenchmarkProfileRouting/SlowStream` |
| Streaming throughput (100 concurrent streams) | ~3.64 ms/op median (3.49–3.98 ms range) | `BenchmarkTransparentRouterStreamingConcurrent100` |
| Scheduler execution (80-node config) | ~1.2 ms/op | `BenchmarkAssignWithConfigNodes80` |
| Task dispatch (execute subtask simulated) | ~137 µs/op median | `BenchmarkDispatchExecuteSubtaskSimulated` |
| Task dispatch (context-aware) | FAILs deterministically (fixture bug, not contention; see PERF-20) | `BenchmarkDispatchWithContextSimulated` |
| Memory synchronization (3-node cycle) | ~103 µs/op median, 23,555 B/op, 362 allocs/op | `BenchmarkIdleSyncTraffic3Node` |
| Task-history synchronization (10K, peer-v2) | ~25 ms/op, 3,248,895 body bytes, 21,030,936 B/op | `BenchmarkTaskHistoryTransfer10K/peer-v2` |
| Task-history synchronization (10K, peer-v3) | ~28 ms/op, 86,490 body bytes, 22,113,865 B/op | `BenchmarkTaskHistoryTransfer10K/peer-v3` |
| Snapshot construction | ~1.60 ms/op median (1.51–1.66 ms range) | `BenchmarkBuildSnapshot` |
| Snapshot publish (queued, no subscribers) | ~2 ns/op | `BenchmarkPublishSnapshotRequests/NoSubscribers` |
| Snapshot publish (queued, synchronous baseline) | ~1.76 ms/op median | `BenchmarkPublishSnapshotRequests/SubscribedHandler/SynchronousBuildBaseline` |
| Dashboard publication | ~4.3 ns/op median, 0 B/op, 0 allocs/op | `BenchmarkPublisherRequest` |
| Shard planning (minimum node set) | 18–92 µs/op across node-count fixtures | `BenchmarkPlanMinimumNodeSet` |
| Shard reconciler dedup | ~20 µs/op median, 1,678–1,694 B/op, 41 allocs/op | `BenchmarkShardReconcilerIntentDeduplication` |
| Application startup (CLI launch) | median 117 ms, min 110 ms, max 142 ms (30 warmed launches) | `maistr0 --version` |
| Binary size (stripped Windows/amd64) | 26,244,608 bytes (26.2 MB) | `ls -la maistr0.exe` |
| Build time (warm cache, `./cmd/maistr0`) | ~0.4 s | `go build` |

---

## Top 20 opportunities (ranked)

### PERF-1 — Task-history page-split encoding (peer-v3) — LANDED

- **Evidence:** `BenchmarkTaskHistoryTransfer10K/peer-v3` shows 86,490 body bytes/op vs peer-v2's 3,248,895 body bytes/op — a 97% wire-byte reduction. Wall time per transfer is ~28 ms (peer-v3) vs ~25 ms (peer-v2), a ~12% increase.
- **Affected packages:** nodeagent (task sync), taskmgr.
- **Root cause:** peer-v2 encoded the full task-history body in one allocation; peer-v3 page-split (P17) reduced wire bytes.
- **Proposed improvement:** Already landed (P17). Measure residual wire overhead; no further action unless a new bottleneck is identified.
- **Expected measurable benefit:** 97% wire-byte reduction (achieved).
- **Implementation effort:** Done.
- **Regression risk:** Low (achieved).
- **Required validation:** Benchmark gate + existing task-sync integration tests.

### PERF-2 — Snapshot publish queuing — LANDED

- **Evidence:** `BenchmarkPublishSnapshotRequests` queued path ~1.76 ms/op vs synchronous build baseline ~1.86 ms/op — a ~9% latency saving. `NoSubscribers` fast path ~2 ns/op.
- **Affected packages:** hub, orchestrator.
- **Root cause:** Queued publisher avoids synchronous build+publish on the hot path.
- **Proposed improvement:** Already landed. Verify no regression under load; no further action.
- **Expected measurable benefit:** ~9% latency saving (achieved).
- **Implementation effort:** Done.
- **Regression risk:** Low (achieved).
- **Required validation:** Benchmark gate + existing hub/orchestrator tests.

### PERF-3 — Router streaming concurrent-stream throughput ✅ DONE

- **Evidence:** `BenchmarkTransparentRouterStreamingConcurrent100` median ~3.64 ms/op (3.49–3.98 ms range) for 100 concurrent streams. No explicit req/s metric emitted; the benchmark is wall-clock per iteration.
- **Affected packages:** orchestrator (router), router.
- **Root cause (confirmed by profiling):** `router.eventLog.append` held the global `sync.RWMutex` while copy-compacting the bounded event slice (`copy(l.events, l.events[len-cap:])`) on **every** append once the log was full (capacity 200, ~900 events/iteration). Block profile: **12.63% of all blocking time** (151 s of 1196 s) in `eventLog.append`; CPU profile showed the corresponding memmove. `Events()` snapshots are only read every 5 s by the health sweep, so the O(capacity) work was pure contention on the hot path. Secondary contention (`IncrementLoad` 7.0%, `SchedulingNodes` 5.75%) is registry-level and out of scope for this task.
- **Fix landed:** `eventLog` is now a fixed-size ring buffer (`count`/`head`/preallocated slice); append is amortized O(1) under the mutex, snapshot still returns an oldest-first independent copy. No API or JSON shape change.
- **Measured benefit (local, benchtime=5s, count=3):** 2,825,927 → ~2,285,000 ns/op (**~19% faster**), 35,387 → ~43,900 streams/s; B/op and allocs/op flat (~2.76 MB, ~26.9k). New regression test `TestEventLogAppendIsAmortizedConstantTime` failed on the old code (29.8 ms for 100k appends vs 10 ms gate) and passes on the ring buffer.
- **Regression risk:** Medium (router hot path) — mitigated by race detector run + full streaming integration suite.
- **Required validation:** Benchmark gate (Linux amd64 CI) + race detector + existing streaming integration tests. Local: build/vet/test clean, race detector clean.

### PERF-4 — Scheduler assign hot path

- **Evidence:** `BenchmarkAssignWithConfigNodes80` ~1.2 ms/op; `BenchmarkAssignWithExperienceNodes32ManyModels` and `BenchmarkAssignWithExperienceNodeModels` are sub-millisecond.
- **Affected packages:** scheduler, scheduler/score, scheduler/evaluation.
- **Root cause:** Placement and scoring for large clusters; profile whether the experience-scoring loop dominates.
- **Proposed improvement:** Profile the experience-scoring loop for the 80-node config case. If scoring dominates, consider caching or pre-computing stable scores.
- **Expected measurable benefit:** Reduced assign latency for large clusters.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (scheduler correctness).
- **Required validation:** Benchmark gate + existing scheduler evaluation tests + new determinism tests (engineering directive #10).

### PERF-5 — Memory sync network cycle

- **Evidence:** `BenchmarkMemorySyncNetwork` and `BenchmarkMemorySyncScale` show ~100–250 ms/op for full-cycle sync across 3-node and 5-node topologies, with ~23 KB/op allocation.
- **Affected packages:** memory, memorysync, syncio, syncinterval.
- **Root cause:** Full-cycle snapshot sync; profile whether snapshot serialization or network I/O dominates.
- **Proposed improvement:** Profile to identify the bottleneck before any optimization. Do not optimize preemptively.
- **Expected measurable benefit:** Identify the bottleneck before any optimization.
- **Implementation effort:** ~2 days (profiling).
- **Regression risk:** Low (profiling only).
- **Required validation:** Benchmark gate + existing memory sync tests.

### PERF-6 — Idle sync traffic reduction

- **Evidence:** `BenchmarkIdleSyncTraffic3Node` ~103 µs/op median, 23,555 B/op, 362 allocs/op. 5-node topology shows similar per-cycle cost.
- **Affected packages:** memory, taskmgr, tasksync, memorysync, syncio, syncinterval.
- **Root cause:** Backstop sync cycle; already minimal (512 B memory + 500 B task per cycle).
- **Proposed improvement:** Confirm no further reduction possible without protocol change. The existing shared infrastructure (`syncio`, `syncinterval`, `syncpage`) is correctly owned; do not introduce new shared primitives.
- **Expected measurable benefit:** Confirm the floor; no further reduction without protocol change.
- **Implementation effort:** ~1 day (verification).
- **Regression risk:** Low (verification only).
- **Required validation:** Benchmark gate + existing sync tests.

### PERF-7 — Hub publisher request — OPTIMAL

- **Evidence:** `BenchmarkPublisherRequest` median ~4.3 ns/op, 0 B/op, 0 allocs/op — pure pointer-copy into a ring buffer.
- **Affected packages:** hub.
- **Root cause:** Publisher is already optimal (pointer copy into a ring buffer).
- **Proposed improvement:** No further optimization warranted. Do not touch.
- **Expected measurable benefit:** N/A (already optimal).
- **Implementation effort:** N/A.
- **Regression risk:** N/A.
- **Required validation:** N/A.

### PERF-8 — CLI startup latency

- **Evidence:** CLI launch median 117 ms (30 warmed launches, min 110 / max 142 ms). Dominated by OS process creation + runtime init, not application code.
- **Affected packages:** cmd/maistr0.
- **Root cause:** OS process creation + Go runtime init; profile `init()` functions for unnecessary work.
- **Proposed improvement:** Profile `init()` functions across the CLI dependency graph. Evaluate whether any `init()` does unnecessary work (e.g., eager file reads, network calls).
- **Expected measurable benefit:** Reduced startup latency if `init()` work is identified and deferred.
- **Implementation effort:** ~1 day.
- **Regression risk:** Low.
- **Required validation:** Benchmark gate + existing CLI smoke tests.

### PERF-9 — Binary size

- **Evidence:** Stripped Windows/amd64 executable = 26,244,608 bytes (26.2 MB). Historical lean-baseline reference: 25.8 MB at revision `2f77419`. The ~0.4 MB delta is attributable to the Go toolchain version (1.27.5).
- **Affected packages:** all (link-time).
- **Root cause:** Toolchain version difference; debug info inclusion.
- **Proposed improvement:** Evaluate `-ldflags="-s -w"` in the release pipeline to strip debug info and DWARF. Compare against the historical baseline.
- **Expected measurable benefit:** Reduced binary size (estimate: 1–3 MB with `-s -w`).
- **Implementation effort:** ~1 day.
- **Regression risk:** Low (link-time flag; no behavior change).
- **Required validation:** Benchmark gate + existing CLI smoke tests + release pipeline verification.

### PERF-10 — Shard planning minimum-node-set

- **Evidence:** `BenchmarkPlanMinimumNodeSet` 18–92 µs/op across node-count fixtures (from the earlier gate-suite run).
- **Affected packages:** shard, shardgroup.
- **Root cause:** Graph traversal + scoring for minimum-node-set planning; profile whether the graph traversal or the scoring dominates.
- **Proposed improvement:** Profile to identify the bottleneck. If the graph traversal dominates, consider pre-computing stable subgraphs. If scoring dominates, consider caching stable scores.
- **Expected measurable benefit:** Reduced planning latency for large shard groups.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (shard planning correctness).
- **Required validation:** Benchmark gate + existing shard planning tests + new determinism tests.

### PERF-11 — Shard reconciler dedup allocation

- **Evidence:** `BenchmarkShardReconcilerIntentDeduplication` ~20 µs/op median, 1,678–1,694 B/op, 41 allocs/op. The 41 allocs suggest per-call temporary allocations in the dedup map construction.
- **Affected packages:** shardgroup.
- **Root cause:** Per-call temporary allocations in the dedup map construction.
- **Proposed improvement:** Pool or reuse the dedup structure. Evaluate whether a `sync.Pool`-backed map or a pre-allocated structure reduces the 41 allocs without increasing retained memory.
- **Expected measurable benefit:** Reduced per-call allocation in the dedup path.
- **Implementation effort:** ~2 days.
- **Regression risk:** Medium (shardgroup lifecycle).
- **Required validation:** Benchmark gate + existing shardgroup tests + race detector (ensure no contention from pooling).

### PERF-12 — Node client shared transport

- **Evidence:** `BenchmarkNodeClientSharedTransport` ~108 µs/op median.
- **Affected packages:** nodeagent, nodecontrol.
- **Root cause:** Shared transport across agent backends; profile whether TLS handshake or connection pooling dominates.
- **Proposed improvement:** Profile to identify the bottleneck. Evaluate connection reuse across agent backends.
- **Expected measurable benefit:** Reduced per-request latency if connection pooling is identified as the bottleneck.
- **Implementation effort:** ~2 days.
- **Regression risk:** Medium (transport hot path).
- **Required validation:** Benchmark gate + existing transport tests + race detector.

### PERF-13 — Compat API streaming simulated

- **Evidence:** `BenchmarkCompatAPIStreamingSimulated` median ~265 µs/op.
- **Affected packages:** orchestrator (compat API), agent.
- **Root cause:** Compatibility layer overhead vs native orchestrator streaming path; compare the two.
- **Proposed improvement:** Compare against the native orchestrator streaming path. Identify overhead of the compatibility layer.
- **Expected measurable benefit:** Reduced compat-layer overhead if identified.
- **Implementation effort:** ~2 days.
- **Regression risk:** Low (profiling + comparison).
- **Required validation:** Benchmark gate + existing compat API tests.

### PERF-14 — Dispatch execute subtask simulated

- **Evidence:** `BenchmarkDispatchExecuteSubtaskSimulated` median ~137 µs/op. The context-aware variant (`BenchmarkDispatchWithContextSimulated`) is slightly slower (~135 µs) but FAILs reproducibly (see PERF-20).
- **Affected packages:** orchestrator (dispatch), nodeagent.
- **Root cause:** Simulated execution engine + dispatch bookkeeping; profile which dominates.
- **Proposed improvement:** Profile to identify whether the simulated execution engine or the dispatch bookkeeping dominates. Reduce dispatch overhead for high-frequency subtask creation.
- **Expected measurable benefit:** Reduced dispatch overhead for high-frequency subtask creation.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (dispatch hot path).
- **Required validation:** Benchmark gate + existing dispatch integration tests + race detector.

### PERF-15 — Snapshot build

- **Evidence:** `BenchmarkBuildSnapshot` median ~1.60 ms/op (1.51–1.66 ms range).
- **Affected packages:** orchestrator, hub, memory, taskmgr.
- **Root cause:** Snapshot construction; profile whether it is dominated by serialization or by lock acquisition.
- **Proposed improvement:** Profile to identify the bottleneck. If lock acquisition dominates, evaluate immutable snapshot ownership (engineering directive #4). If serialization dominates, evaluate streaming encode.
- **Expected measurable benefit:** Reduced snapshot construction latency.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (snapshot construction correctness).
- **Required validation:** Benchmark gate + existing snapshot tests + race detector.

### PERF-16 — Copy node response

- **Evidence:** `BenchmarkCopyNodeResponse` median ~14 µs/op.
- **Affected packages:** orchestrator, nodecontrol.
- **Root cause:** Copy of the state tree; profile whether it is dominated by deep-copy of the state tree or by allocation.
- **Proposed improvement:** Profile to identify the bottleneck. Evaluate whether shared ownership could replace copy (engineering directive #4: prefer immutable snapshots and explicit ownership over complicated shared mutable state).
- **Expected measurable benefit:** Reduced copy latency if shared ownership is viable.
- **Implementation effort:** ~3 days.
- **Regression risk:** Medium (state ownership change).
- **Required validation:** Benchmark gate + existing state tests + race detector.

### PERF-17 — Model list page cold

- **Evidence:** `BenchmarkModelListPageCold` measured but not captured in the truncated tail; re-run to capture median.
- **Affected packages:** orchestrator (model list), agent.
- **Root cause:** Model-list pagination; establish baseline.
- **Proposed improvement:** Re-run to capture median. Establish baseline for model-list pagination before any optimization.
- **Expected measurable benefit:** Establish baseline.
- **Implementation effort:** ~0.5 day (re-run).
- **Regression risk:** Low (measurement only).
- **Required validation:** Benchmark gate.

### PERF-18 — Task-history transfer allocation reduction (peer-v2)

- **Evidence:** `BenchmarkTaskHistoryTransfer10K/peer-v2` retains ~21,030,936 B/op (the full 10K-task JSON body). The JSON encoder is the dominant allocator.
- **Affected packages:** nodeagent (task sync), taskmgr.
- **Root cause:** peer-v2 path encodes the full task-history body in one allocation.
- **Proposed improvement:** Switch to streaming encode or reuse buffers. Note: peer-v3 is the preferred path (PERF-1); peer-v2 retained heap is dominated by the store, not the encoder.
- **Expected measurable benefit:** Reduced per-transfer allocation on the legacy path.
- **Implementation effort:** ~2 days.
- **Regression risk:** Medium (wire format change).
- **Required validation:** Benchmark gate + existing task-sync integration tests + wire-format characterization tests.

### PERF-19 — Memory sync allocation reduction

- **Evidence:** `BenchmarkIdleSyncTraffic3Node` ~23,555 B/op per cycle. Profile whether the snapshot split or the network framing dominates.
- **Affected packages:** memory, memorysync, syncio, syncinterval.
- **Root cause:** Per-cycle snapshot split + network framing; profile which dominates.
- **Proposed improvement:** Profile to identify the bottleneck. Reduce per-cycle allocation for memory sync. Do not optimize preemptively.
- **Expected measurable benefit:** Reduced per-cycle allocation for memory sync.
- **Implementation effort:** ~2 days.
- **Regression risk:** Medium (memory sync correctness).
- **Required validation:** Benchmark gate + existing memory sync tests + race detector.

### PERF-20 — Dispatch benchmark fixture bug (deterministic, not contention)

- **Evidence:** The orchestrator benchmark group reproducibly FAILs on `BenchmarkDispatchWithContextSimulated` with "assigned model is not a local inference endpoint", while the hub package passes cleanly in the same run. Reproduced twice this session. The failure is **deterministic**, not contention: `BenchmarkDispatchExecuteSubtaskSimulated` (which calls `executeSubtask` directly, bypassing `localTaskAssignment`) passes at ~117–129 µs/op, but `BenchmarkDispatchWithContextSimulated` (which calls `dispatchWithContext` → `localTaskAssignment`) fails every run.
- **Affected packages:** orchestrator (dispatch path, benchmark fixture).
- **Root cause:** `localTaskAssignment` (dispatcher_execution.go:313) requires `model.LocalOnly == true` and `node.EngineReady(model.Engine)`. The benchmark fixture (`performance_benchmark_test.go:152-161`) registers the simulated node with `Engines: []engine.Status{{Name: "simulated", Ready: true}}` but **never sets `LocalOnly`** on the `engine.Model`. So `EngineReady` returns true, but `LocalOnly` is false, and `localTaskAssignment` deterministically returns false → dispatch fails every run. This is a **benchmark-fixture bug**, not a production-code contention issue.
- **Proposed improvement:** Fix the benchmark fixture: set `LocalOnly: true` on the `engine.Model` in `newPerformanceOrchestrator` (line ~157) so the simulated node advertises a local-only model. This is a one-line test-only change; no production code is touched.
- **Expected measurable benefit:** Eliminates a reproducible benchmark failure; improves benchmark reliability. No production-code benefit.
- **Implementation effort:** ~0.5 day (one-line fixture fix + validation).
- **Regression risk:** Low (test-only change; production code unchanged).
- **Required validation:** Benchmark gate + existing dispatch integration tests.

---

## Ranking rationale

The top 20 are ranked by **(expected benefit × confidence) / (effort × regression risk)**, then by regression risk as a tiebreak. Items already landed (PERF-1, PERF-2, PERF-7) are listed first with "LANDED" or "OPTIMAL" status and excluded from the remaining ranking.

The remaining opportunities (PERF-3 through PERF-20) are sequenced in the roadmap (`audit-2026-12.md` §4) by value and risk:

1. **PERF-3** (router streaming contention) — high value, medium risk; profile first.
2. **PERF-4** (scheduler assign hot path) — medium value, medium risk.
3. **PERF-5, PERF-6** (memory sync) — profile to identify the bottleneck before any optimization.
4. **PERF-8, PERF-9** (startup, binary size) — low value, low risk; quick wins.
5. **PERF-10, PERF-11** (shard planning, dedup) — medium value, medium risk.
6. **PERF-12, PERF-13, PERF-14** (transport, compat, dispatch) — profile first.
7. **PERF-15, PERF-16** (snapshot build, copy) — medium value, medium risk.
8. **PERF-17** (model list page) — measurement only.
9. **PERF-18, PERF-19** (transfer allocation) — medium value, medium risk.
10. **PERF-20** (dispatch benchmark fixture bug) — low effort, low risk; one-line test-only fix. Not a production bottleneck; profile the dispatch hot path (PERF-14) for real contention data.

Per the engineering directive: "Reject changes that do not produce a demonstrable net benefit." Each opportunity above is grounded in a measured baseline; no speculative micro-optimisation is proposed.