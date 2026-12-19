# Profile-guided performance evaluation

## Outcome

Retained one production change: [memory page construction](../internal/memory/sync_pages.go)
now holds pointers into the caller's snapshot instead of boxing a copy of every
record into an interface for every page. Only selected records are copied into
the returned, value-typed page. Sorting, legacy sequence synthesis, duplicate
selection, byte accounting, cursor advancement, errors, and watermarks are
unchanged. There are no new dependencies, locks, configuration keys, routes,
wire formats, or storage formats.

On the measured synthetic workload:

- A complete 100,000-record paged serialization took **489.71 -> 292.11 ms**
  per transfer, a **40.4% reduction**. Allocation volume fell
  **1,307,987,144 -> 616,771,420 bytes/transfer**, a **52.8% reduction**;
  allocations fell **7,096,177 -> 4,696,059**.
- The in-process memory-sync HTTP pipeline improved beyond the isolated page
  helper. With 99% of a 10,000-record snapshot already consumed, mean operation
  time was **4.409 -> 3.493 ms**, handler p50 **4.163 -> 3.318 ms**, and handler
  p95 **5.914 -> 4.534 ms**. Throughput was **226.8 -> 286.3 requests/s**.
- In three separate paired, unprofiled resource trials, whole-process CPU
  normalized per transfer fell **0.75571 -> 0.41048 CPU-seconds**. This includes
  harness/setup overhead and is not hardware inference time.
- **Peak resident memory did not consistently improve.** Lower allocation
  volume is not a claim of lower peak RSS or lower retained heap.

Do not extrapolate these numbers to token generation, GPU performance, WAN
latency, or another host. No scheduler algorithm or inference transport was
changed.

## Scheduler assignment

The large-candidate assignment path now keeps its healthy-node list as ordered
pointers into the input snapshot rather than copying each full
`cluster.NodeStatus`. It preserves candidate order, scoring and eligibility,
including first-candidate selection on equal scores. A full healthy-node value
slice is materialized only when an unassignable-subtask error needs NPU
rejection details. Public scheduler signatures and the scorer's stable-snapshot
expectation are unchanged.

On the shared Windows/amd64 host (Go 1.27.3, Ryzen AI 9 HX 370, `-cpu=24`),
10-sample `benchstat` comparison for 1,000 nodes with one model each measured
**452.8 -> 363.7 us/op** (-19.7%), **773.2 -> 147.9 KiB/op** (-80.9%), and
**26 -> 24 allocs/op** (-7.7%). The initial allocation profile attributed
5.98 GB of 7.50 GB sampled allocation to constructing the copied healthy-node
slice. A new 100-node / 10-models-per-node case measured 162.1 us/op,
15.12 KiB/op, and 22 allocs/op after the change; it has no before comparison.
These synthetic candidate scans do not represent production traffic.

The before command was
`go test ./internal/scheduler -run '^$' -bench '^BenchmarkAssignWithExperienceNodeModels$' -benchmem -count=10 -benchtime=200ms -cpu=24`;
the after run used the same flags and also included
`BenchmarkAssignWithExperienceManyModelsPerNode`.

## Evidence and environment

- [Main results and all 260 original samples](./performance-evaluation.json):
  26 benchmark cases, five uninstrumented trials before and after.
- [Paired routing controls](./performance-routing-controls.json): five more
  trials per version, alternating original/optimized compiled binaries.
- [Paired CPU/RSS measurements](./performance-resources.json): three trials per
  version/workload, including all raw resource measurements and timing scope.
- Raw profiles are attached to the engineering session as a profile archive.
  They include exact command manifests, before/after production source,
  benchmark JSON events, CPU/memory/mutex/block profiles, execution traces,
  trace-derived scheduling/synchronization profiles, and text summaries.
  Test binaries remain outside the checkout and are not included in the archive.
  Profiles contain symbol information; trace viewing does not require a binary.
  Instruction-level disassembly requires rebuilding the corresponding binary.

Host: AMD Ryzen AI 9 HX 370, 24 logical CPUs. Comparative measurements used
Go 1.27.3, Linux amd64 under Ubuntu WSL, and benchmark `GOMAXPROCS=2`. The host
was shared, not isolated. Both sides used the same fixtures, toolchain, flags,
and logging policy. Standard-library `httptest`, synthetic engines, controlled
delays, fake managed-engine operations, and temporary stores were used. There
were no model downloads or real inference runs.

Each ordinary case used five one-second uninstrumented trials. Workflow and
persistent-memory workloads used 256 operations per trial to bound retained
task/history state. Separate three-second profiling runs captured CPU,
allocation/retained-heap, execution-trace, mutex, and blocking data together;
instrumented timings are excluded from performance comparisons.

Latency samples use a bounded rolling window of 8,192 observations. Each trial
reports nearest-rank p50/p95/p99; the result file summarizes those trial
quantiles, not pooled samples. For concurrent routing, latency is per request
and throughput counts 16 requests per batch. For memory HTTP, handler latency
excludes client decoding, while operation time/throughput includes it.
The existing complete-transfer benchmark reports mean time and allocations,
not latency quantiles.

The native Windows smoke checks showed coarse/zero sub-millisecond clock
observations. Comparative latency claims therefore use Linux measurements,
not those Windows smoke results. Very small component measurements, especially
idle publication, include appreciable timing-instrumentation overhead.

## Profile coverage

The [profiling runner](../build/profile-performance.ps1) records 14 workload
groups on each side. All 28 traces were parsed successfully, with scheduling
and synchronization profiles and heap-object metrics extracted.

- **Direct inference and transparent non-streaming routing:**
  [routing fixtures](../internal/orchestrator/profile_benchmark_test.go) exercise
  the real mux, selection, capacity reservation, HTTP node client, fake upstream,
  and response handling. Successful responses and reservation release are
  asserted. The benchmark server now initializes the production TTFB/idle
  defaults instead of leaving zero-duration timers; production defaults are
  unchanged. Loopback network/runtime work dominated these profiles; they do
  not justify a new transport abstraction.
- **Slow streaming:** the same router receives four flushed synthetic SSE chunks
  and a terminal event, with a controlled 2 ms header/chunk delay. Profile CPU
  utilization was low relative to wall time; trace scheduling stacks include
  incremental `httpx.StreamWriter.Copy` and the idle-timeout reader. Existing
  disconnect/cancellation/failure cleanup tests remain the correctness gate.
  This is not a real model TTFT measurement.
- **Concurrent heterogeneous routing:** batches of 16 requests across three
  synthetic nodes with capacities 1/2/4, scores 20/50/80, and upstream delays
  3/1/0 ms. Requests must succeed and leave no active reservations. Measured
  latency includes capacity waiting; the queued-planning semantics are retained.
- **Workflow planning, dispatch, retries, and synthesis:** two dependent
  explicit subtasks, a deliberately failing preferred worker, successful retry,
  and a real synthesis request. Each workflow asserts its final output and at
  least one failed attempt. The fixture backoff is 1 ms, **not the production
  retry policy**. Fixed iteration counts prevent unlimited retained task history.
- **Inventory and telemetry:**
  [node benchmarks](../internal/nodeagent/profile_benchmark_test.go) compare
  cached and invalidated 64-model inventories, assert probe counts, and exercise
  CPU/GPU usage recording, runtime-device reconciliation, bounded history, and
  hardware generations. All hardware samples and engine inventories are fake.
- **Dashboard:** the existing `BenchmarkBuildSnapshot` builds/serializes
  100 nodes, four models each, and 50 tasks.
  [Publication benchmarks](../internal/hub/profile_benchmark_test.go) run the real
  publisher with zero, one, and 64 subscribers. Changed approximately 60 KiB
  synthetic frames are drained through every subscription channel. The fixture
  removes the debounce to measure completed publication, not a 25 ms timer;
  it does not simulate browser rendering, slow-client sockets, or SSE framing.
  With zero clients, the builder must never run.
- **Memory:** [memory benchmarks](../internal/memory/profile_benchmark_test.go)
  exercise temporary bbolt reads/writes/repeated merges/incremental snapshots,
  10K/100K page preparation with 0/90/99/100% consumed, and the existing complete
  100K transfer. HTTP adapter/store/header/encoding/decoding benchmarks cover
  0/90/99% consumed for a 10K snapshot and enforce the 1 MiB response budget.
  The HTTP adapter is invoked in process: this excludes socket/TLS costs.
  Complete transfer means serialization of every bounded page, not WAN transfer.
- **Shard planning/lifecycle:** real `shard.Plan` with a synthetic 16 GiB model
  and two nodes with device-memory budgets, then create/stop/start/delete using
  fake managed engines. Persisted groups and capacity reservations must be
  cleaned up. These measurements exclude actual child startup and GPU loading;
  the existing process-level managed-shard integration test covers real fake
  subprocess creation/termination.

## Why this optimization

Before editing, the complete-transfer CPU profile attributed **64.1% cumulative
CPU samples** to `PageSnapshot`. Its allocation profile attributed **85.9%
cumulative allocation space**, including **66.7% directly**, to that function.
The helper rebuilt/boxed the entire snapshot on every page, including records
already covered by the cursor. A 100K transfer consequently allocated about
1.3 GB to serialize about 23.7 MB of paginated JSON.

The retained change removes the per-record interface copy without changing
the shared paging algorithm. It adds no cache, invalidation protocol, union
type, or new state owner. Afterward the full-transfer allocation profile's
direct `PageSnapshot` share was 37.1%, with remaining work in record metadata,
keys, the shared pager, JSON, and GC. These shares are descriptive: different
adaptive iteration counts make aggregate profile totals unsuitable for direct
before/after CPU comparisons.

[Reference-parity tests](../internal/memory/sync_page_parity_test.go) preserve
the old boxed representation as a test oracle and compare every page, cursor,
`more` flag, watermark, and error. Cases include all record kinds, shuffled
inputs, identical sort keys, missing upper bounds, multiple origins, synthesized
and explicit legacy records, empty windows, multiple pages, oversized envelopes/
records, invalid timestamp encoding, and skipped invalid records. Input
snapshots/cursors/watermarks must not change. Existing 64 MiB paging, HTTP,
replication, compatibility, and recovery tests remain enabled.

## Latency, allocation, and resource results

Medians of five trial measurements:

- **First HTTP page (10K records, 0% consumed):** mean 12.542 -> 11.348 ms;
  handler p50 9.820 -> 8.272 ms; p95 11.448 -> 9.630 ms;
  throughput 79.73 -> 88.12 requests/s;
  bytes/op 39,592,990 -> 35,411,564;
  allocations/op 43,595 -> 29,096.
- **HTTP page with 90% consumed:** mean 6.274 -> 5.048 ms;
  p50 5.378 -> 4.328 ms; p95 7.360 -> 5.699 ms;
  throughput 159.4 -> 198.1 requests/s;
  bytes/op 24,868,529 -> 21,698,404;
  allocations/op 33,036 -> 22,033.
- **HTTP page with 99% consumed:** mean 4.409 -> 3.493 ms;
  p50 4.163 -> 3.318 ms; p95 5.914 -> 4.534 ms;
  bytes/op 21,086,593 -> 18,178,104;
  allocations/op 30,312 -> 20,212.
- **Isolated 100K first-page construction/encoding:** mean
  21.324 -> 13.615 ms; p50 20.833 -> 13.161 ms;
  p95 26.992 -> 16.768 ms; bytes/op 57,150,493 -> 27,055,566.
- **Isolated 100K already-consumed window:** mean 16.407 -> 9.178 ms;
  p50 16.066 -> 8.934 ms; p95 20.836 -> 13.833 ms;
  bytes/op 44,007,121 -> 15,206,695. Metadata/key construction remains linear,
  and sorting still examines all records even when the output is empty.
- **Complete 100K transfer:** five before means ranged 483.55-503.54 ms;
  five after means ranged 289.36-293.46 ms. Encoded bytes and record counts
  are unchanged. Throughput derived from the median is approximately
  204K -> 342K records/s.

Paired, fixed-operation resource trials used the already-built original and
optimized binaries without profiling, alternating run order. `/usr/bin/time`
measured the whole process, including setup, one benchmark warmup operation,
GC, and cleanup. CPU is normalized by measured plus warmup operations, so it is
not a pure function-only metric:

- Complete 100K transfers, 20 timed operations plus warmup:
  median **0.75571 -> 0.41048 CPU-seconds/operation**; ranges
  0.74857-0.76571 and 0.40952-0.43762. Median peak RSS
  **175.81 -> 176.10 MiB**: effectively unchanged.
- 99%-consumed HTTP pipeline, 1,000 timed operations plus warmup:
  median **0.00793 -> 0.00642 CPU-seconds/operation**; median peak RSS
  **87.83 -> 85.46 MiB**, but overlapping broad ranges
  50.82-90.47 and 50.70-93.00 MiB do not establish a resident-memory gain.

The instrumented transfer traces observed heap-object peaks of
165.77 -> 163.27 MiB, while the HTTP group observed
**65.02 -> 71.88 MiB**. These whole-process peaks include setup/calibration,
uncollected garbage, and profiling effects; they are not retained live heap.
The transfer's final-GC sampled retained heap was about **1.06 MiB on both
sides**. Allocation churn improved; peak-memory guarantees did not.

## Controls, regressions, and rejected changes

The first sequential matrix showed unrelated direct/transparent routing means
12.2%/8.5% slower afterward, despite neither path calling the changed pager.
Those results are retained in the main data, not discarded. Alternating
original/optimized binaries on the same two workloads produced
**503.85 -> 513.15 us (+1.8%)** for direct routing and
**533.22 -> 530.70 us (-0.5%)** for transparent routing. This supports timing
drift, not a demonstrated pager-caused routing regression; it is not a promise
of identical tails on other systems. Remaining control shifts include inventory
refresh +6.0%, concurrent routing +2.9%, and slow streaming +2.3% in the original
matrix. No improvement is claimed for those paths.

Investigated opportunities and decisions:

1. **Inventory/capability reuse:** generation-keyed snapshots, refresh coalescing,
   and inventory TTLs already exist. Cached reads still clone owned data.
   Do not remove ownership copies or weaken freshness for a microbenchmark gain.
2. **Routing/serialization allocations:** retained only the measured page-copy
   removal. Snapshot JSON is visible in profiles, but hand-written JSON or a new
   dependency is not justified by this run.
3. **HTTP reuse:** existing shared clients/transports remain unchanged. Loopback
   syscall/futex samples are not evidence for changing proxy/TLS/timeouts or
   connection shutdown semantics.
4. **Incremental streaming:** the router already copies incrementally through
   `httpx.StreamWriter` with bounded buffers. Slow-upstream traces predominantly
   wait; no full-response buffering was introduced or removed.
5. **Bounded buffers:** wire pages, request limits, stream buffers, publisher
   request coalescing, and per-subscriber queues are retained. Export snapshots
   and pager metadata still scale with total history; this change does **not**
   make store-side synchronization constant-memory.
6. **Idle/cancellation work:** zero-subscriber publication performs no build.
   Cancellation, terminal-event, capacity-release, and background shutdown
   tests remain the gate; no additional goroutines are introduced.
7. **Coalescing unchanged state:** publisher generation/byte comparison and
   debouncing already handle this. The changed-frame benchmark deliberately
   bypasses deduplication; it is not evidence to remove it.
8. **Persistence batching:** the bbolt workload is I/O-heavy. Combining writes
   would change durability/transaction boundaries; no safe transaction batch
   with demonstrated end-to-end benefit was established.
9. **Contention:** HTTP trace synchronization totals are dominated by idle pool
   workers and benchmark/runtime waiting. Sampled memory-HTTP mutex delay was
   about 18 ms over the entire baseline profiling process, mostly runtime locks.
   Do not interpret summed goroutine wait as queue latency or replace safe locks.
10. **Further scan/key/copy changes:** sorting/filtering earlier could reduce more
    work, but legacy numbering and unstable equal-key duplicate ordering need
    care. Retaining the original record order and pager is safer than introducing
    speculative cache/index logic. Store-side indexed pagination is future work,
    not part of this optimization.

## Reproduction

Use PowerShell 7 and the repository's Go toolchain. Choose output outside the
checkout; the runner refuses to overwrite an existing measurement manifest.
Capture before applying one change, then capture after:

```powershell
.\build\profile-performance.ps1 -OutputDirectory "$env:TEMP\maistr0-perf-before" -Mode Both
# Apply one logical change.
.\build\profile-performance.ps1 -OutputDirectory "$env:TEMP\maistr0-perf-after" -Mode Both
.\build\compare-performance.ps1 `
  -BeforeDirectory "$env:TEMP\maistr0-perf-before" `
  -AfterDirectory "$env:TEMP\maistr0-perf-after" `
  -OutputFile "$env:TEMP\maistr0-perf-comparison.json"
```

For this run, both captures additionally used `-WslDistribution Ubuntu` and
`-GoExecutable` pointing to the installed Linux Go 1.27.3 binary.
Substitute your installed Linux Go path. `--exec` preserves regex arguments
without invoking a shell. Use `-Workloads memory-http,sync-page,sync-transfer`
for a focused capture. `-Mode Analyze` extracts summaries from existing traces.
Binary trace-to-pprof output is copied directly from the child stdout stream,
not through PowerShell text redirection.

The manifest records each exact `go test` command. Its common flags are:
`-p=1 -run=^$ -bench=<selector> -benchmem -cpu=2 -timeout=180s`;
baseline adds `-count=5 -benchtime=1s -json`; profiling adds CPU/memory/trace/
mutex/block output flags, a 64 KiB memory sampling rate, mutex fraction 1,
block sampling rate 1,000 ns, and an out-of-tree test binary. Fixed workloads
use `-benchtime=256x`. Do not use the profiling log as the uninstrumented baseline.
The comparison script reconstructs fragmented Go JSON output, requires matching
workload/environment metadata and repetition counts, and preserves every sample.

Inspect an extracted profile without its original test binary:

```sh
go tool pprof -top before/sync-transfer-cpu.pprof
go tool pprof -top -sample_index=alloc_space before/sync-transfer-memory.pprof
go tool pprof -top -sample_index=inuse_space after/sync-transfer-memory.pprof
go tool trace after/slow-stream-trace.out
```

The resource trials used `/usr/bin/time` with
`-f '{"user_seconds":%U,"system_seconds":%S,"elapsed_seconds":%e,"max_rss_kib":%M}'`
and the original/optimized saved test binaries. Common binary flags were
`-test.run=^$ -test.benchmem -test.count=1 -test.cpu=2 -test.timeout=180s`;
complete-transfer selector `^BenchmarkMemoryHistoryPageTransfer$/^100K$` used
`-test.benchtime=20x`, and HTTP selector
`^BenchmarkProfileMemorySyncHTTP$/^99PercentConsumed$` used
`-test.benchtime=1000x`. Three trials alternated version order. Routing control
trials used `go tool test2json` with the direct/transparent saved binaries,
one-second benchmark duration, and five alternating-order trials.

## Validation

Passed after the production change:

- `go build ./...`
- `go vet ./...`
- `go test -p=1 -count=1 -timeout=120s ./...` on native Windows.
- `node --test web\app_test.js`: 58 passed.
- Focused memory-page reference/error/HTTP tests.
- Linux race tests of every new benchmark fixture with `-benchtime=3x`.
- Full Linux/WSL `go test -race -count=1 -p=1 -timeout=180s ./...`.
- Full native Windows race suite through
  `.\build\test-race.ps1 -GoTestArgs @('-p=1','-count=1','-timeout=180s','./...')`.
- `go generate ./contracts ./internal/scheduler`: no fixture drift.
- `go mod tidy -diff`: no dependency drift.
- `git diff --check`: no whitespace errors.
- Native/WSL profiling-runner smoke tests, including paths containing spaces,
  binary trace conversion, result shape checks, and the no-overwrite guard.

`golangci-lint` was unavailable in the native/WSL PATH and standard Go binary
directories; it was not installed for this phase. Build, vet, correctness, and
both full race suites passed independently.

The Windows compiler preflight detected DLL shadowing by installed applications;
the repository helper put MinGW's directory first for that process only. No
global environment changes or toolchain installation were made. Unlike earlier
environment limitations, the native Windows race suite actually passed here.
Windows and WSL networking tests were not run concurrently.

## Hot-path follow-up (2026-10-26)

The existing profiling runner was extended with an isolated cache-invalidated
bbolt snapshot,
router candidate-selection, and router-header benchmarks. Captures used the
runner's existing snapshot, publication, sync-page, full-transfer, and
transparent-routing workloads. Baseline and after runs each used ten
`-benchmem` samples (`-benchtime=200ms`, `-cpu=2`) and three-second CPU/heap
profiles on Windows/amd64, Go 1.27.3, AMD Ryzen AI 9 HX 370. Results below use
the pinned `benchstat` command
`go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261009192801-be2c69fb417e`.
Profiles and raw samples were analyzed outside the checkout; no profiling
artifacts or temporary binaries are committed.

### Changes retained

- **Memory page keys:** the CPU profile showed `PageSnapshot` and
  `fmt.Sprintf` in the full-transfer path. Replacing only the fixed-width
  experience-key formatting with `strconv.AppendUint` preserves its exact
  `experience:%020d` sort key. `MemoryHistoryPageTransfer/100K` improved
  **320.9 -> 254.0 ms/op (-20.86%, p<0.001)**; allocations fell
  **4.696M -> 2.402M/op (-48.85%)** and bytes fell **588.2 -> 570.7 MiB/op
  (-2.98%)**. Encoded snapshot size remained **23,666,798 bytes**.
  `ProfileSyncPage` geometric-mean time improved **28.23%** across the 10K
  and 100K cursor positions. The fixed-width key is compared to the prior
  format in a unit test; page parity and sync contract tests remain unchanged.
- **Router candidate filtering:** the allocation profile implicated repeated
  model-slice clones in `assignRouterRequest`. Filtering the already-cloned
  scheduler-node model slice in place reduced candidate-selection time
  **59.35 -> 52.88 us/op (-10.90%, p<0.001)** and bytes
  **191.8 -> 151.8 KiB/op (-20.86%)**. Allocation count moved
  **694 -> 662/op (-4.61%)**. A regression test verifies the registry's
  original model inventory remains intact. The transparent end-to-end route
  control showed no significant time change (**85.46 -> 84.54 us/op,
  p=0.631**) and slightly fewer bytes/allocations.
- **Router header normalization:** the isolated profile attributed most CPU
  to `copyRouterHeaders`, `CanonicalMIMEHeaderKey`, and `strings.Split`.
  Parsing connection tokens with `strings.Cut` and stack-backed storage
  removed the per-call token map and split slices. The typical-header case
  improved **519.5 -> 443.3 ns/op (-14.68%, p<0.001)**. With connection
  tokens, it improved **519.0 -> 471.9 ns/op (-9.07%, p<0.001)**,
  **5 -> 4 allocs/op (-20%)**, and **96 -> 64 B/op (-33.33%)**. Header
  forwarding tests cover dynamic connection-specific fields and fixed
  hop-by-hop fields.

### Memory-page key follow-up (2026-10-31)

The 100K allocation profile still showed repeated `experiencePageKey`
formatting while `PageSnapshot` rebuilt sort records for each page. The shared
pager now accepts value-based key comparison; memory pages compare the existing
lexical keys without allocating strings, and format a key only for an
oversized-record error. Tests compare typed key ordering against the original
formatted keys, including embedded separators, while page parity and error
behavior remain covered.

On Darwin/arm64 (Apple M6, Go 1.27.3), ten samples with `-benchtime=3x`
measured `MemoryHistoryPageTransfer/100K` at **152.6 -> 122.9 ms/op
(-19.43%, p<0.001)**, **2.4019M -> 101.9K allocs/op (-95.76%, p<0.001)**,
and **570.7 -> 500.5 MiB/op (-12.30%, p<0.001)**. The encoded snapshot
remained **23,666,798 bytes**. These before/after samples were collected on
the same host; they are not directly comparable to the earlier Windows
measurements above.

### Measured, not changed

- **Dashboard snapshot construction/encoding and publication:** the CPU
  profile attributed 59% cumulative samples in `BenchmarkBuildSnapshot` to
  JSON struct encoding; publication profiles also showed frame cloning and
  encoding. But the before/after control showed no significant change:
  `BuildSnapshot` **528.8 -> 526.7 us/op (p=0.529)** with unchanged
  **1,626 allocs/op**; one-subscriber publication was
  **35.74 -> 36.03 us/op (p=0.481)**. No generation-counter shortcut was
  added: the snapshot combines independently mutable registry, task,
  discovery, memory, routing, and pipeline state, and there is no complete
  shared generation signal to prove that a snapshot can be skipped. Hashing
  the materialized fields would still walk that state. The browser-side
  stringify/hash signature is not covered by the Go profiling workload, so
  it was not changed speculatively.
- **Full bbolt snapshot scan/sort:** `loadSnapshot` dominated allocation
  samples, with JSON record decoding prominent in CPU samples. The new
  13,000-record benchmark measured **14.31 -> 14.40 ms/op (p=0.247)**,
  **18.18 MiB/op**, and **28,180 allocs/op**, with no significant change.
  No key-only scan, sort, or cache change was justified by this comparison.
- No `sync.Pool` was introduced. The measured wins came from avoiding
  unnecessary temporary formatting and slices; retained-object profiles did
  not establish a reusable-buffer or retained-heap problem. No statistically
  significant regression appeared in the snapshot, publication, or
  transparent-routing controls.

Reproduce the comparison with two fresh output directories and the same
workload list, then pass each matching `*-bench.txt` pair to the pinned
`benchstat` command. The runner captures CPU, allocation-space, and
in-use-heap profiles for each selected workload:

```powershell
.\build\profile-performance.ps1 -OutputDirectory "$env:TEMP\maistr0-hotpaths-before" `
  -Mode Both -Workloads @('snapshot', 'publication', 'memory-snapshot', 'sync-page',
  'sync-transfer', 'transparent', 'router-selection', 'router-headers') `
  -Repetitions 10 -BenchTime 200ms -ProfileTime 3s
```

The Linux race run was unavailable: the available Ubuntu WSL distribution has
no Go executable, and no toolchain was installed for this task.

### Large memory sync allocation follow-up

The page-transfer path now reuses its local record slice as pager scratch and
counts each record's JSON size with a reusable encoder instead of retaining a
fresh `json.Marshal` byte slice. `snapshotSince` uses watermark deltas only as
bounded capacity hints; record filtering still follows `recordIsNewer` (since
replaced by the equivalent `watermarkFilter`; see
[round two](#memory-sync-hot-path-round-two-2026-12-18)). An
all-zero request watermark takes an equivalent full-copy path because every
record qualifies. Unsupported peer versions still use the existing full
snapshot fallback.

On Windows/amd64 with Go 1.27.3 (AMD Ryzen AI 9 HX 370), ten samples at
`-benchtime=200ms -cpu=2` showed the following allocation changes versus the
baseline. `benchstat` reported `p<0.001` for each changed allocation metric:

- **100K complete page transfer:** **101.865K -> 1.837K allocs/op (-98.20%)**
  and **500.5 -> 354.7 MiB/op (-29.13%)**. The serialized snapshot remained
  **23,666,798 bytes**. This benchmark assembles and JSON-marshals every
  bounded page in process; it does not measure task-history HTTP or network
  transfer.
- **100K `snapshotSince`, 0% consumed:** **148.38 -> 25.18 MiB/op (-83.03%)**
  and **32 -> 3 allocs/op (-90.62%)**.
- **100K `snapshotSince`, 90% consumed:** **12.974 -> 2.524 MiB/op (-80.55%)**
  and **22 -> 3 allocs/op (-86.36%)**.
- **100K `snapshotSince`, 99% consumed:** **901.3 -> 264.2 KiB/op (-70.68%)**
  and **14 -> 3 allocs/op (-78.57%)**.
- **100K `snapshotSince`, 100% consumed:** unchanged at **256 B/op and
  2 allocs/op**.

Wall-time results were not consistent across runs on this shared Windows host,
so no latency improvement is claimed. The latest separate comparison measured
the 100K page transfer at **201.8 -> 456.3 ms/op (+126%, p<0.001)**, while
another run of the same final code measured **272.8 ms/op**; an earlier
unchanged-path control also had high variance. For 100K `snapshotSince`, the
latest comparison measured **19.384 -> 8.963 ms/op (-53.76%)** at 0% consumed,
**2.241 -> 3.350 ms/op (+49.51%)** at 90%, **951.1 us -> 2.715 ms/op
(+185.46%)** at 99%, and **849.9 us -> 2.685 ms/op (+215.90%)** at 100%.
These timings were flagged as a potential regression pending a controlled
re-run; the stable allocation/byte reductions above were the measured gains.

**Resolved 2026-12-18: no timing regression.** The change's parent `efd09b4`
and `dd846fc` were re-measured on WSL2 Ubuntu 24.04 linux/amd64 (Go 1.27.5,
same CPU), interleaving the two builds over six rounds at
`-benchtime=200ms -cpu=2`. `MemoryHistoryPageTransfer/100K` improved
**222.0 -> 178.4 ms/op (-19.67%, p=0.009)**; 10K was unchanged (p=0.180).
100K `snapshotSince` improved **27.134 -> 8.616 ms/op (-68.24%, p=0.002)** at
0% consumed and **2.364 -> 1.144 ms/op (-51.62%, p=0.002)** at 90%, and was
unchanged at 99% (p=0.180) and 100% (**904.7 -> 903.7 us/op**, p=0.699). The
10K cases improved at 0%, 90% and 99% and were unchanged at 100% (p=0.132).
The B/op and allocation reductions matched the figures above. The Windows
slowdowns were host noise, not a property of the change.

The after measurements are reproducible with:

```powershell
go test ./internal/memory -run '^$' -bench '^BenchmarkMemoryHistoryPageTransfer/100K$' `
  -benchmem -count=10 -benchtime=200ms -cpu=2
go test ./internal/memory -run '^$' -bench '^BenchmarkSnapshotSince$' `
  -benchmem -count=10 -benchtime=200ms -cpu=2
```

### Orchestrator and node snapshot allocation follow-up

The orchestrator now avoids building a node lookup map when there are no shard
plans and stores dashboard inventory entries by value. Registry snapshots batch
model, tag, and protocol clones while retaining the existing defensive-copy
behavior, including nil versus empty slices and append isolation. The node agent
serializes a read-only view of its copy-on-replace peer slice; `Agent.Peers()`
continues to return a separate top-level slice. SSE fields and JSON frame sizes
did not change, and the queued publisher implementation was not changed.

Ten unprofiled samples on Windows/amd64 with Go 1.27.3 (`-benchtime=200ms
-cpu=2`) were compared with `benchstat`:

- **Orchestrator `BuildSnapshot`** (100 nodes, four models each, 50 tasks):
  **591.2 -> 514.8 KiB/op (-12.91%, p<0.001)** and
  **1,624 -> 619 allocs/op (-61.88%, p<0.001)**. Frame size remained
  statistically unchanged (**p=0.721**). Time was also statistically
  unchanged (**p=0.075**).
- **Synchronous publication baseline:** **791.5 -> 714.0 KiB/op
  (-9.79%, p<0.001)** and **1,644 -> 642 allocs/op (-60.95%, p<0.001)**.
- **Queued publisher request:** remained at **0 B/op and 0 allocs/op**;
  request time was statistically unchanged (**p=0.481**). The no-subscriber
  publish path also remained allocation-free.
- **Node-agent `BuildSnapshot`** (same 100-node/four-model/50-task fixture):
  **317.1 -> 248.7 KiB/op (-21.57%, p<0.001)** and
  **457 -> 456 allocs/op (p=0.001)**. The **145.2 KiB** frame size was
  statistically unchanged (**p=0.833**). Time was statistically unchanged
  (**p=0.481**).
- The isolated 100-node registry `All` benchmark (one model per node) reduced
  **501 -> 204 allocs/op (-59.28%, p<0.001)**; allocated bytes rose slightly,
  **99.94 -> 100.75 KiB/op (+0.81%, p<0.001)**. This microbenchmark does not
  show a byte reduction for the registry helper by itself.

Only allocation reductions are claimed for the snapshot paths. Timing varied
between identical comparisons: synchronous publication was statistically
unchanged in one run (**p=0.190**) and measured **804.0 -> 782.3 us/op
(-2.69%, p=0.002)** in this final run. The after profiles show JSON encoding
and task deep copies are still substantial costs; they were left intact to
preserve frame ownership and task snapshot isolation. The benchmark fixture is
synthetic and does not include inference or network latency.

Reproduce the after measurements with:

```powershell
go test ./internal/orchestrator -run '^$' `
  -bench '^(BenchmarkBuildSnapshot|BenchmarkPublishSnapshotRequests)$' `
  -benchmem -count=10 -benchtime=200ms -cpu=2
go test ./internal/nodeagent -run '^$' -bench '^BenchmarkBuildSnapshot$' `
  -benchmem -count=10 -benchtime=200ms -cpu=2
go test ./internal/cluster -run '^$' `
  -bench '^BenchmarkRegistrySnapshot100Nodes/All$' `
  -benchmem -count=10 -benchtime=200ms -cpu=2
```

## Memory-sync hot path round two (2026-12-18)

Handoff item P9 profiled `PageSnapshot`, `SplitSnapshot`, and `snapshotSince`
at `be5d816` on WSL2 Ubuntu 24.04 linux/amd64 (Go 1.27.5, AMD Ryzen AI 9
HX 370). In the 100K page transfer, `PageSnapshot` accounted for 57% of CPU.
Every page rebuilt a boxed sort record for every snapshot record, including
records earlier pages had already sent, and sorted all of them again. Record
construction allocated about 5.6 MB per page, and growing the page's output
slices was the next-largest allocation site. `SplitSnapshot`, which the
node-agent push path reaches through `memorysync.MarshalPages`, called
`PageSnapshot` once per page, so it sorted the whole snapshot once per page.
Peer GET pages from bbolt stores use the indexed `loadPageSnapshot` and are
unchanged; `PageSnapshot` serves in-memory stores and the split path.

### Changes retained

- **Exact-size pages:** `snapshotPage` counts record kinds and allocates each
  output slice once. Empty kinds remain non-nil and still encode as `[]`.
- **Filter before sorting:** `snapshotPageRecords` builds sort records only
  for the page window. Records at or below the cursor or above the upper bound
  are ones `syncpage` skips, and cursors only grow, so dropping them before
  the sort cannot change a page. Legacy records (empty origin or sequence 0)
  are always kept because their synthetic sequences number the complete legacy
  set. Records whose literal origin is `legacy` are not upper-filtered because
  `syncpage` raises that bound to cover the numbered legacy records. A
  count-then-append variant was measured first; its second walk over the large
  `Experience` values regressed `ProfileSyncPage/100000/0` by 12.65%. The
  retained single pass uses `estimateSnapshotDelta` as its capacity hint.
- **Sort once per split:** `syncpage.Pager` separates sorting from page
  filling and starts each page at the record where the previous page stopped,
  with the carried cursor. Every earlier record was either sent (so it is at
  or below the cursor) or out of bounds, so a stateless call skips it as well;
  the record that overflowed the previous page is considered first.
  `SplitSnapshot` uses the pager and keeps its no-progress guard.
- **`snapshotSince` origin cache:** `watermarkFilter` replaces
  `recordIsNewer` with the same predicate: legacy records always qualify, and
  other records need `sequence > watermarks[origin]`. It caches the last
  origin's watermark because snapshot records cluster by origin. The loops
  index the source slices instead of copying records they skip.

`syncpage.Record` now uses the record's input position as a final sort key.
Exact duplicates (same origin, sequence, and entity key) used to resolve in
whatever order the unstable `sort.Slice` produced; only the first is sent,
because the others are then at or below the cursor. They now resolve in input
order, independent of the sort algorithm and of pre-filtering. Stores keep
entity keys unique, so production snapshots do not contain such duplicates.
Watermarks, cursors, page boundaries, the wire format, the mixed-version
fallback, and the `internal/memorysync` Exchange transport are unchanged.

New tests compare the pager with repeated stateless calls, pin the
exact-duplicate tie order, compare `SplitSnapshot` with the stateless
`PageSnapshot` loop, and cover alternating origins in `snapshotSince`. Each
was checked to fail when the behavior it guards was deliberately broken.
Existing parity, characterization, and contract tests are unchanged. The new
`BenchmarkMemorySnapshotSplit` measures `SplitSnapshot` plus `json.Marshal`
of each 1 MiB page.

### Results

Ten rounds alternated prebuilt `be5d816` and candidate test binaries at
`-benchtime=200ms -cpu=2`, compared with the pinned `benchstat`. Every change
listed is p<0.001 (n=10) unless marked unchanged.

| Benchmark | Time/op | B/op | allocs/op |
|---|---|---|---|
| `MemoryHistoryPageTransfer/10K` | 12.20 -> 10.80 ms (-11.50%) | 24.20 -> 17.45 MiB (-27.91%) | 237 -> 191 (-19.41%) |
| `MemoryHistoryPageTransfer/100K` | 164.0 -> 132.2 ms (-19.38%) | 354.7 -> 238.1 MiB (-32.89%) | 1,816 -> 1,462 (-19.49%) |
| `MemorySnapshotSplit/10K` | 12.11 -> 9.34 ms (-22.90%) | 18.34 -> 10.90 MiB (-40.56%) | 191 -> 120.5 (-36.91%) |
| `MemorySnapshotSplit/100K` | 171.05 -> 82.27 ms (-51.90%) | 246.64 -> 64.10 MiB (-74.01%) | 1,198 -> 548 (-54.26%) |
| `ProfileSyncPage/100000/0` | unchanged (p=0.684) | 15.62 -> 13.47 MiB (-13.74%) | 79 -> 64 (-18.99%) |
| `ProfileSyncPage/100000/90` | 7.610 -> 4.943 ms (-35.04%) | 15.62 -> 7.96 MiB (-49.01%) | 79 -> 63 (-20.25%) |
| `ProfileSyncPage/100000/99` | 4.489 -> 1.441 ms (-67.90%) | 7.62 -> 1.71 MiB (-77.51%) | 68 -> 56 (-17.65%) |
| `ProfileSyncPage/100000/100` | 3,263 -> 373.1 us (-88.57%) | 5,474 -> 1.54 KiB (-99.97%) | 23 -> 19 (-17.39%) |
| `SnapshotSince/100K/0` | unchanged (p=0.315) | unchanged | unchanged |
| `SnapshotSince/100K/90` | 1,133.8 -> 831.1 us (-26.70%) | unchanged | unchanged |
| `SnapshotSince/100K/99` | 879.4 -> 309.3 us (-64.83%) | unchanged | unchanged |
| `SnapshotSince/100K/100` | 864.3 -> 265.5 us (-69.28%) | unchanged | unchanged |

`ProfileSyncPage` rows are the 100K-record page request at 0%, 90%, 99%, and
100% consumed. Its p99 request latency at 100% fell **12,269.5 -> 700.6 us
(-94.29%)**. The 10K cases moved in the same direction: page requests improved
9.40%, 28.24%, 66.66%, and 90.10% across those positions, and
`snapshotSince` was unchanged at 0% (p=0.143) and improved 47.64%, 74.79%, and
80.34% at 90%, 99%, and 100%. The encoded snapshot remained **23,666,798
bytes**. `snapshotSince` allocations are dominated by its output, so its
B/op and allocs/op did not change. B/op is bytes allocated per operation, not
peak or retained heap; no peak-memory claim is made.

### Rejected or deferred

- **Page-buffer reuse in the pager:** reusing one page slice across calls cut
  `MemorySnapshotSplit` B/op by 7.65% and allocs/op by 60%, but time was
  unchanged (p=1.000 and p=0.180). It also requires callers to treat each page
  as valid only until the next call; the pager parity test, which keeps every
  page, failed on exactly that aliasing. It was reverted.
- No `sync.Pool` was added; no retained-scratch problem was measured.
  `sort.Slice` was kept because sorting no longer appears in the split
  profile.
- **Remaining cost:** after-profiles of the split path attribute about 40% of
  CPU to sizing each record with the JSON size encoder and 38% to the final
  `json.Marshal` of each page, so every record is encoded twice. Removing that
  changes how page bytes are produced and is left as a follow-up.
- Task-history push splitting was outside P9's scope and has since been
  optimized with `syncpage.Pager`; see
  [the task-history measurement](#task-history-push-page-splitting-2026-12-18).

Reproduce against a baseline worktree by alternating the two checkouts and
passing the combined outputs to the pinned `benchstat` command:

```sh
go test ./internal/memory -run '^$' \
  -bench '^(BenchmarkMemoryHistoryPageTransfer|BenchmarkMemorySnapshotSplit|BenchmarkSnapshotSince|BenchmarkProfileSyncPage)$' \
  -benchmem -count=1 -benchtime=200ms -cpu=2
```

## Shard reconciler and streaming gate (2026-12-18)

P10 adds benchmark coverage without changing production behavior or the gate's
regression thresholds:

- `BenchmarkShardReconcilerIntentDeduplication` releases eight concurrent
  identical `EnsureRequirement` calls against a controlled 1 ms provisioner
  attempt and asserts one provisioner call per batch. Six WSL2 Ubuntu 24.04
  linux/amd64 samples with Go 1.27.5 and `-cpu=2` measured 1.134–1.154 ms/op,
  1,530–1,593 B/op, and 41 allocs/op.
- `BenchmarkPlanMinimumNodeSet` covers both Llama.cpp RPC and vLLM placement,
  8/16/20 candidate nodes, and both fitting-subset and refused workloads.
  This measures the smallest-fitting-node-set planner path already present in
  `internal/shard`.
- `BenchmarkProfileRouting` covers direct, transparent, and slow SSE streaming
  through the synthetic router; the direct case uses the Ollama prompt payload
  rather than the chat payload. `BenchmarkTransparentRouterStreamingConcurrent100`
  measures batches of 100 simultaneous streams on one synthetic node with
  orchestrator and node capacity both set to 100. It has no configured
  per-client limit, checks that every response succeeds, and reports throughput.

The 100-stream case was re-run on the same WSL2 Linux host with
`-benchmem -count=10 -benchtime=200ms -cpu=1`: all ten samples completed with
HTTP 200 responses and no 502. Median batch time was 8.043 ms (about 12,434
streams/s). A separate ten-run `-benchtime=1x` smoke also passed all batches.
This does not erase the earlier shared Windows-host run at `2f77419`, where
two of ten sustained samples returned router 502 and the compatibility-stream
benchmark failed with a local connection-refused error. The Windows result
was not reproduced on Linux, and the synthetic one-node benchmark is not
evidence of a universal 100-stream product limit.

There is no fixed router concurrency promise of 100: real dispatch capacity
depends on configured global concurrency and current node-advertised capacity.
The optional `router_max_concurrent_per_client` is a separate, explicit
per-client cap; when enabled it rejects over-limit requests with 429 for the
duration of an SSE stream. A router 502 means a failed attempt exhausted
compatible candidates, not that a documented 100-stream limit was reached.
See [router controls](./configuration.md#router-controls) for the distinction.
These results characterize the benchmark fixture and retain the historical
Windows failures as a host-sensitive diagnostic rather than a capacity claim.

## Task-history push page splitting (2026-12-18)

`tasksync.Transfer.Dispatch` calls `taskmgr.SplitTasks` before marshaling and
posting task-history pages. Previously, `SplitTasks` called stateless
`PageTasks` for every page, rebuilding the record slice and sorting the full
snapshot each time. It now constructs the records once and uses the existing
`syncpage.Pager`, following `memory.SplitSnapshot`. `PageTasks` remains
stateless for independently requested GET pages. Tests compare split pages and
their JSON with the repeated-`PageTasks` reference across multiple origins,
legacy records, duplicate keys, nil entries, and page boundaries.

Ten-sample `benchstat` comparison on Windows/amd64 (AMD Ryzen AI 9 HX 370,
Go 1.27.5, `-cpu=2`, `-benchtime=200ms`) used shuffled synthetic task histories,
1 MiB pages, and the same benchmark harness on both sides. The benchmark
includes `SplitTasks` and per-page JSON marshaling; it does not include HTTP
transport or peer latency.

The before and after runs used:

```powershell
$env:GOFLAGS = '-buildvcs=false'
go test ./internal/taskmgr -run '^$' -bench '^BenchmarkTaskSyncPageSplit$' -benchmem -count=10 -benchtime=200ms -cpu=2
```

The comparison used `golang.org/x/perf/cmd/benchstat` at
`v0.0.0-20261009192801-be2c69fb417e`.

| Workload | Time/op | Bytes/op | Allocs/op | Pages/op |
|---|---:|---:|---:|---:|
| 10K tasks | 15.04 -> 11.31 ms (-24.79%) | 12.71 -> 10.01 MiB (-21.21%) | 10.12k -> 10.10k (-0.13%) | 3 -> 3 |
| 100K tasks | 585.3 -> 108.8 ms (-81.41%) | 274.43 -> 55.32 MiB (-79.84%) | 100.7k -> 100.5k (-0.16%) | 21 -> 21 |

`benchstat` reported p<0.001 for the time and byte reductions. The benchmark's
1 MiB page cap is configurable and intentionally exercises many-page splitting;
it is lower than the default 64 MiB sync limit, so these numbers are not a
production-latency claim for the default configuration. The benchmark was not
added to the approved regression gate; doing so requires the documented
baseline requalification.

## Rejected memory page single-pass encoding (2026-12-18)

The existing `BenchmarkMemorySnapshotSplit` measured the push splitter plus
per-page JSON marshaling. A one-pass prototype cached each encoded record and
assembled pages from `json.RawMessage`, then ran the same 10K/100K fixtures,
1 MiB page limit, and 10-sample benchmark. A targeted wire-parity test passed
for all record kinds, escaping, optional fields, empty arrays, watermarks, page
boundaries, and the node-ID wrapper. The prototype was discarded because it
was slower and allocated substantially more.

The command was:

```powershell
$env:GOFLAGS = '-buildvcs=false'
go test ./internal/memory -run '^$' -bench '^BenchmarkMemorySnapshotSplit(Encoded)?$' -benchmem -count=10
```

The raw benchmark samples were compared using
`golang.org/x/perf/cmd/benchstat@v0.0.0-20261009192801-be2c69fb417e`:

| Workload | Typed page path | One-pass prototype | Change |
|---|---:|---:|---:|
| 10K time/op | 17.96 ms | 23.89 ms | +33.04% (p<0.001) |
| 10K bytes/op | 10.92 MiB | 28.88 MiB | +164.42% (p<0.001) |
| 10K allocs/op | 121 | 10,326 | +8,433.88% (p<0.001) |
| 100K time/op | 159.4 ms | 187.1 ms | +17.40% (p<0.001) |
| 100K bytes/op | 65.04 MiB | 231.41 MiB | +255.82% (p<0.001) |
| 100K allocs/op | 554.5 | 101,857 | +18,269.16% (p<0.001) |

These are allocation counts/bytes, not a peak-RSS measurement. The prototype
was removed; no page-encoding API, wire-format change, or production
optimization was retained. The next attempt would need a bounded reusable
encoder that avoids one allocation per record and demonstrates lower
end-to-end transfer cost before adding more complexity.

## Release binary size and CLI startup re-check (2026-12-18)

Matched the clean `aad43e4` baseline against the current worktree with Go
1.27.5, `GOFLAGS=-buildvcs=false`, `CGO_ENABLED=0`, `GOOS`/`GOARCH` set per
target, and the release settings from `build/build.ps1`: `-trimpath` and
`-ldflags "-s -w -X github.com/maistr0/maistr0/internal/version.Value=0.1.1.27"`.
Both builds used the same `go build ... .\cmd\maistr0` command and temporary
output paths; no `dist` artifact was overwritten.

The release-style build command for each target was:

```powershell
$env:GOFLAGS = '-buildvcs=false'
$env:CGO_ENABLED = '0'
$version = '0.1.1.27'
$ldflags = "-s -w -X github.com/maistr0/maistr0/internal/version.Value=$version"
$env:GOOS = 'windows'; $env:GOARCH = 'amd64'
go build -trimpath -ldflags $ldflags -o "$env:TEMP\maistr0-windows-amd64.exe" .\cmd\maistr0
$env:GOOS = 'linux'; $env:GOARCH = 'amd64'
go build -trimpath -ldflags $ldflags -o "$env:TEMP\maistr0-linux-amd64" .\cmd\maistr0
```

The clean `aad43e4` worktree ran the same commands with distinct output names.

| Target | Clean `aad43e4` | Current worktree | Difference |
|---|---:|---:|---:|
| Windows/amd64 | 18,348,032 bytes | 18,352,640 bytes | +4,608 (+0.0251%) |
| Linux/amd64 | 17,965,216 bytes | 17,969,312 bytes | +4,096 (+0.0228%) |

Startup was measured separately by launching the Windows binary with
`--version`, redirecting both output streams, and timing process start through
exit with `Stopwatch`. After three warmups per binary, 30 measured launches
were interleaved baseline/candidate. This is a warmed CLI parse-and-exit
measurement, not cold service startup or full node/orchestrator readiness.

| Binary | Runs | Minimum | p50 | p95 | Maximum |
|---|---:|---:|---:|---:|---:|
| Clean baseline | 30 | 10.957 ms | 15.712 ms | 19.822 ms | 20.450 ms |
| Current worktree | 30 | 11.007 ms | 16.447 ms | 20.083 ms | 20.884 ms |

The sub-millisecond median difference is within this shared Windows host's
process-start noise; it does not support a startup regression or an
improvement claim. These matched sizes do not support adding a binary-size
budget. The current compile graph includes `internal/consensus`; an unstripped
CLI build contains linked `hashicorp/raft` symbols. The release binary's
`-s -w` flags remove symbol-table evidence, so the package graph and unstripped
link are the basis for that dependency conclusion, not the stripped binary's
symbol scan.

## Memory snapshot receiver assembly (2026-12-18)

**Decision (P25): keep the current receiver.** Reusing the accumulated slices
reduced total allocated bytes, but did not demonstrate faster fetches and
kept more memory live while the caller held the result. The node syncer
can [retain snapshots for several peers](../internal/nodeagent/syncer_component.go)
at once. The experiment does not justify shipping this change as-is. Only
the [benchmark](../internal/memorysync/fetch_benchmark_test.go) and empty
result checks were retained. The benchmark gate and baseline are unchanged.

`BenchmarkMemorySnapshotFetch` measures [Transfer.Fetch](../internal/memorysync/transport.go)
after the P20 cursor checks. Unlike `BenchmarkMemoryHistoryPageTransfer`, it
includes request construction, response reading, decoding, page accumulation
and final assembly, not page generation. The in-process client replays
uncompressed v3 bodies with fresh readers and resets request tracking on
each fetch. No network, TLS, gzip or store merge is timed. The synthetic
fixtures interleave equal numbers of experiences, facts, performance records
and dialogues from one origin. Splitting at 1 MiB and encoding happen outside
the timer. A preflight compares all fields, record order, version and
watermarks with the source. Every iteration checks counts, status and bytes.
Both builds passed the empty-array checks for HTTP 200 and v3 204.

The temporary Go overlay changed only the last four appends in `Fetch`:
it assigned each nonempty accumulated slice to `emptySnapshot()` instead.
The accumulator starts empty and belongs to one fetch; neither the client
nor another caller holds its backing arrays. Both paths shallow-copy nested
data, but reuse also retains spare capacity from slice growth.

Ten paired runs alternated copy-first and reuse-first on Windows/amd64,
AMD Ryzen AI 9 HX 370, Go 1.27.5. Each precompiled test binary ran once per
pair with `-test.run=^$ -test.bench=^BenchmarkMemorySnapshotFetch$
-test.benchmem -test.benchtime=1s -test.cpu=2 -test.count=1`. To repeat the
production workload from the repository root:

```powershell
go test ./internal/memorysync -run '^$' -bench '^BenchmarkMemorySnapshotFetch$' -benchmem -benchtime=1s -cpu=2 -count=10
```

`benchstat` (`golang.org/x/perf` at `v0.0.0-20261009192801-be2c69fb417e`)
medians, production copy to experimental reuse:

- **10K** (3 pages, 2,270,007 bytes): 15.07 to 14.28 ms/op (p=0.481);
  15.20 to 13.49 MiB/op (-11.27%); 15,193 to 15,184 allocations/op (-0.06%).
- **100K** (22 pages, 22,948,939 bytes): 143.1 to 140.1 ms/op (p=0.529);
  206.8 to 189.8 MiB/op (-8.21%); 153,388.5 to 153,378.5 allocations/op
  (-0.01%). Both allocation metrics had p<0.001 at both sizes.

Separate 100K `alloc_space` profiles used an 8,192-byte sampling rate and
four timed fetches plus the preflight. Filtering to `memorysync.Transfer.Fetch`
and dividing by five attributed about 83.56 MiB/fetch to page accumulation,
59.55 MiB to page JSON decoding, 46.67 MiB to body reads and 16.98 MiB to
the final slice copies. The overlay removed the last allocation site, not
the larger accumulation or decoding costs.

Separate instrumented runs sampled `/gc/heap/live:bytes` after forced GCs
with the fixture retained: before the pull, before and after each decode,
after each of the four merge appends and each final assignment, and after
return with the snapshot still reachable. Median of three runs per build:

- **10K** (24 samples/run): peak live heap 7.05 to 6.65 MiB; live heap above
  the fixture just after return **increased** from 2.24 to 2.60 MiB.
- **100K** (138 samples/run): peak live heap 64.07 to 61.93 MiB; live heap
  above the fixture just after return **increased** from 22.32 to 24.62 MiB.

The highest samples moved from final assembly to page accumulation. These
are sampled Go heap peaks including the fixture, not continuous maxima or
process RSS. Forced GCs affect object lifetimes and were not used inside
the timed loop. The allocation reduction is not a latency or overall
memory-footprint guarantee.
