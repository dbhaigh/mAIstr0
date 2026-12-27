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
`syncpage.Pager`, following `memory.SplitSnapshot`. At that point `PageTasks`
remained stateless for independently requested GET pages. [Phase 3](#phase-3-memory-and-task-history-sync-2026-12-20)
subsequently moved GET selection into the manager. Tests compare split pages and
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

## Scheduler node view without telemetry history (2026-12-19)

**Decision: retained.** [Placement](../internal/orchestrator/dispatcher_component.go)
used `Registry.Active`, which copied every registered node, including three
telemetry histories, then copied healthy nodes into a second slice. The
[node agent](../internal/nodeagent/telemetry_component.go) retains 60 GPU,
NPU and system samples each (8,160 bytes per node on amd64). The
[scorer](../internal/scheduler/score/score.go) uses current hardware
utilization and `TelemetryAt`, not the histories.

[Registry.SchedulingNodes](../internal/cluster/registry.go) shares `All`'s
cache and lock order. It copies only healthy nodes into the result in ID
order, leaving histories nil. Models, tags and protocols keep their grouped
allocation and per-slice capacity limits so in-place router filtering cannot
overwrite a neighbour. `All`, `Active`, `Get` and `SnapshotSince` still
include histories. A cache miss still builds a **full** snapshot under the
write lock. Debug logging of unhealthy nodes also still requests `All`.

Tests compare the result with `Active` minus histories, including leadership,
nil versus empty models, hardware and engine data. They also exercise cache
invalidation, mutation isolation and the exact history values returned by
`GET /api/nodes` and `GET /api/nodes/all`.

### Baseline and comparison

Original run, UTC, `main` at `3762995`: the 19:12:54 allocation profile
of `ProfileRouting/Direct` and `Transparent` (3,000 iterations each, without
histories) attributed 10.64% of allocated bytes to `Registry.Active`,
including its callees. The full-history benchmark was added to the test
fixture at 19:16:13. Ten-sample routing and registry baselines completed at
19:16:39 and 19:16:58, before the first production edits at 19:17:54.
The sequential comparison was discarded because even the unchanged
one-node delta timing varied substantially. Those raw samples were not
retained; the comparison below uses separate interleaved runs.

The verification run used a detached `3762995` worktree with only the
[benchmark](../internal/orchestrator/profile_benchmark_test.go) and
[HTTP regression test](../internal/orchestrator/server_test.go) overlaid.
The test failed with `scheduler nodes copied telemetry history` and six
baseline samples per selection case completed before applying the production
changes to that worktree. The same test then passed.

All selection fixtures use 32 healthy nodes with eight models each. The
full-history case adds 60 samples of each kind and reuses the registry cache
after the first iteration. `WithLoad` also increments and decrements load on
the selected node, as the [router](../internal/orchestrator/router_handlers.go)
does when starting and releasing an attempt. This forces a rebuild on the
next selection. Neither benchmark includes inference or network I/O. These
new cases are outside the [qualified benchmark gate](./ci-quality-gates.md#timing-and-allocation-regression-policy).

For each version compile the two test packages with `go test -c` and
`GOFLAGS=-buildvcs=false`. Run the binaries from their respective package
directories once per round for ten rounds, alternating before/after and
after/before. Use the same benchmark source on both sides:

```powershell
& $orch '-test.run=^$' '-test.bench=^Benchmark(RouterCandidateSelection(TelemetryHistory(WithLoad)?)?|ProfileRouting)$' '-test.benchmem' '-test.count=1' '-test.benchtime=200ms'
& $cluster '-test.run=^$' '-test.bench=^BenchmarkRegistrySnapshot100Nodes$' '-test.benchmem' '-test.count=1' '-test.benchtime=200ms'
benchstat -filter '.unit:(sec/op OR B/op OR allocs/op)' before.txt after.txt
```

Windows/amd64, AMD Ryzen AI 9 HX 370, Go 1.27.5, 24 logical CPUs, shared
host. `benchstat` (`golang.org/x/perf` at `v0.0.0-20261009192801-be2c69fb417e`)
medians, before to after; `~` means no significant difference:

| Benchmark | Time/op | Bytes/op | Allocs/op |
|---|---:|---:|---:|
| Full histories, cached | 339.1 -> 116.3 us (-65.70%, p<0.001) | 413.6 -> 116.1 KiB (-71.92%) | 217 -> 120 |
| Full histories, with load updates | 581.0 -> 412.1 us (-29.07%, p<0.001) | 776.3 -> 479.0 KiB (-38.29%) | 895 -> 798 |
| No histories, cached | 157.7 -> 119.5 us (~, p=0.123) | 137.3 -> 116.0 KiB (-15.48%) | 121 -> 120 |
| `ProfileRouting/Direct` | 208.2 -> 225.4 us (~, p=0.853) | 29.15 -> 28.52 KiB | 219 -> 218 |
| `ProfileRouting/Transparent` | 267.2 -> 252.9 us (~, p=0.971) | 32.11 -> 31.27 KiB | 246 -> 245 |
| `ProfileRouting/SlowStream` | 13.12 -> 13.08 ms (~, p=0.436) | 62.49 -> 59.27 KiB (~, p=0.143) | 284 -> 282.5 |
| Registry `All`, 100 nodes | 61.06 -> 49.76 us (-18.50%, p=0.023) | 108.8 -> 108.8 KiB | 204 -> 204 |
| Registry one-node delta | 1.205 -> 1.241 us (~, p=0.616) | 1.070 -> 1.070 KiB | 7 -> 7 |

Selection allocation changes all had p<0.001. Each full-history selection
saves 96 history slices and one node slice. The history-free case saves
only the node slice. HTTP controls used a single simulated worker without
histories and showed no significant latency improvement. `All` timing was
not consistent across comparisons; its allocation count was unchanged.

Separate `pprof` runs (`-test.benchtime=3000x -test.memprofilerate=512`)
showed `alloc_space` of 1,214 -> 344 MiB cached and 2,278 -> 1,406 MiB with
load updates. Cached history clones accounted for about 810 MiB before.
With load updates, about 809 MiB remained after the change because the full
cache still owns histories. End-of-run `inuse_space` was 145 -> 135 KiB
cached and 158 -> 149 KiB with load updates, mostly runtime allocations.
Separate two-second CPU profiles were dominated by runtime scheduling and
locking. These samples do not establish lower peak memory, sustained heap,
CPU consumption per request or production latency.

### Routing experiments not retained

- **Historical streaming failures.** The earlier baseline recorded HTTP 502
  and connection failures in repeated 200 ms streaming samples. The
  command, `go test ./internal/orchestrator -run '^$' -bench '^Benchmark(TransparentRouterStreamingConcurrent100|CompatAPIStreamingSimulated|ShardGenerationStream)$' -benchmem -count=10 -benchtime=200ms`,
  passed all 30 samples at `3762995` on Windows with 24 logical CPUs. This
  does not rule out failures at other loads or establish a capacity limit.
- **Routing profile attribution.** The routing profile's largest allocation,
  `bufio.NewReaderSize`, comes from `httptest.NewRequest` in the benchmark
  harness, not from production routing.
- **Scheduler decision logging.** `scheduler.logDecision` accounted for
  6.42% of allocated bytes in the original routing profile. Lowering the
  level would remove operator-visible decisions, so it was left unchanged.
- **Other consumers.** No measurements justified changing `Active` for
  other callers or changing how the dashboard builds snapshots.

## Phase 2 reservation and sync comparison

Compared the working tree after Phase 1 on `3762995` with the
[consolidated implementation](./cleanup-inventory.md#phase-2-semantic-consolidation).
Windows/amd64, Go 1.27.5, AMD Ryzen AI 9 HX 370, shared host.
The same [two-node benchmark](../internal/orchestrator/pipeline_capacity_test.go)
was added before changing production code. It reserves and releases two
healthy nodes supplied in reverse order, without contention or network
probes. The [sync control](../internal/orchestrator/profile_benchmark_test.go)
uses a 10K-record in-memory store and one 1 MiB-limited page at each cursor.
Time/op includes request cloning, response recording and client JSON
decoding. Percentiles time the handler only. Neither measures a LAN transfer.

Precompile each side with `GOFLAGS=-buildvcs=false` and
`go test -c -o <binary> ./internal/orchestrator`. Run once per binary per
round, alternating before-first and after-first for ten rounds. Compare
with `benchstat` (`golang.org/x/perf` at `v0.0.0-20261009192801-be2c69fb417e`).

```powershell
& $binary '-test.run=^$' '-test.bench=^Benchmark(MultiNodeReservation|ProfileMemorySyncHTTP)$' '-test.benchmem' '-test.cpu=2' '-test.benchtime=500ms' '-test.count=1'
benchstat before.txt after.txt
```

Medians, before to after:

- Pipeline: 1.436 to 1.229 us/op (-14.42%, p<0.001), 736 to 600 B/op
  (-18.48%), 11 to 8 allocations/op (-27.27%).
- Shard: 1.236 to 1.185 us/op (inconclusive, p=0.123), 720 to 600 B/op
  (-16.67%), 11 to 8 allocations/op (-27.27%). Both allocation measures
  had p<0.001 for both reservations.
- Sync at 0%, 90%, 99% consumed: 11.73 to 12.94 ms/op (+10.28%, p=0.035),
  3.631 to 3.829 ms/op (+5.46%, p=0.023), 1.725 to 1.667 ms/op (p=0.393).
  No significant handler p50, p95, p99 or byte differences. Allocations/op
  fell from 4,824 to 4,820, 1,254 to 1,251 and 330 to 326.5.

To check the apparent slowdown, ran 12 **additional** sync-only pairs with
`-test.bench=^BenchmarkProfileMemorySyncHTTP$ -test.benchtime=2s`, starting
after-first. At the same three cursors: 11.97 to 11.84 ms/op (p=0.590),
3.753 to 3.705 ms/op (p=0.378), 1.689 to 1.699 ms/op (p=0.551). Handler
percentiles and B/op were again inconclusive. Allocations/op fell by
0.11%, 0.32% and 1.21% (all p<0.001). The shorter timing regressions
did not reproduce; this is not evidence of equivalence or a speedup.
Retain the extraction for one tested response implementation.

Separate three-second `-test.cpuprofile` and `-test.memprofile` runs
showed `sort.Slice` at 10.85% cumulative `alloc_space` before, absent
from the leading allocation sites after typed sorting. The gate slice
is reused across wake-ups, and a successful reservation no longer retains
the target copy. Gate release notifications and the refresh ticker remain
the leading allocators; registry reads and copies remain prominent on CPU.
Sampled end-of-run reservation `inuse_space` was about 1.5 MiB on both
sides, largely runtime activity. At 0% consumed both sync profiles show
JSON processing, slice growth and snapshot copies, not a new dominant
transport cost. These profiles do not establish peak or sustained memory
savings, throughput under contention, or production latency changes.

## Phase 3 memory and task-history sync (2026-12-20)

Compared the tree after the
[Phase 2 consolidation](#phase-2-reservation-and-sync-comparison) with the
changes below. Windows/amd64, Go 1.27.5, AMD Ryzen AI 9 HX 370 (24 logical
CPUs), 80 GiB RAM, shared host. Wire formats, page boundaries and bbolt
buckets and keys are unchanged: every memory, task and push benchmark sent
the same number of pages and wire bytes before and after.

### Harness

The three scale benchmarks drive the production transfer code through an
in-process HTTP client. They exclude socket time. The separate
[network comparison](#sync-over-loopback-tcp-and-tls) uses real TCP and TLS.

- [Memory sync](../internal/memorysync/sync_scale_benchmark_test.go) builds
  a bbolt store with four origins (60% experiences, 20% facts, 10%
  performance records, 10% dialogues). `serve` pages it through the v3 GET
  handler, `pull` runs `Transfer.Fetch` against that handler, and `merge`
  merges the complete snapshot into an empty bbolt store.
- [Task history](../internal/tasksync/sync_scale_benchmark_test.go) uses an
  in-memory manager with two subtasks per task and four origins. `serve`,
  `pull` and `push` cover the GET handler, `Transfer.Fetch` and
  `Transfer.Dispatch`. `merge-warm` imports every task into a manager that
  already holds them in replica or replace mode. `merge-cold` imports into an
  empty bbolt-backed manager.
- The [peer cycle](../internal/nodeagent/memory_sync_scale_benchmark_test.go)
  is a leader with an in-memory or bbolt store that pulls one third of the
  experiences from each of three peers, merges them and pushes the result
  back.

Sizes 10K and 100K always run. Set `MAISTR0_SYNC_BENCH_LARGE=1` for 500K and
1M. Besides time and allocations, each benchmark reports:

- `p50-us`, `p95-us`, `p99-us`: per-request latency for `serve` and per
  operation otherwise. With one observation per sample all three coincide;
  these are not independent estimates of tail latency.
- `peak-MiB`: the highest `/memory/classes/heap/objects:bytes` sampled every
  200 us, less the heap after two forced collections before the timed
  operation. It includes unswept garbage, so collector timing moves it.
- `retained-MiB`: the heap after two forced collections at the end, less the
  same baseline. A pull retains its result; other operations should retain
  almost nothing.
- `gcs/op`: collections during the timed operation.
- `records/s`, `wire-bytes/op`, `pages/op`: throughput and transfer volume.

[`MeasureHeap`](../internal/testutil/heap.go) and the
[benchmark client](../internal/testutil/sync_bench.go) are test-only.

### Method

Each side was precompiled once. Runs used A-B-B-A order with
`-test.count=3` per block, giving six samples per side, after one discarded
warm-up run: the first block after a build or idle period was consistently
slower. 100K task `serve` and `pull` with 1 MiB pages, the 100K cold task
merge, and every 500K and 1M case ran one sample per block, giving two per
side. Benchstat cannot test two samples, so those rows report medians
without a significance claim. Comparisons used `benchstat`
(`golang.org/x/perf` at `v0.0.0-20261009192801-be2c69fb417e`).

```powershell
$env:GOFLAGS = '-buildvcs=false'
go test -c -o memorysync.exe ./internal/memorysync   # also ./internal/tasksync, ./internal/nodeagent
& .\memorysync.exe '-test.run=^$' '-test.bench=MemorySyncScale/10K/' '-test.benchtime=5x' '-test.count=3' '-test.timeout=0'
& .\memorysync.exe '-test.run=^$' '-test.bench=MemorySyncScale/100K/' '-test.benchtime=1x' '-test.count=3' '-test.timeout=0'
$env:MAISTR0_SYNC_BENCH_LARGE = '1'                   # 500K and 1M
benchstat before.txt after.txt
```

### Baseline bottlenecks

CPU and allocation profiles of the baseline showed:

- **Task-history GET pages.** Each request cloned and sorted every task, then
  filtered the copies and marshalled each candidate task twice, once to size
  it and once to send it. 100K tasks in 1 MiB pages took 207 requests, 46.8 s
  and 165.7M allocations.
- **Task-history merges.** Replica merges cloned both the local and incoming
  task sets before comparing them. Each changed task was then saved in its own
  bbolt transaction: importing 100K tasks into an empty bbolt manager took
  270 s.
- **Memory merges.** All experiences and facts were written in one bbolt
  transaction, and all performance aggregates in another. The first
  transaction's dirty pages dominated the initial 100K merge's 387 MiB
  peak and 4.9 s duration. bbolt node dereferencing accounted for 63% of
  allocated space in the baseline profile.
- **Peer cycle.** Push deduplication computed every record ID to build a
  payload, then computed them again to filter it. `experienceFingerprintKey`
  alone was 18.9% of CPU and 20.4% of allocated bytes in a bbolt cycle.
- **Watermark safety.** The bbolt merge advanced each carried origin's
  watermark in the same transaction as its experiences and facts, before
  performance records and dialogues were stored. A failure or crash between
  those transactions published watermarks for records the store did not
  have, and peers would then skip them.

Serving and pulling memory pages was already bounded by the sync index and
showed no comparable hotspot.

### Changes and isolated evidence

Each change was compared with the build before it, A-B-B-A with six samples
per side unless stated.

- **Task pages from live tasks.** [`Manager.SyncPageForPeer`](../internal/taskmgr/sync_pages.go)
  selects the records inside the page window under the read lock, sorts only
  those, and copies only the tasks it sizes for the page.
  [`SplitTasks`](../internal/taskmgr/sync_pages.go) still pages pushes once
  for all pages. Most of the task `serve` and `pull` gains below come from
  this change.
- **Shared page mechanics.** Memory's page-window filter and JSON size
  encoder moved unchanged into `syncpage` as [`Window`](../internal/syncpage/page.go)
  and [`JSONSizer`](../internal/syncpage/json_size.go), which returns
  `len(json.Marshal(v))` through one reused encoder without keeping the
  encoding. Task paging now uses both instead of marshalling each task to
  measure it. Alone, `JSONSizer` reduced 10K task `serve`/64 MiB time by
  6.1% (p=0.041) and collections by 15% (geomean). Merge, persistence and
  authority policies stay with each owner.
- **Clone-free replica decisions.** Replica merges compare incoming tasks
  with the live map and clone only tasks they install. This was not measured
  alone; the `merge-warm/replica` rows below include it.
- **Batched task persistence.** Synced tasks and checkpoints are saved in
  bbolt transactions of up to 256 tasks or about 4 MiB. Stores without the batch
  method fall back to one save per task. The `merge-cold` rows combine this
  with clone-free decisions. A malformed ID or replacement encoding error
  originally dropped earlier accepted tasks from the last partial batch.
  The same test passed on the saved pre-phase sources. The corrected loop
  saves the prefix before returning the input error; a store failure takes
  precedence and only durable tasks become visible. A six-sample 10K
  warm-merge recheck against the draft showed no significant time change
  (replica p=0.818, replace p=0.310).
- **Replace-mode comparison.** The encoded-equality check reuses two encoder
  buffers: 10K `merge-warm/replace` time -19.6% and p95 -29.7%; 100K time
  -4.4% (p=0.13, not significant); 100K peak 439.5 MiB to 0.05 MiB.
- **Bounded memory merges.** The bbolt adapter writes experiences, facts and
  dialogues in transactions of about 2 MiB of records. The watermark fix
  below makes this safe. A sweep against 2 MiB rejected the alternatives: 1 MiB cut the
  10K peak by 39.9% but made 100K 21.8% slower; 4 MiB made 10K 9.9% slower
  and raised the 100K peak by 34.6%; 16 MiB was 69.7% slower than 4 MiB with
  a 78.6% higher peak.
- **Bounded performance merges.** Performance aggregates now use the same
  2 MiB transactions; each commit adds its aggregates to the in-memory
  cache. With
  `GOGC=5`, the single performance transaction held about 295 MiB of a
  360 MiB live peak in a 500K merge. Against the build before it: 10K merge
  unchanged (p>0.05); 100K peak -13.6% (p=0.002, ten samples per side) with
  time unchanged (p=0.32), although an earlier six-sample set showed no
  significant peak change; 500K peak 495 to 317 MiB and time 17.9 to 16.2 s;
  1M peak 1,296 to 559 MiB and time 45.3 to 37.2 s (two samples per side).
  The 100K bbolt peer cycle was unchanged (3.62 to 3.64 s, p=0.97, ten
  samples per side). The fixture gives every performance record its own
  node, so 10% of records become separate aggregates. Real stores hold one
  aggregate per node, model and task type, so production merges gain less.
- **Immutable learned biases.** The 100K retained-heap profile attributed
  about 1.92 MiB to `publishPerformanceSnapshot`. Both stores already own
  the aggregates. Their atomic read snapshot now holds only a numeric bias
  per key. It preserves the distinction between an absent key (try
  `general`) and a neutral score (use zero). In eight samples per side of
  `BenchmarkPerformanceSnapshotPublication` at 400 ms, publishing 1K entries
  took 143.94 to 53.26 us (bbolt) and 143.10 to 50.86 us (in-memory);
  both went from 209.63 to 53.38 KiB and 1,007 to 7 allocations. At 10K,
  1,723 to 682 us and 1,857 to 736 us respectively, 1,989 to 427 KiB and
  10,035 to 35 allocations (all p<0.001). No extra cache or change to the
  learning formula.
- **Watermark publication.** Earlier transactions reserve sequences; only
  the final transaction publishes the merge's watermarks. A follow-up
  reproduced premature publication for each of the four legacy record
  kinds and locally revised dialogues when a later dialogue exceeded
  bbolt's key limit. Their generated sequences now follow the same rule.
  A duplicate-only legacy retry reuses the committed position, not the
  highest reservation. Only a legacy experience import needs to look up
  fingerprints in the source's unpublished index range. Served snapshots
  omit unpublished records, including after reopen, and a supplied page
  upper bound cannot exceed the published position. The original
  carried-sequence fix alone left 10K and
  100K merge time, peak heap and allocations unchanged (p>0.05); 100K bytes
  allocated rose 1.7% (p=0.026). See
  [memory sync](./memory-sync.md#protocol-behavior).
- **Single-pass push filtering.** `memory.PayloadExcluding` builds the push
  payload in one pass, skipping records the peer already holds. 10K cycle
  time -30.0% with an in-memory leader and -12.2% with bbolt; 100K -29.8%
  and -12.7%.
- **Experience fingerprint IDs.** The fingerprint key is hex-encoded into a
  fixed array instead of formatted. The stored bytes are unchanged and pinned
  by a test. bbolt cycle -2.9% (10K, p=0.026) and -6.2% (100K).
- **Header-only retained push state.** For peers receiving incremental
  pushes, the bbolt leader keeps only the snapshot header between passes:
  10K peak -24.5% (p=0.009) with time inconclusive; 100K time -3.3%
  (p=0.026) and peak 409.6 to 350.4 MiB (-14.4%). Collections rose 11.4%
  and 15.2%, consistent with a lower heap goal after a smaller live heap.
  It showed no benefit with an in-memory leader, but the bbolt result
  justified keeping it.

### Results

Before to after, medians, six samples per side unless marked (n=2). Memory
`merge` rows include the final bounded aggregate writes, deferred legacy
publication and compact bias snapshot. At 10K and 100K these are fresh
paired comparisons with five and one merges per sample respectively. A
percentage is shown only for p<0.05; `~` means not significant. Rows without
a percentage and marked (n=2) have no significance test. Throughput is
records per second. Retained heap below 0.01 MiB is shown as 0.

**Memory sync, time and latency**

| Benchmark | Time/op | Records/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| 10K serve/64 MiB | 42.1 to 33.7 ms ~ | 239K to 297K ~ | 40.6 to 32.9 ms ~ | 48.8 to 43.6 ms ~ | 48.8 to 43.6 ms ~ |
| 10K pull/64 MiB | 65.0 to 55.3 ms ~ | 154K to 182K ~ | 65.8 to 53.2 ms ~ | 77.8 to 67.7 ms (-12.9%) | 77.8 to 67.7 ms (-12.9%) |
| 10K serve/1 MiB | 48.5 to 47.0 ms ~ | 206K to 213K ~ | 11.1 to 11.7 ms ~ | 18.3 to 18.9 ms ~ | 22.8 to 21.3 ms ~ |
| 10K pull/1 MiB | 68.9 to 65.1 ms ~ | 145K to 154K ~ | 71.2 to 65.1 ms ~ | 82.6 to 74.8 ms ~ | 82.6 to 74.8 ms ~ |
| 10K merge | 215.4 to 197.5 ms (-8.3%) | 46.42K to 50.63K (+9.1%) | 215.7 to 195.1 ms (-9.6%) | 227.3 to 207.6 ms (-8.7%) | 227.3 to 207.6 ms (-8.7%) |
| 100K serve/64 MiB | 321 to 356 ms ~ | 312K to 281K ~ | 321 to 357 ms ~ | 321 to 357 ms ~ | 321 to 357 ms ~ |
| 100K pull/64 MiB | 468 to 539 ms ~ | 214K to 186K ~ | 469 to 539 ms ~ | 469 to 539 ms ~ | 469 to 539 ms ~ |
| 100K serve/1 MiB | 365 to 388 ms ~ | 274K to 261K ~ | 9.6 to 10.6 ms ~ | 16.3 to 15.5 ms ~ | 17.8 to 16.8 ms ~ |
| 100K pull/1 MiB | 550 to 538 ms ~ | 182K to 186K ~ | 550 to 538 ms ~ | 550 to 538 ms ~ | 550 to 538 ms ~ |
| 100K merge | 5.534 to 1.863 s (-66.3%) | 18.07K to 53.67K (+197%) | 5.535 to 1.863 s (-66.3%) | 5.535 to 1.863 s (-66.3%) | 5.535 to 1.863 s (-66.3%) |

**Memory sync, allocation and heap**

| Benchmark | B/op | Allocs/op | Peak heap | Retained | GCs/op |
|---|---:|---:|---:|---:|---:|
| 10K serve/64 MiB | 38.0 MiB ~ | 39.7K ~ | 17.8 to 18.4 MiB ~ | 0 | 4.4 ~ |
| 10K pull/64 MiB | 60.5 MiB ~ | 69.5K ~ | 22.6 to 23.9 MiB ~ | 3.65 MiB ~ | 7.8 ~ |
| 10K serve/1 MiB | 34.6 MiB ~ | 40.5K ~ | 7.15 to 6.85 MiB ~ | 0 | 10.1 ~ |
| 10K pull/1 MiB | 58.4 MiB ~ | 70.6K ~ | 11.9 to 11.1 MiB ~ | 3.65 MiB ~ | 12.4 to 12.3 ~ |
| 10K merge | 170.6 to 145.2 MiB (-14.9%) | 1.301M to 1.072M (-17.6%) | 40.48 to 31.45 MiB (-22.3%) | 0.569 to 0.416 MiB (-26.9%) | 10.0 to 9.9 ~ |
| 100K serve/64 MiB | 372.2 MiB ~ | 394K ~ | 166 to 172 MiB ~ | 0 | 9 to 10 ~ |
| 100K pull/64 MiB | 611.2 MiB ~ | 689K ~ | 209 to 229 MiB ~ | 36.4 MiB ~ | 10 ~ |
| 100K serve/1 MiB | 345.5 to 345.4 MiB ~ | 403K ~ | 16.3 to 16.8 MiB ~ | 0 | 42 to 39.5 ~ |
| 100K pull/1 MiB | 632.1 to 629.6 MiB ~ | 702K ~ | 80.2 to 91.0 MiB (+13.4%) | 36.4 MiB ~ | 25 ~ |
| 100K merge | 2,190 to 652.5 MiB (-70.2%) | 16.885M to 4.959M (-70.6%) | 390.80 to 98.33 MiB (-74.8%) | 4.989 to 3.606 MiB (-27.7%) | 17 to 11 (-35.3%) |

**Task-history sync, time and latency**

| Benchmark | Time/op | Records/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| 10K serve/64 MiB | 182 to 146 ms (-19.8%) | 55.4K to 68.4K (+23.5%) | 183 to 141 ms (-22.6%) | 203 to 179 ms (-12.2%) | 203 to 179 ms (-12.2%) |
| 10K pull/64 MiB | 274 to 235 ms (-14.5%) | 36.6K to 42.6K (+16.3%) | 277 to 237 ms ~ | 307 to 272 ms ~ | 307 to 272 ms ~ |
| 10K push/64 MiB | 140 to 139 ms ~ | 71.4K to 71.8K ~ | 144 to 134 ms (-6.7%) | 166 to 170 ms ~ | 166 to 170 ms ~ |
| 10K serve/1 MiB | 535 to 203 ms (-62.1%) | 18.8K to 49.4K (+163%) | 25.5 to 9.0 ms (-64.7%) | 33.0 to 15.9 ms (-52.0%) | 35.8 to 18.2 ms (-49.2%) |
| 10K pull/1 MiB | 611 to 309 ms (-49.5%) | 16.4K to 32.4K (+97.9%) | 608 to 304 ms (-50.0%) | 636 to 328 ms (-48.4%) | 636 to 328 ms (-48.4%) |
| 10K push/1 MiB | 135 to 136 ms ~ | 74.1K to 73.4K ~ | 134 to 133 ms ~ | 155 to 168 ms ~ | 155 to 168 ms ~ |
| 10K merge-warm/replica | 16.1 to 2.28 ms (-85.8%) | 623K to 4.39M (+605%) | 14.6 to 2.26 ms (-84.5%) | 20.4 to 2.76 ms (-86.5%) | 20.4 to 2.76 ms (-86.5%) |
| 10K merge-warm/replace | 87.9 to 98.6 ms ~ | 114K to 106K ~ | 85.8 to 101.7 ms ~ | 106 to 112 ms ~ | 106 to 112 ms ~ |
| 10K merge-cold | 23.6 to 0.761 s (-96.8%) | 424 to 13.2K (+3,005%) | 23.6 to 0.762 s (-96.8%) | 23.6 to 0.762 s (-96.8%) | 23.6 to 0.762 s (-96.8%) |
| 100K serve/64 MiB | 2.43 to 1.56 s (-35.6%) | 41.2K to 63.9K (+55.3%) | 641 to 450 ms (-29.7%) | 734 to 513 ms (-30.1%) | 734 to 513 ms (-30.1%) |
| 100K pull/64 MiB | 3.40 to 2.51 s (-26.2%) | 29.4K to 39.9K (+35.6%) | 3.40 to 2.51 s (-26.2%) | 3.40 to 2.51 s (-26.2%) | 3.40 to 2.51 s (-26.2%) |
| 100K push/64 MiB | 1.37 to 1.31 s ~ | 72.8K to 76.4K ~ | 1.37 to 1.31 s ~ | 1.37 to 1.31 s ~ | 1.37 to 1.31 s ~ |
| 100K push/1 MiB | 1.30 to 1.28 s ~ | 76.7K to 78.4K ~ | 1.31 to 1.28 s ~ | 1.31 to 1.28 s ~ | 1.31 to 1.28 s ~ |
| 100K merge-warm/replica | 223 to 37.9 ms (-83.0%) | 450K to 2.64M (+487%) | 223 to 38.4 ms (-82.8%) | 223 to 38.4 ms (-82.8%) | 223 to 38.4 ms (-82.8%) |
| 100K merge-warm/replace | 984 to 862 ms (-12.3%) | 102K to 116K (+14.1%) | 984 to 863 ms (-12.3%) | 984 to 863 ms (-12.3%) | 984 to 863 ms (-12.3%) |
| 100K serve/1 MiB (n=2) | 46.8 to 10.2 s | 2.14K to 9.79K | 224 to 48.6 ms | 273 to 70.2 ms | 291 to 77.4 ms |
| 100K pull/1 MiB (n=2) | 48.1 to 11.3 s | 2.08K to 8.85K | 48.1 to 11.3 s | 48.1 to 11.3 s | 48.1 to 11.3 s |
| 100K merge-cold (n=2) | 270 to 7.07 s | 373 to 14.1K | 270 to 7.07 s | 270 to 7.07 s | 270 to 7.07 s |

**Task-history sync, allocation and heap**

| Benchmark | B/op | Allocs/op | Peak heap | Retained | GCs/op |
|---|---:|---:|---:|---:|---:|
| 10K serve/64 MiB | 189.4 to 169.0 MiB (-10.7%) | 90.2K to 80.3K (-11.0%) | 116 to 104 MiB (-9.9%) | 0 | 2.2 to 2.0 (-9.1%) |
| 10K pull/64 MiB | 267.0 to 246.6 MiB (-7.6%) | 254K to 244K (-3.9%) | 149 to 153 MiB ~ | 21.3 MiB ~ | 3.0 to 2.9 ~ |
| 10K push/64 MiB | 168.6 to 146.7 MiB (-13.0%) | 10,138 to 138 (-98.6%) | 89.7 to 90.9 MiB ~ | 0 | 2.0 to 1.8 ~ |
| 10K serve/1 MiB | 596.8 to 187.2 MiB (-68.6%) | 1.69M to 84.7K (-95.0%) | 77.5 to 52.8 MiB (-31.9%) | 0 | 10.9 to 4.0 (-63.3%) |
| 10K pull/1 MiB | 671.1 to 261.5 MiB (-61.0%) | 1.86M to 250K (-86.6%) | 107 to 78.0 MiB (-26.9%) | 21.3 MiB ~ | 11.1 to 4.7 (-57.7%) |
| 10K push/1 MiB | 67.2 to 45.2 MiB (-32.8%) | 11.4K to 1.37K (-88.0%) | 40.6 to 40.8 MiB ~ | 0 | 1.2 to 0.8 (-33.3%) |
| 10K merge-warm/replica | 20.2 MiB to 12.4 KiB (-99.9%) | 80,068 to 5 (-99.99%) | 20.1 to 0 MiB (-100%) | 0 | 0.2 to 0 (-100%) |
| 10K merge-warm/replace | 44.0 MiB to 9.2 KiB (-99.98%) | 20,008 to 8 (-99.96%) | 43.9 to 0 MiB (-100%) | 0 | 0.4 to 0 (-100%) |
| 10K merge-cold | 1,051 to 390 MiB (-62.9%) | 2.01M to 661K (-67.1%) | 100 to 105 MiB ~ | 2.95 to 2.80 MiB (-4.8%) | 14.5 to 5.0 (-65.5%) |
| 100K serve/64 MiB | 2.44 to 1.67 GiB (-31.6%) | 3.30M to 802K (-75.7%) | 907 to 820 MiB ~ | 0 | 4 to 3 (-25.0%) |
| 100K pull/64 MiB | 3.22 to 2.45 GiB (-23.9%) | 4.90M to 2.40M (-51.0%) | 1,032 to 968 MiB ~ | 213 MiB ~ | 5 to 3 (-40.0%) |
| 100K push/64 MiB | 838 to 619 MiB ~ | 100K to 415 (-99.6%) | 469 to 512 MiB (+9.3%) | 0 | 1 ~ |
| 100K push/1 MiB | 625 to 405 MiB (-35.2%) | 113K to 12.9K (-88.6%) | 441 to 405 MiB (-8.3%) | 0 | 1 to 0 (-100%) |
| 100K merge-warm/replica | 200 MiB to 106 KiB (-99.95%) | 800,516 to 5 (-100%) | 200 to 0.1 MiB (-99.95%) | 0 | 0 ~ |
| 100K merge-warm/replace | 439 MiB to 27.4 KiB (-99.99%) | 200,018 to 40 (-99.98%) | 440 to 0.06 MiB (-99.99%) | 0 | 0 ~ |
| 100K serve/1 MiB (n=2) | 43.4 to 4.43 GiB | 165.7M to 848K | 814 to 472 MiB | 0 | 87 to 9 |
| 100K pull/1 MiB (n=2) | 44.1 to 5.16 GiB | 167.4M to 2.46M | 1,187 to 768 MiB | 213 MiB | 72.5 to 9 |
| 100K merge-cold (n=2) | 15.8 to 3.64 GiB | 21.9M to 6.40M | 1,075 to 1,019 MiB | 28.8 to 27.7 MiB | 21 to 5 |

**Peer memory cycle**

| Benchmark | Time/op | Records/s | p50 | p95 and p99 | B/op | Allocs/op | Peak heap | Retained | GCs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10K in-memory | 220 to 152 ms (-30.7%) | 45.5K to 65.6K (+44.3%) | 218 to 147 ms (-32.8%) | 253 to 178 ms (-29.8%) | 241.2 to 201.7 MiB (-16.4%) | 593K to 253K (-57.4%) | 39.3 to 37.5 MiB ~ | 0 | 11.7 to 10.5 (-10.3%) |
| 10K bbolt | 419 to 350 ms (-16.4%) | 23.9K to 28.6K (+19.6%) | 420 to 362 ms (-13.7%) | 458 to 385 ms (-16.1%) | 375.9 to 344.2 MiB (-8.4%) | 1.51M to 1.15M (-23.4%) | 43.3 to 35.6 MiB (-17.8%) | 0 | 20.5 to 21.1 (+2.9%) |
| 100K in-memory | 2.17 to 1.47 s (-32.2%) | 46.1K to 68.0K (+47.5%) | 2.17 to 1.47 s (-32.2%) | 2.17 to 1.47 s (-32.2%) | 2.46 to 2.07 GiB (-15.9%) | 5.91M to 2.51M (-57.6%) | 362 to 354 MiB ~ | 0.21 to 0.20 MiB ~ | 12.5 to 11.5 (-8.0%) |
| 100K bbolt | 4.33 to 3.56 s (-17.7%) | 23.1K to 28.1K (+21.6%) | 4.33 to 3.56 s (-17.7%) | 4.33 to 3.56 s (-17.7%) | 4.08 to 3.05 GiB (-25.3%) | 17.3M to 8.31M (-52.0%) | 404 to 321 MiB (-20.4%) | 0.33 to 0.54 MiB (+62.4%) | 25 to 23 (-8.0%) |

### Results at 500K and 1M records

Before to after, median of two samples per side, A-B-B-A, run with
`MAISTR0_SYNC_BENCH_LARGE=1`. The final cold memory merges use two new
candidate runs against the saved baseline rather than interleaved runs.
Two samples cannot establish significance, so no
percentage is shown and differences smaller than the spread between samples
should be read as unchanged. The task rows omit `serve` and `pull` with 1 MiB
pages and the cold merge. Their baselines would have taken hours per sample:
the 1 MiB baseline grew roughly quadratically (0.54 s at 10K, 46.8 s at 100K), and
the cold merge commits one transaction per task (270 s at 100K). Pages
and wire bytes were identical before and after in every case.

**Memory sync**

| Benchmark | Time/op | Records/s | p50 | p95 and p99 | B/op | Allocs/op | Peak heap | Retained | GCs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 500K serve/64 MiB | 2.02 to 2.00 s | 248K to 251K | 717 to 707 ms | 733 to 748 ms | 1.98 GiB | 1.97M | 441 to 380 MiB | 0 | 16 to 17 |
| 500K pull/64 MiB | 3.10 to 3.18 s | 161K to 157K | 3.10 to 3.18 s | 3.10 to 3.18 s | 3.39 GiB | 3.44M | 617 to 623 MiB | 182 MiB | 17 |
| 500K serve/1 MiB | 2.05 to 2.01 s | 244K to 249K | 11.5 to 11.2 ms | 14.5 to 14.0 ms; 16.5 to 15.6 ms | 1.68 to 1.69 GiB | 2.01M | 45.8 to 38.4 MiB | 0 | 66.5 to 67.5 |
| 500K pull/1 MiB | 3.27 to 3.14 s | 153K to 159K | 3.27 to 3.14 s | 3.27 to 3.14 s | 3.08 to 3.09 GiB | 3.50M | 475 to 549 MiB | 182 MiB | 30 to 29 |
| 500K merge | 107.25 to 15.28 s | 4.696K to 32.717K | 107.25 to 15.28 s | 107.25 to 15.28 s | 12.262 to 3.495 GiB | 96.77M to 22.94M | 1,822 to 317 MiB | 24.33 to 15.34 MiB | 19 to 15 |
| 1M serve/64 MiB | 3.03 to 3.50 s | 330K to 291K | 510 to 620 ms | 606 to 677 ms | 3.81 to 3.90 GiB | 3.94M | 388 to 400 MiB | 0 | 24 |
| 1M pull/64 MiB | 4.83 to 5.81 s | 207K to 175K | 4.83 to 5.81 s | 4.83 to 5.81 s | 6.88 GiB | 6.88M | 1,007 to 1,034 MiB | 363 MiB | 22 to 21.5 |
| 1M serve/1 MiB | 3.24 to 3.16 s | 309K to 317K | 8.7 to 8.5 ms | 14.1 to 14.0 ms; 16.6 to 16.1 ms | 3.38 GiB | 4.02M | 61.1 to 61.0 MiB | 0 | 69.5 to 71.5 |
| 1M pull/1 MiB | 4.94 to 4.93 s | 203K | 4.94 to 4.93 s | 4.94 to 4.93 s | 6.21 to 6.20 GiB | 7.01M | 1,112 to 977 MiB | 363 MiB | 30 to 29.5 |
| 1M merge | 456.88 to 37.25 s | 2.192K to 26.845K | 456.88 to 37.25 s | 456.88 to 37.25 s | 25.938 to 7.579 GiB | 213.41M to 45.88M | 3,716 to 550 MiB | 48.72 to 30.12 MiB | 21 to 18 |

The 1M `serve` and `pull` rows with 64 MiB pages differ because of one slow
candidate sample (3.98 s and 6.53 s, against 3.02 s and 5.09 s for the
other); bytes and allocations match the baseline. One baseline `serve`
sample allocated 3.72 GiB; the other three allocated 3.90 GiB.

**Task-history sync**

| Benchmark | Time/op | Records/s | p50 | p95 and p99 | B/op | Allocs/op | Peak heap | Retained | GCs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 500K serve/64 MiB | 30.5 to 11.3 s | 16.4K to 44.3K | 1.81 to 0.674 s | 2.15 to 0.821 s | 25.3 to 9.34 GiB | 68.5M to 4.01M | 3,990 to 2,784 MiB | 0 | 9.5 to 4 |
| 500K pull/64 MiB | 34.1 to 16.0 s | 14.7K to 31.3K | 34.1 to 16.0 s | 34.1 to 16.0 s | 29.3 to 13.1 GiB | 76.3M to 11.8M | 5,673 to 3,873 MiB | 1,065 MiB | 10 to 4 |
| 500K push/64 MiB | 6.88 to 6.48 s | 72.7K to 77.2K | 6.88 to 6.48 s | 6.88 to 6.48 s | 2.63 to 1.56 GiB | 501K to 1.49K | 2,192 to 1,596 MiB | 0 | 1 to 0 |
| 500K merge-warm/replica | 1.28 s to 187 ms | 392K to 2.68M | 1.28 s to 187 ms | 1.28 s to 187 ms | 1,019 MiB to 498 KiB | 4.00M to 5 | 1,019 to 0.49 MiB | 0 | 0 |
| 500K merge-warm/replace | 5.21 to 4.54 s | 95.9K to 110K | 5.21 to 4.54 s | 5.21 to 4.54 s | 2,197 MiB to 27.7 KiB | 1.00M to 43 | 2,198 to 0.37 MiB | 0 | 0 |
| 1M serve/64 MiB | 103.1 to 30.4 s | 9.70K to 32.9K | 3.09 to 0.930 s | 3.39 to 1.17 s; 3.42 to 1.24 s | 82.9 to 21.0 GiB | 265M to 8.02M | 8,145 to 5,085 MiB | 0.01 MiB | 16 to 4 |
| 1M pull/64 MiB | 115.2 to 40.3 s | 8.68K to 24.8K | 115.2 to 40.3 s | 115.2 to 40.3 s | 90.8 to 28.9 GiB | 281M to 23.6M | 9,886 to 7,449 MiB | 2,131 MiB | 16 to 5 |
| 1M push/64 MiB | 13.7 to 13.0 s | 73.1K to 76.8K | 13.7 to 13.0 s | 13.7 to 13.0 s | 4.90 to 2.75 GiB | 1.00M to 2.79K | 4,106 to 2,817 MiB | 0 | 1 to 0 |
| 1M merge-warm/replica | 2.88 s to 470 ms | 352K to 2.13M | 2.87 s to 470 ms | 2.87 s to 470 ms | 2,038 MiB to 986 KiB | 8.01M to 5 | 2,038 to 0.98 MiB | 0 | 0 |
| 1M merge-warm/replace | 10.7 to 9.07 s | 93.5K to 110K | 10.7 to 9.07 s | 10.7 to 9.07 s | 4,395 MiB to 32.3 KiB | 2.00M to 54 | 4,395 to 0.78 MiB | 0 | 0 |

The task `push` peak fell at 500K and 1M (2,192 to 1,596 MiB and 4,106 to
2,817 MiB), unlike the 9.3% rise at 100K explained below. Retained heap
after the 1M pull is the pulled history (2,131 MiB on both sides).

### Sync over loopback TCP and TLS

The same `BenchmarkMemorySyncNetwork` and `BenchmarkTaskSyncNetwork`
harness ran on the saved post-Phase-2 sources (Go `-overlay`, **not**
clean HEAD) and on the Phase 3 sources with deferred legacy publication.
Both use the scale fixtures, v3, a 64 MiB page limit and a loopback
`httptest.NewTLSServer`. `pull` runs the real handler and `Transfer.Fetch`,
including page selection, JSON, gzip and receiver assembly but not the
receiver's store merge. `wire` replays the same GET headers and captured
compressed responses over TCP/TLS and drains each body, verifying the
total length. It excludes the codecs and page generation. Both warm the
connection first; neither measures a LAN, peer authentication, connection
setup or pure link speed. The byte count excludes HTTP/TLS framing.

At 10K and 100K, A-B-B-A with three samples per block (six per build),
100 complete transfers per `wire` sample and five per `pull` sample
(three for 100K tasks). The 10K memory pull row uses the longer
reverse-start repeat below. Medians from `benchstat`, before to after.
Percentiles are the medians of the within-sample percentiles of whole
transfers, not per-page times. With three or five observations, p95 and
p99 are just the maximum. These are not production tail estimates.

| Transfer | Pages; body bytes both builds | Wall ms/op (p) | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| Memory 10K wire | 1; 183,963 | 0.523 to 0.484 (0.699) | 0.453 to 0.458 | 0.825 to 0.728 | 1.188 to 0.991 |
| Memory 100K wire | 1; 1,831,621 | 3.728 to 3.712 (0.818) | 3.603 to 3.595 | 5.045 to 5.077 | 5.451 to 5.362 |
| Tasks 10K wire | 1; 739,619 | 2.26 to 1.89 (0.065) | 2.06 to 1.72 | 3.34 to 2.74 | 3.98 to 2.96 |
| Tasks 100K wire | 4; 7,370,671 | 16.21 to 16.35 (0.818) | 16.60 to 16.63 | 20.45 to 19.49 | 24.00 to 22.18 |
| Memory 10K pull | 1; 183,963 | 70.42 to 69.29 (0.630) | 70.28 to 69.36 | 80.93 to 82.14 | 88.44 to 88.79 |
| Memory 100K pull | 1; 1,831,621 | 630.9 to 636.8 (1.000) | 635.4 to 642.0 | 656.1 to 664.0 | 656.1 to 664.0 |
| Tasks 10K pull | 1; 739,619 | 305.0 to 298.7 (0.310) | 301.6 to 302.0 | 338.5 to 339.7 | 338.5 to 339.7 |
| Tasks 100K pull | 4; 7,370,671 | 3,903 to 3,047 (0.002) | 3,894 to 3,044 | 4,002 to 3,080 | 4,002 to 3,080 |

| Live TLS pull | Records/s | B/op | Allocs/op | Peak MiB | Retained MiB | GCs/op |
|---|---:|---:|---:|---:|---:|---:|
| Memory 10K | 142.0K to 144.3K | 60.4 MiB both | 69.6K both | 22.68 to 19.66 | 3.65 both | 7.32 to 7.55 |
| Memory 100K | 158.5K to 157.0K | 609.5 MiB both | 689K both | 193.6 to 227.1 | 36.35 both | 10.0 to 9.6 |
| Tasks 10K | 32.8K to 33.5K | 266.3 to 246.0 MiB | 254K to 244K | 144 to 145 | 21.29 both | 3.0 to 2.8 |
| Tasks 100K | 25.6K to 32.8K | 3.21 to 2.44 GiB | 4.90M to 2.40M | 1,044 to 957 | 212.8 both | 4.67 to 3.33 |

The 100K task pull improved by 21.95% with 51.02% fewer allocations
(both p=0.002). The 10K task pull allocated 7.63% fewer bytes (p=0.002)
but its latency change was inconclusive. No wire-only wall time changed
significantly. The improvement is in task processing, not a smaller
transfer or a faster network.

With compact bias publication, the short 10K memory pull measured
67.87 to 72.45 ms (+6.74%, p=0.026). The reverse-start repeat with 12
samples per side and 30 pulls per sample did not reproduce the slowdown
or show a tail change. Its peak fell (p=0.042) while GC frequency rose
(p<0.001). At 100K the peak difference was inconclusive (p=0.242) and GC
frequency fell (p=0.006). Neither case establishes a memory pull speedup.

At 500K, two samples per side, one operation per sample, before compact
bias publication, so these are directional only. Each latency percentile
equals the one timed observation. No 1M TCP run: the 1M results above
are in-process only, given the baseline setup cost and shared-host memory.

| 500K records | Pages; body bytes | Wire ms | Live pull s | Records/s | B/op | Allocs/op | Peak MiB | Retained MiB | GCs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Memory | 3; 9,198,752 | 16.05 to 18.53 | 2.514 to 3.174 | 211.6K to 157.6K | 3.385 GiB both | 3.443M both | 649 to 662 | 181.7 both | 18 to 18.5 |
| Tasks | 17; 36,870,435 | 77.72 to 86.42 | 39.03 to 20.17 | 12.85K to 24.79K | 29.23 to 13.24 GiB | 76.32M to 11.83M | 5,048 to 4,146 | 1,065 both | 9 to 4 |

The first two 500K memory baselines differed widely (1.898 and 3.129 s).
A repeat with the final projection, six samples per side and two transfers
per sample, gave **3.291 to 3.298 s** (p=0.818), 151.9K to 151.6K records/s,
p50 3.256 s both, p95/p99 3.350 to 3.337 s. Both allocated 3.385 GiB in
3.443M allocations and retained 181.7 MiB. Peak was 629.2 to 605.7 MiB
(p=0.084), collections 16.5 to 17 (p=0.374). The initial apparent slowdown
did not reproduce.

```powershell
# Run on both builds, using the same benchmark sources; alternate the blocks.
go test -p=1 -run '^$' -bench 'SyncNetwork$/^(10K|100K)$/^wire$' -benchtime=100x -count=3 .\internal\memorysync .\internal\tasksync
go test -run '^$' -bench 'SyncNetwork$/^(10K|100K)$/^pull$' -benchtime=5x -count=3 .\internal\memorysync
go test -run '^$' -bench 'SyncNetwork$/^10K$/^pull$' -benchtime=30x -count=6 .\internal\memorysync
go test -run '^$' -bench 'SyncNetwork$/^10K$/^pull$' -benchtime=5x -count=3 .\internal\tasksync
go test -run '^$' -bench 'SyncNetwork$/^100K$/^pull$' -benchtime=3x -count=3 .\internal\tasksync
$env:MAISTR0_SYNC_BENCH_LARGE = '1'
go test -run '^$' -bench 'SyncNetwork$/^500K$/^pull$' -benchtime=2x -count=3 -timeout=1800s .\internal\memorysync
```

### CPU attribution for live pulls

One CPU profile per build and record family, `-bench 'SyncNetwork$/^10K$/^pull$'`
and `-benchtime=20x`. Seconds below cover the **whole profile** including
fixture setup, capture, warm-up and heap measurement, not a single pull.
Cumulative costs overlap. In particular the handler includes paging and
writing, and decoding includes decompression. Task sizing moved some
`json.Marshal` work to `json.Encoder`; the `Marshal` row alone is not a
measurement of total serialization cost.

| Profile duration or cumulative CPU seconds | Memory before to after | Tasks before to after |
|---|---:|---:|
| Wall duration | 2.24 to 2.01 | 8.74 to 8.44 |
| Sampled CPU | 3.28 to 2.80 | 15.43 to 14.57 |
| ServeSnapshotRequest | 1.12 to 1.07 | 5.23 to 4.81 |
| Indexed memory page / task selection and paging | 0.68 to 0.66 | 0.41 + 2.08 to 2.26 |
| WriteSyncJSON | 0.44 to 0.41 | 2.74 to 2.54 |
| Exchange.decodePage | 0.60 to 0.56 | 3.12 to 3.20 |
| EncodeSyncBody (includes compression) | 0.10 to 0.08 | 0.43 to 0.42 |
| DecodeSyncBody (includes decompression) | 0.07 to 0.09 | 0.37 to 0.43 |
| json.Marshal | 0.33 to 0.35 | 4.25 to 2.08 |
| json.Unmarshal | 1.09 to 1.06 | 2.75 to 2.77 |

### Interpreting the regressions

- **Memory serve and pull at 100K** are unchanged within noise. Their
  direction changed between sets: an earlier six-sample set measured them
  5% and 22% faster, this one 11% and 15% slower, both with p>0.05 and
  20-30% spread. Allocations, bytes and collections are identical, and this
  phase preserved the index scan and added a published-bound check on
  continuations.
- **Retained heap after bbolt merges** initially rose by 0.16 MiB at
  100K. Compact bias publication reversed this in the mixed-record fixture
  at all measured sizes. The experience-only 100K bbolt peer cycle still
  retained 0.21 MiB more, consistent with a larger freelist after more
  commits. Its peak and latency both fell. Do not extrapolate the mixed
  fixture's retained savings to that workload.
- **100K task push/64 MiB peak** rose 9.3% while allocations fell 99.6%. The
  pages are identical. Before, sizing marshalled every task and the resulting
  garbage triggered collections while only the fixture was live. Now the
  first collections fall while page bodies are live, which sets a higher
  heap goal. With `GOGC=5`, all three baseline runs and one of three
  candidate runs peaked at 304.4 MiB. This suggests a GC timing effect,
  not a larger minimum live set. A ten-sample repeat still trended higher
  at default GC (468.5 to 512.2 MiB, p=0.086), despite 1.774 to 1.695 s
  (p=0.035), 100,404 to 408 allocations (p<0.001) and unchanged retained
  heap. The observed peak matters for capacity planning.
- **100K memory pull/1 MiB peak** rose 13.4% with identical bytes allocated.
  With `GOGC=5`, nine samples per side, the peaks were 60.20 and
  60.21 MiB (p=0.75) and bytes allocated matched, so the difference is
  collector timing, not more live memory. At 500K both candidate samples
  (549 MiB) were within the baseline's range (396 and 554 MiB); at 1M the
  candidate median was lower (1,112 to 977 MiB).

### Task page read-lock hold

The baseline held the manager read lock for `All()`, which copied and
sorted every task, on every request, including incremental pulls. Sizing
and encoding ran after the lock was released. `SyncPageForPeer` holds the
lock while it scans the history, sorts the page window, and copies and sizes
one page. Writers wait for that hold. Hold time per request on an in-process
manager, measured with a temporary benchmark that was not committed; median
of five or six runs of five iterations (three runs of three at 1M):

| History | Baseline `All()` | Incremental, 100 unseen tasks | First 1 MiB page | First 64 MiB page |
|---|---:|---:|---:|---:|
| 10K | 16.8 ms | 1.79 ms | 7.62 ms | 84.4 ms |
| 100K | 194 ms | 26.6 ms | 57.8 ms | 273 ms |
| 1M | 2.54 s | 292 ms | 632 ms | 843 ms |

A full 64 MiB page, the default `sync_max_bytes`, now holds the lock longer
for histories up to at least 100K tasks: about 68 ms longer at 10K and 79 ms
at 100K. A CPU profile at 100K attributes 63% of that hold to JSON sizing,
14% to copying and 8% to sorting. Full pages are sent on first contact, to
peers whose watermarks are ahead of the server's, and to peers without
incremental sync. The orchestrator sends each node the watermarks that node
last reported, so steady-state pulls are incremental and hold the lock 7 to
9 times shorter than before. At 1M every case holds it at least 3 times
shorter.

### Rejected or not pursued

- **Cached encoded records for memory pushes.** Keeping each record's
  `json.RawMessage` to avoid re-encoding raised bytes allocated by 256%.
- **Encoding and posting one task page at a time.** With the same full
  sizing preflight, eight samples per side at 100K/64 MiB showed peak heap
  rising from 512 to 685 MiB (+33.8%, p=0.002), allocated bytes from 619
  to 1,033 MiB (p=0.001), and no latency win (1.754 to 1.783 s, p=1.000).
  At 10K/1 MiB, six samples per side, bytes rose 7.15% and collections
  rose from 0.6 to 1 per push. Reverted; all pages are still encoded
  before the first POST.
- **Streaming per-page merges.** Merging each pulled page before the last
  one arrives would import records from a pull that later fails validation,
  for example on a changed upper watermark. The documented rule is that a
  rejected pull imports nothing.
- **Receiver slice reuse.** Already measured in
  [P25](#memory-snapshot-receiver-assembly-2026-12-18): fewer bytes
  allocated, no faster fetches, and more memory kept live. A token-level
  streaming decoder would save at most one page body, bounded by the request
  limit, and was not attempted.
- **A maintained task page index.** Ordering tasks by origin and sequence on
  every update would add write-path cost and state to remove a scan that
  the 1 MiB results show is no longer dominant.
- **bbolt `InitialMmapSize`.** On Windows, bbolt grows the database file to
  the mmap size, so it inflates small stores on disk.
- **Merge transaction sizes** of 1, 4 and 16 MiB (see above).
- **Header-only push state with an in-memory leader.** No measurable benefit.
- **Streaming the experience fingerprint through a `json.Encoder`.** The
  encoder's trailing newline changes the hash, so stored keys would change.
- **Sizing task pages outside the read lock.** Copying enough tasks under
  the lock to fill a page needs either a proven lower bound on each task's
  encoded size or copying in chunks, which gives up the page's single-lock
  consistency. Either adds a second paging path for the cold-pull case only.
- **Faster legacy `syncRecordID` formatting.** The `%x` path for records
  without origin metadata did not appear in profiles.

### Remaining costs

- Task GET pages still scan the full history under the manager read lock,
  and a full first page sizes up to `sync_max_bytes` of tasks under it; see
  [Task page read-lock hold](#task-page-read-lock-hold).
- Pulls accumulate the complete snapshot before merging, so pull memory
  still grows with the dataset; see the 500K and 1M rows.
- `experienceFingerprintKey` still marshals each experience to JSON for
  hashing. The stored key bytes depend on that encoding.

### Phase 3 verification

Regression cases cover page JSON and cursors against stateless selection,
normalized request IDs and copy ownership, oversized records, immutable
bias snapshots and fallback, interrupted merges and reopens for carried
and generated positions, task checkpoint equivalence and failed batches.
The shared TLS harness also ran under the Windows race detector at 10K
(`-run '^$' -bench 'SyncNetwork$/^10K$' -benchtime=1x`, both packages).
Race-instrumented timings are not part of the comparisons.

The final native and Windows race runs each passed 60 packages and the
Ubuntu WSL race run passed 58. The dashboard passed 98 tests. All 68
fixture hashes matched across regeneration. Build, vet, module tidy diff,
LF-normalized Go formatting and Windows/Linux/Darwin lint were clean.

## Phase 4 routing and scheduling

20 Dec 2026, Windows amd64, Ryzen AI 9 HX 370, Go 1.27.5, shared host.
The baseline is the validated **post-Phase-3 working tree**, not Git HEAD.
Saved test binaries and a source overlay used the same fixtures on both
sides. `-cpu=4`, alternating A/B/B/A blocks, benchstat medians. Profiling
was separate from the comparison. The [policy comparison](./scheduler-evaluation.md#phase-4-policy-comparison)
uses a virtual clock, not these wall times.

### What the profiles changed

- After a load update, rebuilding the full sorted registry cache accounted
  for 75.46% of allocation space in the 32-node selection profile. Copying
  telemetry histories alone accounted for 57.21%. The private sorted cache
  now copies node headers under the registry lock. It is only read under
  that lock; callers still receive their own nested inventory copies.
  Scheduling views omit histories even on misses. Cache rebuilding fell to
  18.74% of a much smaller allocation profile. Load still invalidates the
  cache and publishes a delta. Router filtering compacts its owned slice,
  and queued counts come directly from the pending map rather than a
  second node index.
- A request with 16 eligible nodes fetched the same 256 experiences 16
  times. This exceeded bbolt's 128-record recent cache. In the mixed-store
  history profile, bbolt throughput lookup took 29.91% of CPU samples,
  JSON unmarshal 27.60%, and in-memory throughput lookup 26.93%
  (cumulative, not additive). One lazy plan-scoped read now supplies all
  rates. Non-latency ranking defers the rate calculation to the winner
  unless debug diagnostics need all factors. No new persistent cache,
  store interface requirement, wire change or weight tuning.
- The direct/transparent profile included network and runtime work
  (`runtime.cgocall` 26.2% flat CPU), test request construction, headers
  and logging. Typical isolated header normalization was about 0.45 us.
  No evidence justified custom JSON, different header semantics, weakening
  logging, or bypassing the eligibility checks. Explicit-model requests
  retain their input bytes; automatic model injection still re-encodes.
  Task queue counting still scans task history; this is not a benchmark
  of a coordinator with a large persisted backlog.
- On 16-way bursts, cached snapshot reads accounted for 40.64% then 38.35%
  of sampled mutex delay; total sampled delay was 1.36 then 1.83 s, not
  normalized by requests. Blocking was dominated by channel/select waits.
  No claim of lock-contention improvement. Post-run sampled live heap for
  load-changing selection was about 1.5 then 2.0 MiB, dominated by runtime
  sites, not a live plan/history. This coarse sample cannot establish a
  retained-heap win or bound peak memory during concurrent reads.

### Matched measurements

Eight samples per build, 750 ms target. Times and bytes are per decision;
bytes in KiB. All time differences except the cached case and all byte
reductions had p < 0.001. The inventory fixtures use 32 nodes, eight models
each and 60 samples per telemetry series. Both history backends use 16
nodes and 256 successful synthetic outcomes with 512-byte output.

| Workload | Before us | After us | KiB before / after | Allocations before / after |
| --- | ---: | ---: | ---: | ---: |
| Cached selection | 46.36 | 49.12 | 116 / 93 | 120 / 117 |
| Selection after load update | 173.97 | 60.38 | 479 / 115 | 798 / 123 |
| Memory, quality | 681.51 | 43.89 | 1192 / 80 | 95 / 57 |
| Memory, latency | 624.2 | 117.0 | 1192 / 110 | 96 / 73 |
| bbolt, quality | 7351.7 | 440.4 | 5814 / 369 | 12666 / 844 |
| bbolt, latency | 7283.4 | 527.5 | 5814 / 399 | 12667 / 861 |

The cached time change was inconclusive (p = 0.505). Empty-history
transparent HTTP first looked **slower** (93.37 to 116.14 us, p = 0.015).
A longer 12-sample, two-second repeat reversed direction (85.19 to
80.50 us, p = 0.010). Treat the timing as inconclusive. Bytes fell
about 9% in both. Direct HTTP, slow streaming and empty-history heterogeneous
batch times showed no consistent gain. Sub-millisecond Windows per-request
samples sometimes rounded to zero; do not interpret those p50s as free work.

**Populated-history loopback HTTP.** 16 simultaneous transparent requests
per batch, three synthetic workers with one/two/four slots and 3/1/0 ms
delays. The first attempt with the default test transport produced 502
transport failures in three baseline samples. About 15K loopback sockets
were in TIME_WAIT; the exact cause was not proven. Discarded that whole
comparison. Both sides were rerun with the same benchmark-owned transport
allowing 16 idle connections per host, not a production transport change.
Ten two-second samples per build, 22,096 / 41,360 timed requests. All
returned 200; no outstanding reservations. All listed p < 0.001.

- Batch time 17.15 to 9.52 ms; 932.8 to 1,680.5 requests/s (+80.2%).
- Mean admission time per request 774 to 643 us (-16.8%). This measures
  `Reserve` including validation and waiting, **not** queue-only residence.
- Individual request p50 12.99 to 4.61 ms, p95 17.07 to 8.41 ms and p99
  18.84 to 11.01 ms. These are medians of per-sample quantiles.
- Allocated per batch 17.88 to 6.26 MiB and 38.01K to 15.16K allocations.

**Local real inference.** A session-only loopback fixture ran the transparent
Ollama HTTP route with 16 logical candidates, the same 256-record bbolt
history, and **one** actual `smollm2:135m` engine on the local machine.
A test transport stripped the worker proxy prefix, so this excludes a real
worker process, LAN, pairing and TLS. No downloads. Two requested CPU threads,
512 context, deterministic generation capped at 24 tokens, 41 prompt tokens.
Each build ran eight batches, excluding the first warm-up in each and timing
eight sequential streams per batch. Both produced 912 output tokens. The
first harness checked capacity on the terminal model frame, before handler
return; discarded that run and drained HTTP through EOF and joined the
server before checking capacity. No leak reproduced after that correction.

- Median of batch medians from client POST to first **nonempty decoded
  response text**, not headers: 23.42 to 15.40 ms (-34.2%, p < 0.001).
  End-to-terminal-frame median 89.28 to 77.00 ms (-13.8%). Reciprocal
  mean client time 9.22 to 10.17 requests/s, not saturated cluster capacity.
- Across 64 warm observations each, TTFT p95/p99 was 39.17/41.74 to
  17.11/17.41 ms. Terminal p95/p99 was 177.34/186.15 to 173.52/189.55 ms:
  p99 **did not improve**. These small-sample tails are descriptive only.
  Ollama load median 3.78 to 3.31 ms, prefill median 6.08 to 6.02 ms;
  prefill p95 also changed (22.54 to 7.09 ms), so not all TTFT variation
  can be attributed to scheduling.
- Engine-reported decode 176.2 to 177.6 tokens/s (mean per batch, p = 0.505).
  **No demonstrated decoder speedup.** Ollama reported zero VRAM bytes.
  Physical accelerator utilization, multi-engine load avoidance and fleet
  failure rates remain unmeasured. Simulation results are not hardware gains.

Reproduce the retained benchmark fixtures on both source trees using the
same [test file](../internal/orchestrator/profile_benchmark_test.go), saved
binaries and alternating order. Run the first command twice per build for
eight samples and the second twice per build for ten. Use separate profile
runs with `-cpuprofile`, `-memprofile`, `-mutexprofile`, `-blockprofile`,
then `go tool pprof -top` with `-alloc_space` and `-inuse_space` for heap.

```powershell
go test .\internal\orchestrator -run '^$' -bench '^Benchmark(RoutingHistory|RouterCandidateSelectionTelemetryHistory(WithLoad)?|ProfileHeterogeneousRouting|ProfileRouting)$' -cpu=4 -benchmem -benchtime=750ms -count=4
go test .\internal\orchestrator -run '^$' -bench '^BenchmarkProfileHeterogeneousRoutingHistory$' -cpu=4 -benchmem -benchtime=2s -count=5
```

### Phase 4 verification

Regression tests cover delayed probes racing removal, loss of health or
a newer heartbeat, and engines becoming unready while routed requests or
workflow tasks wait for capacity. History tests check assignment and factor
equivalence, snapshot lifetime and no reads for wholly ineligible plans.

All 60 Windows test packages passed natively and under the race detector.
The Windows race run stopped after 36 packages; the remaining 24 passed
separately, and the combined package list matched the native run. The full
Ubuntu WSL race run passed 58 packages. The dashboard passed 98 tests and
all 68 fixture hashes matched after regeneration. Build, vet, module tidy
diff, LF-normalized Go formatting and Windows/Linux/Darwin lint were clean.

## Phase 5 sharding and heterogeneous hardware (2026-12-20)

20 Dec 2026, Windows 11 amd64, Ryzen AI 9 HX 370 with a Radeon 890M
integrated GPU (UMA), XDNA NPU and 81,528 MiB RAM, Go 1.27.5, shared host.
The initial baseline is the validated **post-Phase-4 working tree**. The
second comparison isolates topology ranking and planner changes against
the first five fixes below. The policy evaluation is a simulation. The
[paired hardware run](#managed-single-node-versus-two-machines) used the
deployed release, not either planner test binary.

### Findings fixed

Each finding has a regression test that fails without the fix.

| Finding | Problem | Change | Regression test |
| --- | --- | --- | --- |
| A | Vulkan reports an integrated GPU's driver budget as free memory: 77,452 MiB free when the host had about 18,240 MiB available. The planner treated host RAM as device memory. | `hardware.LimitUnifiedMemory` caps `unified_memory` runtime readings at host memory available at the same probe, or zero when unknown. | `TestLimitUnifiedMemoryUsesRuntimeDeviceMatching`, `TestRuntimeTelemetryLimitsUnifiedMemoryToHostAvailable`, `TestRuntimeProbeKeepsIntegratedGPUUnifiedMemory` |
| B | A Windows NPU whose name lacks the vendor reported an empty vendor. | When the name gives no vendor, read the vendor from the PnP `PCI\VEN_xxxx` ID. Admission stays name-based. | `TestDetectWindowsNPUDevicesUsesPCIVendorFromInstanceID` |
| C | Placement chose engines another group held. Claiming them then failed, although free nodes could hold the model. | Placement skips held engines. It returns 409 only for a held pinned node or head, or when the model fits only with held engines. | `TestShardGroupPlacementSkipsEnginesOwnedByOtherGroups` |
| D | NVIDIA nodes reported only startup per-device free memory; `nvidia-smi` refreshed only aggregates. | The same `nvidia-smi` call returns per-GPU readings. A failed probe clears them; runtime readings still take precedence. | `TestNVIDIATelemetryRefreshesPerDeviceFreeMemory`, `TestParseNVIDIAUsage*` |
| E | Explicit vLLM tensor-across-nodes planning ignored the minimum link speed. | Node selection applies the same link requirement as the other modes. This is library-only; the managed API does not set these fields. | `TestPlanVLLMTensorAcrossNodesSelectsNodesMeetingLinkMinimum` |
| F | ID-first selection chose two 1 Gbps nodes over two equally capable 10 Gbps nodes in both runtimes. Automatic GGUF stopped at the first fit. | Rank comparable snapshots within the minimum fitting size; compare installed idle workers together after a local refusal. | `TestPlanPrefersFasterFittingLinks`, `TestPlacementUsesComparableObservationsOnly`, `TestGGUFProvisioningLoadsLocalBeforeDownloading` |
| G | A valid head could be missed, a draining node selected or another runtime's RPC capability borrowed. | Prefer a matching head, exclude draining candidates and scope validation to the engine. | `TestManagedPlacementObservations`, `TestManagedNPUValidationIsRuntimeSpecific`, `TestManagedPlacementRanksWorkersWithoutReorderingPins` |
| H | An identical pin edit stopped and started all three processes and replaced the reservation. | A verified ready group with unchanged saved pins, live engines, valid network and matching head keeps its reservation with zero stop/start calls. Failed workers and mismatched models still take the rebuild path. | `TestShardMembershipRepeatedPinsReuseOnlyReadyEngines` |
| I | Recovery published ready before saving; on failure requests could run after capacity was released. | Reserve, save, recheck authority, publish reservation and readiness together. Skip completed recovery entries. | `TestShardRecoveryFailedSaveDoesNotPublishReadiness`, `TestShardRecoveryLosingAuthorityDoesNotRestoreCapacity` |
| J | A llama.cpp head reported local HTTP health after dropping an incompatible worker. | Fail the current RPC launch on recognized startup diagnostics. Reset the flag per launch; no raw child output retained. | `TestRPCHandshakeFailureRejectsHealthyLocalFallback` |

The [deduplication benchmark](../internal/shardgroup/shard_intent_benchmark_test.go)
used `time.Sleep` to wait for concurrent callers. In 40 separate runs at
`-cpu=2` on a CPU-contended host, it failed 7 times with `provisioner calls
for 8 concurrent callers = 2, want 1`. A deterministic arrival barrier
replaced the sleep, and 40 further contended runs all passed. The timing
fell from 1,627 to 18.85 us per operation because the benchmark stopped
sleeping. Production code did not change; this is not a performance gain.

### Planner and telemetry benchmarks

For A-E, `BenchmarkPlanMinimumNodeSet` ran from saved test binaries in interleaved
A/B blocks, eight samples each.

- **llama.cpp RPC, 8 to 20 nodes:** no time change was significant
  (all p >= 0.065; geomean +5.08%). Bytes and allocations were identical.
- **vLLM multiprocess** (affected by Finding E): no significant time change
  (all p >= 0.195; geomean -2.04%). Bytes and allocations were identical.
- An earlier sequential before/after run showed planner time rising 45-104%.
  The interleaved run did not reproduce it, so it was host drift. It is
  discarded rather than reported as a regression.
- Telemetry allocations did not change: `ApplyRuntimeDevices` allocated
  384 B in 4 allocations, and `ProfileTelemetry` 640 B in 8. Their sequential
  times fell (389 to 260 ns, and 949 to 659 ns). Those runs were not
  interleaved, so no speedup is claimed.
- Finding C adds one owner map per placement, built under the read lock.
  Group creation is not a hot path, and it was not benchmarked separately.

### Topology ranking and duplicate work

The first ranking candidate added four allocations per vLLM plan (+2.44%
bytes at 16 nodes and +3.28% on mixed links). A two-second 16-node
`alloc_objects` profile attributed 31.15% flat to `deviceSignature`. It
was computing the first GPU's signature twice in each class and checking
the selected class again. Compare only subsequent GPUs with the first;
keep full validation for pinned and fallback pools. The llama.cpp searches
share read-only spans of the sorted devices and can stop at a one-device
whole-model fit.

Final benchstat medians against **A-E before ranking**. Four ABBA cycles,
eight samples per binary per workload, `-cpu=4 -benchtime=350ms -benchmem`.
The mixed-link workload uses four GPUs and the 70B fixture. The benchmark
covers the pure planner, not history retrieval, managed-engine calls,
model loading or inference.

| Planner / fixture | Time before to after (us) | Time p | KiB/op before to after | Allocations/op before to after |
| --- | ---: | ---: | ---: | ---: |
| llama.cpp, 16-node subset | 44.44 to 37.36 (-15.93%) | 0.001 | 63.52 to 47.57 | 281 to 252 |
| vLLM, 16-node subset | 40.59 to 37.19 (inconclusive) | 0.083 | 40.34 to 40.50 | 438 to 386 |
| llama.cpp, mixed links | 11.50 to 10.21 (-11.21%) | 0.038 | 14.60 to 11.60 | 88 to 88 |
| vLLM, mixed links | 12.57 to 10.72 (-14.74%) | 0.007 | 10.97 to 10.86 | 135 to 115 |

Across these four cases the geometric means changed by -12.61% time,
-12.30% bytes and -9.42% allocations. **16-node vLLM still used 0.41%
more bytes**, despite fewer allocations. The first ABBA pass had different
absolute timings and no significant vLLM timing change. Do not extrapolate
these short shared-host measurements to inference. No cache or pooled state
was introduced.

### Placement policy evaluation

The [placement policy evaluation](./shard-planner.md#placement-policy-evaluation)
compares nine policies on three fixtures and three models, with 512 MiB
reserve per device rather than the managed 2048 MiB. Of nine ID-first
versus ranked choices, seven were unchanged. Mixed-link 70B moved from
170.1 to 17.0 s estimated remote cold load and from 20.4 to 20.6 estimated
tokens/s. Heterogeneous 70B moved from 289.1 to 17.0 s and from 3.0 to
21.6 tokens/s. Heterogeneous 8B and 32B remained at 74.7 and 5.5 versus
168.2 and 45.8 for the assumed-bandwidth oracle. No history was supplied
for these single-node choices. These are cost estimates, not measurements.

### Real hardware: llama.cpp on one machine

The model was Llama 3.2 3B Instruct Q4_K_M (1.87 GiB, 29 of 29 layers
offloaded), run with llama.cpp b13549 Vulkan and AMD driver
32.0.32015.7029. Both configurations used the same 890M:

- **Single:** one `llama-server`.
- **Loopback:** a head plus one `rpc-server` on `127.0.0.1`, with layers
  split 1:1.

Loopback measures RPC protocol overhead without a network interface or any
added capacity. It is **not** a distributed result. mAIstr0 did not manage
these processes.

`llama-bench` (pp512 and tg128 tokens/s, mean ± standard deviation):

| Configuration | pp512 | tg128 |
| --- | ---: | ---: |
| Single, run 1 | 869.16 ± 19.80 | 31.39 ± 0.24 |
| Single, run 2 | 866.22 ± 16.77 | 33.09 ± 0.85 |
| Loopback RPC, split 1:1 | 765.26 ± 14.56 | 30.24 ± 0.48 |

`llama-server` used `-c 4096 -np 1`, a 115-token prompt, 128 generated
tokens, temperature 0 and no prompt cache, streamed over HTTP. Figures are
medians of seven runs after one warm-up, with ranges in parentheses.
TTFT is the time to the first nonempty content event.

| Metric | Single | Loopback RPC |
| --- | ---: | ---: |
| Start to healthy (load) | 9.99 s | 14.37 s |
| TTFT | 187.1 ms (176.1-222.7) | 227.9 ms (184.7-308.6) |
| Prompt tokens/s | 664.8 (615.5-679.9) | 556.9 (529.9-630.7) |
| Generation tokens/s | 31.2 (31.0-32.0) | 29.9 (29.6-30.8) |
| Request total | 4,263.6 ms (4,157.0-4,285.6) | 4,478.9 ms (4,350.7-4,553.5) |

Buffers in MiB, read from `llama-server -lv 4`:

| Buffer | Single | Loopback RPC |
| --- | ---: | ---: |
| Model weights on the GPU | 1,918.35 | 1,918.35 (852.89 RPC + 1,065.46 local) |
| Model weights in host-visible memory | 308.23 | 308.23 |
| KV cache | 448.00 | 448.00 (240.00 RPC + 208.00 local) |
| Compute | 104.03 (70.01 GPU + 34.02 host) | 294.15 (106.04 RPC + 106.04 local + 82.07 CPU) |

The split adds about 190 MiB of compute buffers. It saves no memory, and on
this run prompt processing was 12% slower and generation 4% slower. It does
not establish whether another machine or a different workload would help.

**Worker loss.** Killing the RPC worker made the next request fail with a
connection reset after 733.5 ms. The head then exited with `0xC0000409`
after logging `Remote RPC server crashed or returned malformed response`.
llama.cpp cannot continue with fewer workers. With auto-repair enabled,
mAIstr0's health sweep and reconciler restart the whole group. Degradation is
detected over 5 s sweeps, and repair starts on a later 5 s reconcile pass.
Failed repairs back off from 10 s to at most 5 minutes. Every repair reloads
the model, which took 10-14 s for this 3B model.

**Earlier two-node attempt.** A worker with an RTX 2070 (8,220 MiB, 7,449 MiB free)
was reached over a 2.5 Gbps Windows network bridge. Weight upload failed
with `recv failed (bytes_recv=5791820, size_to_recv=10985396)`, and the
worker entered a reconnect loop. Pings, including fragmented 8 KB pings,
succeeded. No inference figures came from that attempt. The later managed
test isolated a working route but did not identify a specific driver fault.

**Probe cost.** `llama-server --list-devices` took 344-355 ms in five runs.
The node agent probes every 5 seconds (`hardwareProbeInterval`), as it did
before this phase. Phase 5 parses the same output, so its cost is unchanged.

### Managed single node versus two machines

**The model fit on one machine. Adding a remote worker reduced useful
serving throughput by 64.8%.** The [procedure and runner](./hardware-validation.md#managed-llamacpp-on-two-windows-machines)
used matching b13559 on Windows, mAIstr0 0.1.1.26, Llama 3.2 3B Instruct
Q4_K_M, context 4096 and a 1 Gbps path. A was a Radeon 890M host with a
managed local RPC worker; B added an RTX 2070 Max-Q worker. These were
pinned groups, **not** a before/after of the new source. Do not compare
these directly with the b13549 direct-server test above.

AB then BA, one warm-up and seven measured sequential streams per group.
All 28 requests completed with 200 input and 128 generated tokens. Rates
come from server timings; TTFT is client time to first nonempty content.
Parentheses give ranges across the 14 samples per configuration.

| Metric | Single, split 28 | Pair, split 26,2 |
| --- | ---: | ---: |
| Create to ready including model load, AB / BA (s) | 11.692 / 11.866 | 47.108 / 47.116 |
| Median TTFT (ms) | 343.16 (319.94-401.98) | 662.64 (596.91-727.12) |
| Median prompt tokens/s | 585.87 (499.80-628.03) | 302.66 (275.58-336.00) |
| Median decode tokens/s | 28.253 (27.431-28.915) | 9.713 (9.530-9.877) |
| Median total (ms) | 4,837.46 (4,732.17-4,973.72) | 13,754.14 (13,463.56-13,995.86) |
| Measured serving time, both blocks (s) | 67.837 | 192.653 |
| Useful generated tokens/s | 26.42 | 9.30 |
| Useful generated tokens/s including setup and warm-up | 17.60 | 5.67 |
| Mean adapter TX / RX during load (MiB/block) | 0.601 / 0.064 | 380.907 / 9.180 |
| Mean adapter TX / RX during seven streams (MiB/block) | 1.697 / 0.172 | 45.959 / 457.872 |

Useful throughput divides 1,792 generated tokens by the combined serving
intervals. The inclusive variant adds both setup times and both warm-up
durations to the denominator, not monitoring gaps or teardown. Startup is
not isolated disk I/O. The NIC counters cover the whole adapter, not just
RPC bytes. We verified the head's relay socket and the paired connection
on that route before and after the measured streams.

In both control blocks the remote GPU aggregate stayed at 7,674 MiB free
and 0% utilization. With the pair it went from 7,674 to 7,451 MiB free
and 0% to 22% utilization. The deployed per-device reading stayed at
7,451 MiB even in the controls. The older head reported 77,452 MiB of
free UMA budget. Neither stale value was taken as actual available memory.
Host available RAM before and after serving (MiB, AB then BA) was
18,636 to 17,829 and 19,282 to 18,042 for A; 19,392 to 18,320 and
18,503 to 18,487 for B. These are noisy host snapshots, not model working
sets or dedicated VRAM. Together the connection, traffic and GPU evidence
support remote participation, not exact per-device tensor accounting.

**Failure exercise.** After the AB pair, the runner stopped only the
verified local test worker. Elapsed from interruption: observed degraded at
0.530 s, failed at 13.913 s, ready after explicit Start at 62.042 s
(`26,2` again), and a new 128-token completion at 78.352 s. One rebuild
is not an automatic recovery guarantee. The original incompatible-worker
run was discarded despite successful HTTP responses; both matched-build
bridge timeouts remain failures. No distributed vLLM hardware, model too
large for one host, alternative split or concurrent throughput was tested here.

### Rejected or deferred

- **Device-name tables or guaranteed path speeds.** Rejected. Use historical
  effective throughput and control-call time as coarse preferences only.
  A 2.5 Gbps bridge stalled where the 1 Gbps route worked.
- **Capacity-weighted all-node default.** Rejected. It increased estimated
  load time and never improved decode speed on identical devices.
- **Free memory as a speed signal.** Rejected. Greedy-by-free-memory picked
  the UMA 890M.
- **Host RAM for unknown device memory.** Rejected. The planner treats unknown
  free memory as unusable.
- **Caching the runtime device probe.** Not attempted. It was not measured
  as a node-agent bottleneck, and a cache would publish stale free memory.
- **Live migration or partial worker recovery.** Not attempted. llama.cpp RPC
  aborts the head when a worker is lost.
- **Changing the split without reload.** Not supported. Reuse only applies
  to an identical verified saved pin request. A deliberate Restart reloads.
- **Treating HTTP readiness as device attestation.** Rejected. Startup
  diagnostic detection is best effort: a missing, changed or late message
  may evade the check. Forcing one RPC device index per node would also
  misrepresent multi-GPU workers.

Reproduce the microbenchmarks with saved binaries in alternating order. Run
the deduplication benchmark as 40 separate processes while the host is busy:

```powershell
go test .\internal\shard -run '^$' -bench '^BenchmarkPlanMinimumNodeSet$' -benchmem -count=4
go test .\internal\shard -run '^$' -bench '^BenchmarkPlanMixedLinks$|^BenchmarkPlanMinimumNodeSet$/./subset/nodes=16$' -cpu=4 -benchtime=350ms -benchmem
go test .\internal\shard -run '^TestPlacementPolicyEvaluation$' -count=1
1..40 | ForEach-Object { go test .\internal\shardgroup -run '^$' -bench '^BenchmarkShardReconcilerIntentDeduplication$' -cpu=2 -count=1 }
```

### Phase 5 verification

From the repository root with `GOFLAGS=-buildvcs=false`:

- `go build .\...`, `go vet .\...` and `go mod tidy -diff` passed.
- `go test -p=2 -count=1 -timeout=600s .\...` and
  `.\build\test-race.ps1 -p=2 -count=1 -timeout=600s .\...` each passed
  60 packages. Ubuntu WSL `go test -race -p=2 -count=1 -timeout=600s ./...`
  passed 58. Both minimum-set searches matched 4,000 exhaustive trials
  each. Eight repeated Windows race runs covered the handshake, membership,
  placement and recovery regressions.
- `node --test web\app_test.js` passed 98 tests.
  `go generate .\contracts .\internal\scheduler` left all 68 fixture hashes unchanged;
  `go test -count=1 .\contracts .\internal\scheduler` passed.
- LF-normalized `gofmt -l` checked 719 files. `python .\scripts\check_doc_links.py`
  checked 59 Markdown files. Both passed, as did `git diff --check`.
  The PowerShell parser and offline relay-order checks passed. After the
  hardware run the script gained a stricter endpoint-order check and
  another connection check after recovery inference; these edits were
  not rerun on the live cluster.
- `golangci-lint run --timeout=5m` reported no issues on Windows, Linux or
  Darwin. `GOOS=freebsd go vet ./internal/hardware` still fails with
  `undefined: totalMemoryMB`; this pre-existing platform limitation was
  not changed.

### Phase 5 change map

- [Hardware](../internal/hardware): `devices.go`, `hardware.go`,
  `llama_devices.go`, their tests and the four `usage_*.go` platform files.
  [Node agent](../internal/nodeagent): `components.go`, `telemetry_component.go`
  and its tests.
- [Planner](../internal/shard): `plan.go`, `plan_placement.go`, `plan_llama.go`,
  `plan_vllm.go`, `plan_test.go`, `plan_policy_evaluation_test.go` and its
  [golden](../internal/shard/testdata/golden/placement-evaluation.json).
  Shared history in [assign.go](../internal/scheduler/assign.go), worker
  preparation in [gguf.go](../internal/provisioning/gguf.go) and
  [provisioning tests](../internal/orchestrator/gguf_provisioning_test.go).
- [Group manager](../internal/shardgroup): `shard_lifecycle.go`,
  `shard_manager_{placement,lifecycle,health,state}.go`, `shard_membership.go`,
  lifecycle, manager, membership and characterization tests, plus the
  intent deduplication benchmark.
- [Supervisor](../internal/nodeagent/supervisor): `manager.go`,
  `manager_{health,lifecycle,output,process}.go`, `manager_test.go` and
  `testdata/fakeengine/main.go`. The [hardware runner](../scripts/measure-managed-shards.ps1)
  is independent of the Go release binary.
- Updated the planner, hardware validation, engine, troubleshooting,
  configuration, API and concurrency guides, the engineering plan, this
  evaluation and the [changelog](../changelog.md). No new dependency, wire
  field, configuration key or storage migration.

## Router streaming hot path profile (2026-12-26)

Measurement-only pass for the 2026-12-21 review prompt P30 (PERF-3), run
against `chat-completions-router-forwarding` @ `aa12c03` on Windows/amd64
(AMD Ryzen AI 9 HX 370, Go race-free benchmark builds with
`GOFLAGS=-buildvcs=false`).

### Baseline

`BenchmarkTransparentRouterStreamingConcurrent100` (100 concurrent
transparent router streams against the simulated worker) measured
3.76–4.48 ms/op per 100-stream batch across three runs, ~22.3–26.6K
streams/s, 3.1–3.7 MB/op, ~27.5–28.2K allocs/op — consistent with the
previously recorded ~3.64 ms/op median.

### CPU profile

`go test -bench BenchmarkTransparentRouterStreamingConcurrent100
-benchtime=20x -cpuprofile` (1.01 s of samples over a 120.75 ms window):

| Site | Share | Meaning |
|---|---|---|
| `runtime.cgocall` | 27.7% | Windows netpoll syscalls for the node HTTP connections |
| `runtime.semasleep` (via `lock2`/`lockWithRank`) | 21.8% | goroutine parking while the benchmark batch waits |
| `runtime.osyield` + GC/map misc | ~8% | scheduler and runtime housekeeping |
| `internal/orchestrator` router code | <6% | no router-internal CPU hotspot |

The workload is I/O-bound, not CPU-bound: the simulated worker's HTTP
responses and the netpoll loop dominate.

### Block profile

`-blockprofile -blockprofilerate=1` on a single-batch variant of the
benchmark (24.8 s of accumulated blocking over 10 batches):

| Site | Blocking | Notes |
|---|---|---|
| `runtime.selectgo` | 82.6% | batch synchronization waits, not contention |
| `sync.(*Mutex).Lock` | 14.7% | 80.7% of it is `sync.Once.doSlow` (one-time setup) |
| `cluster.Registry.IncrementLoad` | 6.9% (1.72 s) | write lock + snapshot invalidation per reservation/release |
| `cluster.Registry.SchedulingNodes`/`cachedNodeStatuses` | 5.6% (1.39 s) | snapshot rebuild under `RWMutex` |
| `cluster.Registry.CapacityStatus`/`Get` | ~1% | read locks |

The only recurring contention point is the registry's single `RWMutex`:
every reservation and release takes the write lock and invalidates the
cached snapshot. That is a real serialization point, but its accumulated
blocking is small relative to the batch wall clock, and the CPU profile
shows no corresponding hotspot.

### Allocation profile

Per 100-stream batch (~3.4 MB total): `handleRouterRequest` 9 MB flat
(request-body read, event records), `assignRouterRequest` 4.5 MB,
`newPerformanceWorker`/`newPerformanceOrchestrator`/`workpool` setup
one-time costs, `streamRouterResponse` 0.5 MB. Stream buffers already
come from `routerStreamBufferPool`, and the event-log append was made
amortized O(1) in `ca5b539`. Per-stream allocation is modest.

### Decision

No optimization was applied. The measured cost of the router streaming
path is I/O wait and benchmark-batch synchronization; router-internal CPU
is a small fraction of samples, and the registry-lock contention — while
real — shows no end-to-end hotspot to justify sharding a core registry
structure. Per the prompt's acceptance rule ("no optimization without a
demonstrated bottleneck"), this closes P30 with the evidence above. If a
future profile shows `IncrementLoad`/`cachedNodeStatuses` contention
growing with node count, the candidate follow-up is a per-node load
counter or snapshot-cache sharding in `internal/cluster`, measured against
this baseline.
