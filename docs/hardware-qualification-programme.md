# PHASE 9 — Hardware-Backed Performance Qualification Programme

## Overview

This document describes the reproducible hardware-backed performance qualification programme for mAIstr0. The programme measures real-world cluster performance across diverse hardware configurations, engine versions, model sizes, and workload classes.

## Benchmark Scenarios

The qualification programme tests the following scenarios:

1. **Direct inference against an engine** — Measures raw engine performance without orchestration overhead.
2. **Inference through a single-node router** — Measures routing overhead on a single node.
3. **Inference through a multi-node router** — Measures distributed routing overhead across multiple nodes.
4. **Multiple independent model instances** — Measures concurrent model serving on a single node.
5. **Managed llama.cpp RPC sharding** — Measures distributed inference across multiple workers.
6. **Managed vLLM distributed execution** — Measures tensor-parallel inference across multiple GPUs.
7. **Task decomposition and parallel execution** — Measures workflow orchestration overhead.
8. **Mixed CPU/GPU/NPU workloads** — Measures heterogeneous hardware scheduling.

## Model Selection

The qualification programme uses representative small, medium, and large models:

- **Small**: Llama 3.2 3B Instruct Q4_K_M (2,019,377,376 bytes, 4096 context)
- **Medium**: Llama 3.1 8B Instruct Q4_K_M (4,920,766,272 bytes, 8192 context)
- **Large**: Llama 3.1 70B Instruct Q4_K_M (40,000,000,000 bytes, 16384 context)

All models are recorded with:
- Model name and revision
- Format (GGUF)
- Quantisation (Q4_K_M)
- Context size
- Parameter count
- File size
- SHA256 hash

## Engine Profiles

The qualification programme tests the following engines:

- **llama.cpp** b13559 with Vulkan build flags
- **vLLM** 0.6.3 with tensor-parallel configuration

Each engine is recorded with:
- Name and version
- Build flags
- Runtime settings (n_gpu_layers, n_ctx, n_batch, threads, etc.)

## Topology Profiles

The qualification programme tests the following cluster topologies:

- **Single-node**: 1 node, loopback interface
- **Dual-node**: 2 nodes, 2.5 Gbps bridge
- **Multi-node**: 4 nodes, 10 Gbps ethernet

Each topology is recorded with:
- Node count
- Node IDs
- Network interface
- Network speed
- Shard split (for distributed execution)

## Workload Classes

The qualification programme tests the following workload classes:

### Interactive (Short Prompts)
- Prompt words: 50
- Output tokens: 128
- Concurrency: 1, 8
- Requests: 100
- Warmup: 10
- Stream: true
- Load state: warm

### Long-Context
- Prompt words: 4000
- Output tokens: 256
- Concurrency: 1, 4
- Requests: 50
- Warmup: 5
- Stream: true
- Load state: warm

### High-Output
- Prompt words: 200
- Output tokens: 2048
- Concurrency: 1, 4
- Requests: 30
- Warmup: 3
- Stream: true
- Load state: warm

### Concurrent Throughput
- Prompt words: 100
- Output tokens: 512
- Concurrency: 16, 32
- Requests: 200
- Warmup: 20
- Stream: true
- Load state: warm

### Mixed Workload
- Prompt words: 500
- Output tokens: 512
- Concurrency: 8, 16
- Requests: 100
- Warmup: 10
- Stream: true
- Load state: warm

### Task Graph
- Prompt words: 300
- Output tokens: 256
- Concurrency: 8, 1
- Requests: 50
- Warmup: 5
- Stream: false
- Load state: warm

### Memory-Intensive
- Prompt words: 1000
- Output tokens: 1024
- Concurrency: 1, 4
- Requests: 20
- Warmup: 2
- Stream: true
- Load state: warm

### Cold-Start
- Prompt words: 100, 500
- Output tokens: 128, 512
- Concurrency: 1
- Requests: 1
- Warmup: 0
- Stream: true
- Load state: operator-cold

## Measurements

The qualification programme captures the following measurements:

### Latency
- **TTFT (Time to First Token)**: Time from request start to first nonempty token
- **Time per generated token**: Average time between consecutive tokens
- **Total request latency**: Time from request start to final token

### Throughput
- **Tokens per second**: Aggregate token generation rate
- **Requests per second**: Aggregate request completion rate
- **p50/p95/p99 latency**: Quantile latency distributions

### Hardware Utilization
- **CPU utilization**: Host CPU utilization percentage
- **GPU utilization**: GPU utilization percentage (NVIDIA)
- **NPU utilization**: NPU utilization percentage (Windows)
- **Memory usage**: Host memory utilization percentage
- **GPU memory**: GPU free memory (NVIDIA)
- **Network throughput**: Network interface throughput (Mbps)

### Queueing and Scheduling
- **Queue wait**: Time from request queued to request admitted
- **Dispatch setup**: Time from request admitted to request dispatched
- **Scheduler wall time**: Total scheduler wall time (nanoseconds)
- **Assignments**: Total scheduler assignments
- **Retries**: Total scheduler retries
- **Recovery time**: Time from fault injection to first successful completion

### Resource Utilization
- **Process allocations**: Total process allocation bytes
- **Process mallocs**: Total process malloc count
- **Peak RSS**: Peak resident set size (KiB)
- **Busy slot fraction**: Occupied engine slots divided by capacity and elapsed time

## Comparative Evaluation

The qualification programme compares mAIstr0 with:
- Direct engine access
- Conventional load balancing

The comparison identifies:
- Where mAIstr0 improves performance (multi-node scaling, heterogeneous scheduling)
- Where mAIstr0's additional orchestration overhead is detrimental (single-node routing cost)

## Deliverables

The qualification programme produces:

1. **Repeatable benchmark harness** — `internal/benchrun` package with:
   - `run.go`: HTTP workload execution and measurement
   - `qualification.go`: Hardware sampling, comparative analysis, and report generation
   - `profiles.go`: Model, engine, topology, and workload profiles

2. **Wired entry point** — `cmd/maistr0-bench` emits the qualification
   artifacts behind the `-qualify` flag (hardware sampler active for the
   run duration; artifacts written next to `-output`):

   ```
   maistr0-bench -config <config.json> -output results.json -qualify
   maistr0-bench -config <config.json> -output results.json -qualify -baseline prior-results.json
   ```

   `-baseline` evaluates regression thresholds against a prior results file
   and requires `-qualify`; any violating threshold entry fails the run
   (violations are reported, never hidden). Without `-qualify` the command
   behaves exactly as before and writes only the results file.

3. **Machine-readable results** — JSON reports with:
   - Schema version
   - Generated timestamp
   - Environment (OS, arch, Go version, CPUs, GOMAXPROCS)
   - Timeout and scope
   - Results (per workload, per target)
   - Unavailable metrics

4. **Hardware samples** — JSON with the periodic CPU/memory/GPU/NPU
   utilization snapshots captured during the qualified run
   (`hardware-samples.json`).

5. **HTML performance reports** — Generated from:
   - Qualification matrix
   - Comparative analysis
   - Regression thresholds

6. **Hardware qualification matrix** — JSON with:
   - Schema version
   - Generated timestamp
   - Combinations (hardware, engine, model, topology, status, evidence, limitations)

7. **Performance regression thresholds** — JSON with:
   - Schema version
   - Generated timestamp
   - Thresholds (workload, metric, baseline, threshold percent, current, violation)

8. **Documented benchmark methodology** — This document

## Reproducibility

All benchmark results are reproducible with:

```powershell
$env:MAISTR0_E2E_REQUESTS = "100"
$env:MAISTR0_E2E_REPORT = Join-Path (Get-Location) "end-to-end-local.json"
$env:MAISTR0_BENCH_REVISION = git rev-parse HEAD
$env:MAISTR0_BENCH_DIRTY = "true"
go test ./internal/orchestrator -run '^TestEndToEndInferenceBenchmarks$' -count=1 -timeout=15m
```

The equivalent bash environment variables work on Linux. Requests per warm case are bounded to 1..2000. Without these variables, ordinary tests run the same matrix with three samples and write no report.

## Limitations

The qualification programme has the following limitations:

1. **Synthetic engine facades**: The current implementation uses fake engine facades, not full node agents, mTLS, GPUs, real models, or subprocess inference. These results do not establish real-inference speedup.

2. **Single recorded run**: The current results are from one recorded Linux/amd64 Go 1.27.3 run, not repeatability-backed real-inference performance claims.

3. **Missing server instrumentation**: Engine-direct scheduler observations are null, not measured zero. Process allocations include the harness and in-process fake servers; they are not isolated scheduler allocations.

4. **Physical CPU/GPU/RSS**: Physical CPU/GPU/RSS, actual tokens per second, and historical migration are not measured here. Use scheduler evaluation and performance profiles for separately scoped scheduler CPU/allocations, workflow, inventory, dashboard, memory/sync, and shard measurements.

## Regression Thresholds

The qualification programme enforces the following regression thresholds:

- **Timing ratio**: 1.05 (5% slowdown allowed)
- **Allocation ratio**: 1.05 (5% allocation increase allowed)
- **Timing absolute**: 1000 ns (minimum timing floor)
- **Allocation absolute bytes**: 1048576 bytes (minimum allocation floor)
- **Allocation absolute count**: 100 allocations (minimum allocation floor)
- **Maximum relative range**: 0.1 (10% noise allowed)

Violations are reported as failures, not hidden. The multi-node improvement uses six slots rather than two; the single-router tail regression is retained, not hidden.

## Future Work

The qualification programme will be extended to:

1. **Real hardware testing**: Run on physical machines with real GPUs, NPUs, and accelerators.
2. **Multi-week monitoring**: Track performance over time with weekly scheduled benchmarks.
3. **Cross-platform comparison**: Compare performance across Windows, Linux, and macOS.
4. **Engine version comparison**: Compare performance across engine versions and build flags.
5. **Model size comparison**: Compare performance across model sizes and quantisations.