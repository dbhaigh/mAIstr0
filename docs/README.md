# Documentation

Start with the [project overview and quick start](../README.md), then use the
guides below.

## Product guides

- [API reference](./api.md)
- [Coding-client compatibility matrix](./client-compatibility.md)
- [Harness integration qualification](./harness-qualification.md)
- [Interactive agent backends](./agent-backends.md)
- [Dashboard workflows](./dashboard.md)
- [Dashboard architecture](./dashboard-architecture.md)
- [Dashboard source, build and tests](../web/README.md)
- [Dashboard events, measurements, and delta proposal](./dashboard-events.md)
- [Configuration](./configuration.md)
- [Node service controller](./node-service-controller.md)
- [Executable update paths](./update-paths.md)
- [Engine support and network guidance](./engines.md)
- [Memory and task synchronization](./sync.md) and
  [sync protocol details](./memory-sync.md)
- [Pairing and security](./pairing-and-security.md)
- [Security claims and test coverage](./security-claim-coverage.md)
- [Sharding troubleshooting](./sharding-troubleshooting.md)

## Architecture and operations

- [Architecture](./architecture.md), [LAN election](./lan-election.md), and
  [distributed guarantees](./distributed-guarantees.md)
- [Consensus migration](./consensus-migration.md) and the
  [plan for replicating trust and membership](./quorum-membership-replication-plan.md)
- [Concurrency and resource ownership](./concurrency-ownership.md)
- [DeepSeek harness and agent-backend boundary (ADR)](./adr-deepseek-boundary.md)
- [Task routing and decomposition quality](./routing-evaluation.md),
  [scheduler evaluation](./scheduler-evaluation.md), and
  [shard planner](./shard-planner.md)
- [Distributed model parallelism](./distributed-model-parallelism.md)
- [First-time vLLM deployment on demand](./vllm-on-demand-design.md)
- [Hardware validation](./hardware-validation.md)
- [Development and validation](./development.md)
- [Release builds and verification](./development.md#release-builds)
- [Test health and determinism](./test-health.md)
- [CI quality gates](./ci-quality-gates.md)
- Run `python scripts/check_doc_links.py` from the repository root to validate
  local Markdown links and heading fragments.

## Evidence and project history

- [Lean baseline](./lean-baseline.md)
- [Performance baseline](./perf-baseline.md) and
  [performance evaluation](./performance-evaluation.md)
- [End-to-end benchmarks and release acceptance](./end-to-end-benchmarks.md)
- [Sync traffic measurements](./sync-traffic.md)
- [Cleanup inventory](./cleanup-inventory.md)
- [Dispatcher retries](./dispatcher-retries.md)
- [December review](./code-review-2026-12.md) and
  [historical handoff](./handoff-2026-12-16.md)
- [Improvement prompts and results through P25](./improvement-prompts-2026-12.md)
- [October engineering improvement assessment](./engineering-improvement-plan.md)
- [Security review](./security-review.md)
- [Open items](../improvements.md)
- [Archived October 2026 improvement phases](./archive/improvements-2026-10.md)

## Contracts and project policies

- [OpenAPI specification](../contracts/openapi.yaml)
- [JSON Schemas](../contracts/schemas/)
- [Contract porting guide](../contracts/PORTING.md)
- [Changelog](../changelog.md)
- [Security policy](../SECURITY.md)
- [Security notes](./security.md)
- [Contributing](../CONTRIBUTING.md)
- [License](../LICENSE)
