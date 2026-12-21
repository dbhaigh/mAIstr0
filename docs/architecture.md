# Architecture

mAIstr0 is a local-first control plane for coordinating inference across a
trusted LAN. The diagram shows the main request paths and the cluster trust
boundary:

```mermaid
flowchart LR
    Discovery["LAN discovery<br/>visible announcements + TTL"] --> Election["Local election<br/>rank visible candidates"]
    Election --> Orchestrator["Orchestrator"]
    Orchestrator <-->|"PIN-authorized pairing<br/>pinned identity + mTLS"| Node["Node agent"]

    Client["API / dashboard client"] --> TaskAPI["Task API"]
    TaskAPI --> Planner["Planner<br/>local model or heuristic"]
    Planner --> Scheduler["Eligibility + scheduler"]
    Scheduler --> Node

    Client --> Router["Transparent router<br/>provider request passthrough"]
    Router --> Node

    Orchestrator --> Harness["Interactive backend registry<br/>Pi default"]
    Harness --> Tools["Typed shared tool catalog"]
    Tools --> TaskAPI

    Node <-->|"Watermark-based sync<br/>memory + task history"| Memory["Persistent memory and history"]
    Orchestrator <-->|"Merge, page, and relay"| Memory
```

## Startup and trust

Automatic startup observes a discovery lease and chooses a role from the
currently visible candidates. Election is visibility-based, not consensus: a
network partition can produce a local winner on each side. Discovery alone
does not grant membership. Pairing establishes certificate pins, and remote
cluster traffic uses mutual TLS. See [Pairing and security](./pairing-and-security.md)
and [LAN election and partitions](./lan-election.md). For what the runtime
does and does not guarantee across failures and partitions, see
[Distributed-system guarantees and limits](./distributed-guarantees.md).

## Upgrade and rejoin

An upgrade request supplies an absolute local executable path or an opted-in
trusted peer source. The node freezes new work, waits for current work to drain,
stages and verifies the candidate, then requests a short-lived rejoin ticket
from its current orchestrator over mTLS before stopping. The orchestrator
stores only the ticket digest and expiry. The ticket is single-use and
node-ID-bound; issuance and consumption both require a previously trusted node
on the connected local subnet with strict pairing verification disabled.

The replacement process creates a fresh ephemeral certificate and presents it
with the ticket. Only that restarted process may consume a newly cached ticket:
the outgoing process defers ticket use until restart so its registration loop
cannot race the replacement and consume the ticket first. The orchestrator
atomically replaces the node's certificate pin, after which the normal peer
roster refresh propagates it. The raw ticket remains in a separate protected
cache. By default private keys are not persisted; protected identity mode can
retain a stable key in the native credential store. Strict pairing and the
verified fingerprint/PIN path remain in force for all other enrollment.

For an OS-service-managed node, the independent
[host service controller](./node-service-controller.md) starts a stopped
application child and rechecks current orchestrator authority before
forwarding the request. Upgrade phase, ticket state, and failures are surfaced
through lifecycle and node status updates. The real two-process replacement
path is characterized by
`go test ./internal/integration -run '^TestUpgradeRejoinTwoNodeLocalCluster$' -count=1 -timeout=5m`.
See [pairing and security](./pairing-and-security.md#upgrade-and-rejoin) for
the exact trust restrictions.

## Request paths

The separate `cmd/maistr0-bench` executable composes bounded HTTP workloads
through `internal/benchrun`; it does not start cluster services or inference
processes. [Measurement and release acceptance](./end-to-end-benchmarks.md)
documents engine-direct baselines, server observations, unavailable metrics,
correlated router diagnostics, and their deliberate scope limits.

- **Task API:** plans work as a dependency graph, filters eligible nodes, then
  schedules subtasks within orchestrator and node capacity limits. Task
  planning, execution, retries, and synthesis use local-addressed engines or
  ready managed local shards; see [model engine configuration](./configuration.md#model-engines)
  for classification and its limits.
- **Transparent router:** forwards provider-compatible requests without task
  planning or chat-tool translation. Its routing and retry boundaries are
  documented in the [API reference](./api.md).
- **Interactive harness:** registered backends expose typed tools and explicit
  capability declarations; session ownership remains fixed for each session.
  [Session copies](../internal/agent/message_clone.go) distinguish writable
  session memory from copies that preserve absent memory and clone tool state.
  [CLI events](../internal/agent/cli_session.go) and
  [mapping paths](../internal/agent/session_mapping.go) share mechanics, not
  backend mutexes, native thread IDs or persistence formats.
- **Memory sync:** the memory and task-history transports share a
  [paged exchange](../internal/memorysync/exchange.go) that checks cursor
  progress and snapshot bounds, and a [GET header parser](../internal/memorysync/snapshot.go).
  Endpoints authorize access before serving records. Each transport owns
  its record format and merge rules. See [memory synchronization](./memory-sync.md).

Pi is the default interactive backend. Its coordinator model is selected from
healthy nodes in the local cluster; no Pi CLI, API key, or cloud inference
service is required. Interactive sessions are persisted in the orchestrator's
memory database and restored after restart. Interrupting a turn cancels
downstream dispatches while preserving session state.
See [agent backends](./agent-backends.md) for optional backend registration
and unavailable-session behavior.

The runtime scheduler and router are coordinated through shared capacity and
readiness information. The score calculation itself is deterministic, but
network calls, model inference, and surrounding state management are not
lock-free.

## Node ownership boundaries

The [node composition root](../internal/nodeagent/agent.go) wires concrete owners
explicitly; components do not discover dependencies through `Agent`.

- [Execution accounting](../internal/nodeagent/executor_component.go) owns both
  execution slots and the count of active work. Its `activeMu` is a leaf lock,
  released before waiting for slots or invoking another component. Intentionally
  ungated inference/dialogue work still contributes to the count; this refactor
  does not expand the scope of `MaxConcurrentTasks`. Each successful acquisition
  still transfers exactly one release obligation to its caller.
- [Engine inventory](../internal/nodeagent/engine_component.go) owns adapters,
  inventory refresh, and runtime disabled/default model selection. `modelMu`
  protects both selection and the cached flags derived from it. Refresh probes
  run outside locks; publication applies the latest selection, including to
  retained last-good models. Lock order is `refreshMu` then `modelMu`, with no
  dependency on the general agent-state mutex.
- [Telemetry](../internal/nodeagent/telemetry_component.go) remains responsible
  for hardware probes and usage history, not model policy.
- [General node state](../internal/nodeagent/components.go) retains configuration
  and peer membership. The configuration's model fields are startup seeds, not
  authoritative runtime selection; HTTP adapters obtain current selection from
  the inventory owner. No storage/configuration schema has changed.
- The orchestrator link uses one `linkState` for configuration and peers and
  one `linkTrust` for identity operations. It gets engine status through the
  status snapshot, not a second model provider. Parsing an
  [HTTPS peer origin](../internal/peeridentity/identity.go) does not grant
  membership, pin a certificate or confer coordinator authority.

### Responsibility-based refactoring assessment

The highest-value remaining boundary was the shared node state: an executor
needed that entire owner solely to count work, while inventory and properties
handlers independently manipulated model policy. These dependencies complicated
isolated tests and allowed selection flags to diverge during refresh. Moving
state to the existing owners removes one executor state-pointer dependency and
one three-method inventory state interface, without adding packages or interfaces.
Selection flag calculation now has one implementation instead of three.

Domain tests in [component tests](../internal/nodeagent/components_test.go) and
[execution tests](../internal/nodeagent/execution_ownership_test.go) need no
listeners, persistence, subprocesses, or hardware probes. They characterize
mixed gated/ungated accounting, saturation/cancellation, concurrent releases,
selection changes during blocked probes, snapshot isolation, and concurrent
selection/publication. HTTP-level cases preserve the different omission rules:
properties retains an omitted/null disabled list, while the models endpoint
clears it; empty defaults retain the existing default.

Two tightly coupled defects are corrected: default-only properties updates now
update cached flags, and a slow inventory refresh cannot publish obsolete
selection flags. Routes, payloads, validation policy, persisted formats, refresh
TTL/generation rules, last-good inventory, and lifecycle ownership are unchanged.

Other reviewed complexity is deliberately retained:

- The orchestrator's [harness owner](../internal/harnessmgr/manager.go)
  coordinates sessions and turn cancellation through existing backend/store
  boundaries. Splitting these by file size would not establish a new owner.
- [Shard lifecycle](../internal/shardgroup/shard_manager_lifecycle.go) must
  coordinate operations, reservations, partial startup, and cleanup. Its existing
  planner/store/engine-control boundaries are preferable to splitting a single
  lifecycle across several owners.
- HTTP handlers remain transport adapters; engine probing, selection, and
  accounting stay with domain owners. Hardware telemetry is not merged into
  inventory merely because both publish status.

See [ownership and measurements](./concurrency-ownership.md#phase-7-ownership-comparison)
for the before/after comparison and validation.
