# ADR: DeepSeek harness and agent-backend boundary

Status: accepted (2026-12-18). Implements P8 (Prompt 5) of the
[handoff plan](./handoff-2026-12-16.md).

## Context

- `internal/agent` defines the interactive-backend contract (`agent.Backend`,
  `agent.SessionRestorer`), the capability registry (`agent.NewRegistry`), the
  shared turn loop (`agent.AgentLoop`), and the message, stream-event, tool,
  and statistics types.
- `internal/deepseek` (about 3.1K non-test lines) is the routing-side harness:
  coordinator selection, prompt formatting and response parsing
  (`ParseResponse`), the cluster tool registry and its tools, node dialogues,
  and a session store with per-session locks. Its `Message`, `StreamEvent`,
  `ToolResponse`, `SessionConfig`, and `AgentStats` types are aliases of the
  `internal/agent` types, and its turns run on `agent.AgentLoop`.
- `internal/agent/deepseekadapter` (135 lines, 0% statement coverage in its
  own package) wrapped `*deepseek.Harness` as the `agent.Backend` named
  `deepseek`. Every method delegated to the harness. Its message and event
  conversions were clones between alias types; the only real conversion, the
  locked `deepseek.Session` to `agent.Session`, already lived in
  `internal/deepseek`. Its `SendMessage` started a second event relay in front
  of the relay that `Harness.SendMessage` already owns, so each streamed event
  was relayed and cloned twice.
- Every other backend implements `agent.Backend` in its own package:
  `internal/piagent` and the external adapters under `internal/agent/`.
  DeepSeek was the only backend split across two packages.
- Call sites: the orchestrator registers the backend in
  [server.go](../internal/orchestrator/server.go) and installs its workflow
  executor; Pi uses it as the tool host for the shared cluster tools
  (`piagent.New(provider, deepseekBackend)`); the orchestrator's local Pi
  provider calls `deepseek.ParseResponse`.

## Decision

The adapter was redundant. Its `agent.Backend` implementation now lives in
`internal/deepseek` as `deepseek.Backend`, built with
`deepseek.NewBackend(registry, dispatcher, store, events)`, and
`internal/agent/deepseekadapter` is deleted. The orchestrator registers
`deepseek.Backend` with `agent.NewRegistry` exactly as it registered the
adapter.

| Concern | Owner |
|---|---|
| Backend contract, capability registry, shared turn loop, message/event/tool types, clone helpers | `internal/agent` |
| Coordinator selection, prompt formatting and parsing, cluster tools, node dialogues, session store and locks | `deepseek.Harness` |
| DeepSeek's `agent.Backend` and `agent.SessionRestorer` surface, named `deepseek` | `deepseek.Backend` ([backend.go](../internal/deepseek/backend.go)) |
| Locked `Session` to `agent.Session` conversion | `internal/deepseek` ([agent_conversion.go](../internal/deepseek/agent_conversion.go), unexported) |
| Event relay between the shared loop and the caller's channel | `Harness.SendMessage` (the only relay) |
| Registration, capabilities, execution profile, workflow executor | `internal/orchestrator` |
| Pi backend, using `deepseek.Backend` as its tool host | `internal/piagent` |

Each side of the boundary has exactly one implementation: `deepseek.Backend`
on the agent-contract side and `deepseek.Harness` on the harness side.
`Backend` holds no state of its own.

Rules for future changes:

- Put DeepSeek turn, tool, and routing behavior in `Harness` or its tools.
  `Backend` only adapts signatures (the `CreateSession` error result,
  `agent.Session` snapshots, `agent.ToolResult`) and must stay stateless.
- `Backend.Name()` is `deepseek`. `Harness.Name()` stays `orchestrator`: it is
  the coordinator attribution the shared loop records on messages and events.
  Because the two names differ, `Harness` does not implement `agent.Backend`
  itself.
- Do not add conversions for types that are aliases of `internal/agent` types;
  use `agent.CloneMessage` and `agent.CloneStreamEvent`.

## Behavior

Unchanged: backend name, capabilities, execution profile, registration order
(DeepSeek, Pi, then optional backends), session IDs and defaults, restore
validation errors, tool results, the error-only return from a failed or
interrupted turn, and the ordering, session attribution, and cancellation of
streamed events. `SendMessage` still joins its relay before returning, which
the streaming handler in
[api_harness_handlers.go](../internal/orchestrator/api_harness_handlers.go)
relies on when it closes its channel. No route, JSON field, configuration key,
or bbolt format changes.

Changed: a streamed turn now uses one relay goroutine instead of two. The
shared loop drops an event only when the downstream channel stays full for
50 ms. With a caller channel of capacity N, the events that can be buffered
before that happens fall from 3N+2 to 2N+1; for the streaming handler's
capacity of 50, from 152 to 101. The handler drains the channel concurrently,
so the difference matters only when the client stops reading.

Removed internal API, with no remaining references: `deepseekadapter.DeepSeek`
and `NewDeepSeek`; the identity wrappers `deepseek.ToAgentMessage`,
`FromAgentMessage`, `ToAgentStreamEvent`, and `FromAgentStreamEvent`.
`ToAgentSession` and `ToSessionSnapshot` are now unexported.

## Alternatives considered

1. Keep the adapter and add tests. Rejected: the package's only logic
   duplicated the harness relay and alias conversions, and no other backend
   has a separate adapter package.
2. Make `*deepseek.Harness` implement `agent.Backend`. Rejected: its `Name()`
   is the loop's coordinator name, and `CreateSession`, `GetSession`,
   `RestoreSession`, and `ExecuteTool` return the locked `Session`,
   `SessionSnapshot`, and `*ToolResponse` that tools and tests use directly.
   Changing them would ripple through the tools without changing behavior.
3. Move `internal/deepseek` under `internal/agent/`. Not done: it is a path
   change without an ownership change, and `internal/piagent` also lives
   outside `internal/agent/`.

## Verification

`go test -cover ./internal/deepseek ./internal/piagent` reports
`internal/deepseek` at 68.6% of statements (61.3% before the change, with the
adapter at 0.0% in its own package) and `internal/piagent` at 67.1%
(unchanged). Every function in `backend.go` is covered. The tests in
[backend_test.go](../internal/deepseek/backend_test.go) cover session
snapshots and restore validation, the relay join before return, error-only
results, tool result mapping, and workflow executor wiring.
