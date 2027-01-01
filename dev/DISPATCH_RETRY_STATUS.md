# Dispatch Retry Status — connection-refused failover

Task: in `router_handlers.go`, every `DoDispatch` error currently returns 502
immediately, including connection-refused. Retry on another candidate ONLY if
the request provably never left the client, using `httptrace` (no connection
obtained, or nothing written). Dial error / failed TLS handshake qualify.

Build env: `export GOFLAGS=-buildvcs=false` before go build/test.

## Completed
- [x] 2026-12-29: Audited working tree. Only artifacts from prior session:
      `internal/orchestrator/dispatch_retry_transport.go` (untracked, partial),
      `dev/` + `AGENT_STATE.md.bak` (scratch). `node_client.go` modified this
      session (DoDispatch publishes trace state).
- [x] 2026-12-29: Fixed `dispatchRetryTransport.RoundTrip` context plumbing —
      reuses caller-installed state instead of shadowing it (dead `_ = original` removed).
- [x] 2026-12-29: `DoDispatch` in `node_client.go` now installs a
      `*dispatchRetryState` on the request context under `dispatchRetryStateKey{}`.
- [x] 2026-12-29: Mapped handler flow: router loop at router_handlers.go:144;
      DoDispatch at :365; 502-on-error return at :393-402; retry `continue`
      pattern for upstream statuses at :440-447 (backoff doubling already exists).
- [x] 2026-12-29: Key design decision — `setTransport()` (server_identity.go:99,130)
      swaps the dispatcher transport at runtime, so wrapping the transport at
      construction is wrong. httptrace must be attached in `DoDispatch` itself.

- [x] 2026-12-29: Rewrote `dispatch_retry_transport.go`: dropped RoundTripper
      wrapper; `attachDispatchTrace(req)` installs httptrace + state on context.
- [x] 2026-12-29: Handler change in router_handlers.go (~line 397): on
      requestErr, if evidence says never dispatched -> `continue` to next
      candidate; otherwise unchanged 502/504. Indentation fixed. Build passes.
- [x] 2026-12-29: Verified IsTransientFailure (router/breakers.go:207) already
      treats "transport" as transient -> dead node opens breaker. No change needed.
- [x] 2026-12-29: Wrote dispatch_failover_test.go: unit classification test +
      failover (dead listener -> 200 on second node) + no-failover-after-conn
      (hijack-kill -> 502). All three run; unit + no-failover PASS.
- [x] 2026-12-29: Reviewed full handler (843 lines) + test harnesses
      (router_resilience_test.go, router_handlers_test.go, server_test.go).
      Harness facts: newTestServer routes loopback via http.DefaultTransport
      (httptrace hooks fire); routerRoundTripper mocks bypass http.Transport so
      end-to-end tests must use real httptest servers.

## Outstanding
- [ ] BUG FOUND: failover test returned 502, not 200. Root cause: DoDispatch
      creates a NEW traced request internally (`request.WithContext`), so the
      handler's `upstreamReq` still holds the untraced context;
      requestNeverDispatched(upstreamReq.Context()) is always false-ish...
      actually it's false (no state) => no failover. FIX: wrap the error in
      DoDispatch instead of relying on context: after Do returns err, check
      requestNeverDispatched(traced.Context()); if true wrap with sentinel
      errDispatchNeverLeft; handler checks errors.Is(requestErr, sentinel).
      No interface change; safe for PostDispatch too.
- [ ] Re-run the three failover tests; expect all pass.
- [ ] go build ./... && full go test ./internal/orchestrator/... (check for
      regressions, esp. TestInferenceDoesNotReplayAmbiguousOutcomes and
      characterization suites).
- [ ] gofmt only the new file (dispatch_failover_test.go); repo has pre-existing
      CRLF gofmt noise elsewhere - do not reformat other files.
- [ ] Clean up: capacity_gate_fairness_test.go (untracked) - not ours, leave.

## Notes
- 30s dial timeout lives in internal/peeridentity/identity.go (~line 380+);
  not changing it unless tests show it matters — the failover fix is
  transport-evidence-driven, not timeout-driven.
- User directive: retry ONLY on proof request never left. Ambiguous => 502.