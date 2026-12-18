# Quorum mode: replicating trust and membership end to end

Status: plan. No write path is enabled by this document or by the tests that
accompany it. It extends the stages in
[consensus migration](./consensus-migration.md) for one class of mutation,
trust and membership, and uses the limits recorded in
[distributed guarantees](./distributed-guarantees.md).

## What exists today

- Every quorum node runs Raft (`internal/consensus`). Membership records are
  stored under `orchestrator/membership/v1/` and voter changes go through the
  committed Raft configuration.
- The leader-side logic is written and unit tested in `internal/quorum`:
  `Membership.PromoteVoter` commits a pending record, pins the peer, adds the
  voter, and commits the active record; `Membership.Revoke` removes the voter
  and commits the revocation; `Membership.ReconcileMember` repairs an
  interrupted sequence. The orchestrator's pairing, registration, and eject
  handlers delegate to it.
- None of it is reachable in a running process. `fenceStateChangingRequests`
  answers every `POST`, `PUT`, `PATCH`, and `DELETE` with `503` while
  `quorumReadOnly` is set, including `/api/pairing/join` and
  `/api/nodes/{id}/eject`. The node agent applies the same guard.

## Gaps between "replicated" and "replicated and fenced end to end"

1. Only the leader's process applies membership to trust. `Membership`'s
   `applyPeerTrust` and `removePeerTrust` run inside the handler on the node
   that served the request. A follower learns the roster once, from the
   pairing response, and never hears about a later admission or revocation.
   Two followers therefore do not pin each other, so Raft transport between
   them fails exactly when it is needed, after the leader is lost.
2. Committed state can be read only by the leader. `Node.Read`,
   `Node.ListPrefix`, and `Node.Configuration` call `VerifyLeader`. A follower
   has no way to act on what it has applied.
3. Startup reconciliation needs leadership. `ReconcileQuorumMembership`
   (which delegates to `Membership.Reconcile`) uses those reads, retries for
   ten seconds, and then exits the process. A voter that restarts as a
   follower cannot start its orchestrator.
4. The coordinator does not follow leadership. Only the bootstrap node runs an
   orchestrator (role `both`); joining nodes run role `node`, and failover
   promotion is disabled in quorum mode. If leadership moves, the leader has
   no orchestrator and the orchestrator is not the leader.
5. Nodes have no committed notion of who the coordinator is. The node write
   fence follows the LAN election view, which quorum mode turns off.
6. The read-only guard is all or nothing.

The worker fence (`consensus/worker_fence.go`) is not part of this class. It
authorizes an external effect on a worker that cannot be derived from
replicated state. Trust and membership are replicated state: once every voter
applies its own committed copy (step 2), no coordinator-to-worker effect is
needed to change a roster. The fence belongs to the next class, managed-engine
lifecycle and dispatch.

## Ordered steps

Each step is the smallest change that can be merged and tested alone. Steps 1
to 6 change no externally visible behaviour: the guard stays closed until
step 7.

### Step 1. A committed view that followers can read

Add one read to `consensus.Node` that returns copies of the locally applied
committed values under a prefix, together with a channel that is closed on the
next local change. It makes no quorum round trip, so it works on a follower,
on a partitioned minority, and before any leader has been contacted. It may
lag the leader and must be documented as unsuitable for authorizing a write.
The state machine already has what it needs (`ListPrefix`, `readAndWatch`,
and the `changed` channel); the step is the exported, follower-safe seam.

Tests (written, failing, behind the `quorum_replication_pending` build tag in
`internal/consensus/committed_view_pending_test.go`):

- Replication: a value committed through the leader appears in each
  follower's view, and the follower's change channel fires.
- Partition: a write the isolated former leader could not commit never
  appears in its own view; after the partition heals its view converges on
  what the majority committed.
- Restart: a follower that is closed and reopened with no connection to any
  peer still returns the committed value, restored from its own log.

Run them with:

```sh
go test -tags quorum_replication_pending ./internal/consensus -run CommittedView
```

### Step 2. Every voter applies committed membership to its own trust

A component owned by the node agent watches the membership prefix through the
step 1 view and applies it to the node's trust roster: active and pending
records pin the certificate; a revoked record removes the pin and closes that
peer's connections. In role `both` the same component updates the
orchestrator roster. The handlers stop writing trust directly and wait for the
local applier instead, so there is one writer.

Tests:

- Replication: admitting C through the leader makes follower B pin C without
  any request from the leader to B; revoking C removes the pin on B and
  closes B's connections to C.
- Partition: a minority follower keeps its last committed roster, applies
  nothing uncommitted, and converges after healing. Record the limit this
  shows: revocation does not reach a partitioned minority until it heals.
- Restart: a voter stopped between commit and local apply applies the record
  on start, before it serves; a follower that receives a snapshot applies the
  snapshot's roster.
- Leader loss: after the leader stops, the remaining two voters elect a
  leader over mutually pinned transport. This is the test that fails today
  because of gap 1.

### Step 3. Startup reconciliation without leadership

Replace the quorum reads in `Membership.Reconcile` with checks against
the committed view: every committed voter has an active record, every active
record is a voter, and no pin exists outside replicated membership. Keep
failing closed on an inconsistency. Keep the leader-only repair
(`Membership.ReconcileMember`) for the leader.

Tests:

- Restart: in a three-voter cluster, the bootstrap node restarts while
  another voter leads and starts successfully, read-only.
- An unmanaged legacy pin, or a voter without an active record, still stops
  startup.

### Step 4. The coordinator follows leadership

Decide and implement one of: every voter runs the orchestrator and serves
mutations only while it holds quorum-backed leadership, or a follower forwards
membership requests to the leader. In both cases a non-leader, or a leader
that cannot reach a majority, refuses a membership request with `503` and a
leader hint, and changes nothing locally: no PIN consumed, no pin added.
Membership records gain the coordinator identity each voter presents, so that
step 5 can authenticate it.

Tests:

- Leadership transfer: the old coordinator refuses admission and ejection and
  the new one accepts them. Assert the PIN and both rosters are unchanged
  after the refusal.
- Partition: a coordinator on the minority side can neither admit nor eject
  (the consensus-level case is `TestPartitionedMinorityCannotCommitMutations`;
  this is the handler-level case).
- Restart: a coordinator that restarts as a follower serves reads and refuses
  membership writes.

### Step 5. A committed coordinator epoch that nodes check

On gaining leadership the coordinator commits a record naming itself and the
Raft term. Nodes read it from their committed view and reject a
membership-class request from any other coordinator or an older term. This
replaces the LAN election view for these routes in quorum mode. Inventory the
coordinator-to-node routes in this class first; the candidates are
`POST /api/pairing/invitation` and `POST /api/pairing/connect` on the node.

Tests:

- A node that has applied a newer epoch rejects the previous coordinator.
- Partition: a node on the minority side still accepts its last known
  coordinator. State this limit; an epoch is not a lease.
- Restart: a node restores the epoch from its own log and rejects an older
  coordinator before contacting anyone.

### Step 6. Retries after a lost response

Admission already derives its operation ID from the record and recognizes a
retry by the committed certificate. Extend the same rule across a leader
change and to ejection, rejoin, and the pairing policy.

Tests:

- The response to a committed admission is lost and leadership changes; the
  retry against the new leader succeeds without a second PIN and without a
  second generation.
- A retry with a different certificate for the same node ID is refused.

### Step 7. Open the guard for this class only

Allow the membership-class routes through `fenceStateChangingRequests` in
quorum mode: `POST /api/pairing/join`, `/api/pairing/rejoin-ticket`,
`/api/pairing/rejoin`, `/api/pairing/pin`, `PATCH /api/pairing/policy`,
`POST /api/nodes/{id}/eject`, and the node-side pairing routes. Every other
state-changing route keeps returning `503`.

Tests:

- A route matrix through the served handler: membership routes reach their
  handlers, all others are still refused.
- Multi-process acceptance with three real processes: join, eject, leader
  kill, partition of the leader, and restart of each role, checking that the
  minority side changes no roster and that all voters agree after healing.

### Step 8. Mixed versions, contracts, and documentation

Reject a peer that does not implement steps 2 and 5 from quorum membership,
and update `contracts/openapi.yaml`, `contracts/PORTING.md`,
[consensus migration](./consensus-migration.md), and
[distributed guarantees](./distributed-guarantees.md) with what is now
guaranteed and what is not.

## What this plan does not give

- Real-time revocation on a partitioned minority (steps 2 and 5).
- Protection against a cloned or rolled-back identity and Raft store.
- Any replication of tasks, shard groups, memory, or engine lifecycle. Those
  classes need the worker fence and their own plan.
- Retention for operation and membership records, which still grow without
  bound.
