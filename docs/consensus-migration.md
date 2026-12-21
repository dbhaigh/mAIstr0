# Quorum consensus migration

## Required behavior

The target control plane uses Raft with a stable node identity and a persistent
cluster identity. Every paired node is a voter. Voter additions and removals
are committed through the Raft configuration, and a minority partition cannot
commit coordinator mutations. A two-voter cluster requires both voters to be
available; three voters can tolerate one unavailable voter. Capability may
influence preferred candidacy, but never overrides quorum.

Consensus transport is mutually authenticated using paired certificate pins
and checks the cluster identity before exchanging Raft messages. A node with a
different persisted cluster identity must not join. Application mutations use
stable operation IDs so retries after uncertain responses are safe.

All nodes must be upgraded together. Older binaries still use ranking plus TTL
and cannot participate in or be fenced by Raft; mixed-version operation cannot
claim the global no-split-brain guarantee.

## Migration stages

1. Add the durable consensus core, dynamic voter operations, authenticated
   transport primitives, and deterministic partition tests.
2. Start consensus on paired nodes and use quorum-backed authority to gate
   coordinator and node-agent writes.
3. Move all coordinator mutations into the replicated state machine and define
   recovery and retry behavior for operations whose response is lost.
4. Add the discovery context action to pair or re-pair with the selected
   orchestrator and enroll the node in the consensus voter set.
5. Complete coordinated-upgrade documentation, contracts, and multi-node
   acceptance tests.

The consensus foundation in `internal/consensus` provides persistent identity
and Raft state, snapshot/log recovery, operation-ID deduplication, dynamic voter
operations, authenticated transport primitives, and deterministic partition
tests. Runtime startup is now wired for the explicitly bootstrapped first voter,
and mutations are disabled while voter admission and application-wide authority
fencing remain incomplete. Ordinary non-quorum configurations still use the
ranking-and-TTL behavior documented in [`lan-election.md`](./lan-election.md).
The running application does not yet provide a global no-split-brain guarantee.

## Protected identities

Node, host controller, promoted orchestrator, and normal orchestrator startup
can opt into protected identities. Default startup remains ephemeral for
compatibility. An orchestrator using protection requires an explicitly
configured stable `orchestrator_id`; a promoted orchestrator shares its node's
identity and cannot substitute an ephemeral identity when protection is
required. See the operator migration in
[`pairing-and-security.md`](./pairing-and-security.md#protected-identity-migration).
This does not enable quorum or prevent split brain.

The internal path stores a stable certificate and private key in the current
account's Windows Credential Manager, macOS Keychain, or Linux Secret Service.
It refuses to fall back to an ephemeral key if a protected credential is
missing, corrupt, inaccessible, or expired. Linux requires an available,
unlocked Secret Service; a headless installation without one fails closed.
Protected metadata is bound to the identity path and account. Cooperating
processes serialize creation and reject stale trust-roster writes instead of
overwriting another process's updates.

Migrating a legacy identity requires the explicit `migrate-identity` command,
stopped legacy processes, and operator-controlled backups. A reusable legacy
private key preserves the certificate; otherwise migration creates a new
certificate and peers must re-pair under the existing policy. Interrupted
creation and migration can be retried, but restoring older metadata after a
completed migration is rejected. Restoring an older protected roster with the
same certificate is not detected. Older binaries do not honor the new marker
or lock and can overwrite it; moving the identity file, changing accounts,
restoring credentials, and disaster recovery are not yet supported workflows.
There is no operator-facing rotation or recovery tool.

## Explicit cluster creation

Quorum mode is opt-in through the node setting `quorum_enabled`, which
requires `protected_identity`. Cluster creation is an explicit, one-time
operator action: `maistr0 create-cluster --confirm-new-cluster` on exactly
one node. Nodes never create a cluster automatically.

The command first exclusively publishes a bootstrap intent that fixes the new
cluster ID. It then publishes the cluster identity, so an interrupted or
concurrent run on the same data directory resumes with the same ID. It refuses
to run over an existing cluster identity, including one received by joining,
and over an orphaned Raft store. Only a node whose bootstrap intent matches its
identity may initialize a single-voter configuration. It may do so only while
it has no Raft state; every other node must be added by the existing quorum.
A bootstrap intent that does not match the identity fails closed.

The current runtime phase starts Raft on the node whose persisted bootstrap or
join intent matches its identity. Its listener defaults to `:7454`; the advertised
host is derived from the node's HTTPS advertise address, with the Raft port
substituted. Raft transport uses the node's protected identity, pinned peer
certificates, and the cluster-ID handshake. The node skips LAN election and
discovery in quorum mode. During the read-only stage it does not run the
LAN registration, peer polling, heartbeat failover or replication loops.
The coordinator also skips shard recovery/repair, LAN sync and central
update coordination. These local gates do not turn LAN writes into Raft
operations.

Joining nodes first run `maistr0 join-cluster --confirm-join` with the cluster
ID, bootstrap leader's verified peer/Raft addresses, leader certificate PEM,
and independently verified certificate fingerprint, then start as `--role
node`. The certificate is pinned into the join intent so Raft TLS can
authenticate the leader before the first pairing response. Pairing sends the
persisted cluster ID and advertised Raft address.
The orchestrator commits a pending trust record, authorizes that authenticated
peer for Raft transport, adds it through the existing quorum, then commits
active membership and applies both local trust rosters. Repaired retries use
the committed certificate and do not consume a second PIN. Ejection removes the
voter before committing revocation. Startup reconciles committed records to
both trust rosters, checks them against voter configuration, and fails closed
on unmanaged legacy pins or inconsistent membership.

Voter admission is now available, but membership handlers and all application
mutations remain behind the global read-only guard. Quorum-backed application
authority is not implemented yet, so state-changing HTTP requests continue to
return `503 Service Unavailable`. Startup retries transient leadership or
unknown-outcome errors while reconciling membership for up to ten seconds,
then fails rather than starting with uncertain trust. This remains a staged
safety restriction, **not completed quorum enforcement for writes or a global
split-brain guarantee**. The first voter is not a usable multi-node cluster
yet. Disabling `quorum_enabled` restores discovery-based behavior; the created
enrollment is retained and is not used.

## Consensus-core recovery and membership

The consensus core's quorum reads wait for preceding committed entries to be
applied locally, and submitted mutations that lose leadership or shut down are
reported as outcome unknown. Membership reads use the applied committed
configuration rather than Raft's potentially uncommitted latest configuration.
Voter changes compare against the committed configuration index; concurrent or
uncertain changes must be reconciled and retried.

The FSM records committed configuration changes alongside its applied index
and snapshot state. Recovery rejects corrupt committed configurations, a
mismatch between snapshot contents and Raft metadata, and a corrupt newest
snapshot instead of restoring an older FSM snapshot while Raft uses the newer
one. Replayed entries do not reapply rejected worker challenges, and snapshots
wait until Raft catches up with the recovered FSM. These safeguards do not
connect the core to application state, startup, or runtime membership.
On local restart, an older snapshot without embedded membership can use its
Raft snapshot metadata. An older snapshot installed over the network does not
provide that metadata to the FSM; fencing and committed-membership reads fail
closed until a newer committed configuration is applied.

The core validates the pinned peer certificate on both incoming and outgoing
Raft connections. Its TLS 1.3 and client-certificate requirements also apply
to server configurations selected dynamically during a handshake. Cluster
identities are published atomically; the identity
filesystem must support hard links or creation fails. A newly initialized Raft
store is bound to its cluster identity before it can exchange Raft messages.
Missing or mismatched stores,
missing identity metadata, and corrupted or missing applied commands fail
closed rather than silently creating a new cluster or dropping committed
state. An initialized participant with no durable Raft state also fails
closed, including one stopped before its initial enrollment completed.

The core has a three-voter loopback test using authenticated TCP/TLS streams:
it isolates the leader, checks that the minority cannot commit, and verifies
replication after reconnection. This exercises the library, not the running
application, its worker routes, or a physical LAN.

The previous unbound consensus identity/store format cannot be opened
automatically; a safe migration and re-enrollment tool is not yet available.
Preserve the complete state and obtain an authoritative recovery procedure
before migration or recovery. Do not copy a node's Raft state to another node,
rebootstrap a missing store, or restore an old identity/database backup into a
running cluster. The binding does not detect rollback or cloning of an entire
matching identity and database, and it is not a disaster-recovery protocol.

## Experimental worker-fencing primitive

The standalone core includes a worker-fencing primitive, but **no application
endpoint or background operation uses it**. It does not prevent split brain in
the running application and must not be enabled as a complete safety mode.

In the primitive, an operation ID is immutably bound to a cluster, target
worker, and request digest in committed Raft state. Both the worker and the
named coordinator must be voters when a fresh worker-generated challenge is
committed; the worker checks the exact challenge and its locally applied
membership before durably reserving the attempt. A later retry is rejected and
requires reconciliation. If a callback fails, the process stops after
reservation, or the outcome cannot be persisted, the effect's outcome is
unknown. The journal does not cache the result or make an external effect
exactly once.

This design assumes crash-fault Raft participants, uncompromised identities,
and correctly implemented caller callbacks. Integration must authenticate
both directions with current certificate pins, submit the challenge to the
same authenticated coordinator, and hash every effect-relevant request field.
Operation IDs must be stable, unique, and not contain sensitive data. The
application decision authorizing the effect must itself be committed first.
All worker, engine, controller, pairing, and other side-effect paths need the
same protection, with owned cancellation and shutdown.

A committed challenge is not a lease. An already authorized or in-flight
request may be delayed across leadership or membership changes, and already
running external work may continue. Local membership checks only reflect the
worker's applied state; they are not a real-time revocation mechanism.
External engines do not enforce monotonic fencing tokens. Cloned or rolled-back
matching identities and journals are not detected, and malicious voters are
outside Raft's crash-fault model. Operation, challenge, and reservation records
have no retention or garbage-collection policy; unbounded growth can exceed
the snapshot restore size limit.

Before any rollout, implement explicit cluster creation and admission,
application-wide replicated state and authority gates, mixed-version rejection,
safe membership/identity recovery, and multi-process partition, delayed-message,
restart, and migration acceptance tests.

## Native identity validation

The default identity tests use an in-memory credential-store double. To test
the current account's native store explicitly, set
`MAISTR0_TEST_NATIVE_KEYRING=1` and run
`go test ./internal/peeridentity -run '^TestOpenProtectedNativeCredentialStore$' -count=1`.
The test uses and removes a unique credential.
