# LAN election and partitions

The product goal is one intended cluster per LAN, but the current election
does not enforce that goal. Support for multiple deliberately configured
clusters on one LAN is deferred to a future change.

## Troubleshooting separate clusters

On each host, run `maistr0 --diagnostics` to inspect the configured node ID,
advertised and coordinator endpoints, discovery authentication mode, and local
IPv4 interfaces. The report strips endpoint credentials, paths, and query
strings. When the local API is running, it also reports its discovered peers,
the node's pairing and last registration state, and any cached version
incompatibility. It reports whether the local discovery receive socket is
bound and how many bind/read failures occurred since startup when the running
service exposes that status. These observations can be stale: a bound socket
does not prove traffic is flowing, discovery is not proof of reachability or
authentication, and a stored pin is not a current TLS check. Beacon health is
not yet exposed by the local API.

A node can also use an explicit HTTPS `orchestrator_addr` when broadcast is
unavailable. The address is a locator, not an identity: the node verifies the
coordinator's certificate against its existing pin, or pairs using the current
same-subnet or PIN/fingerprint policy. With strict verification disabled, a
same-subnet node can use the one-time PIN without the fingerprint. Once an
orchestrator is paired, an unknown configured or discovered coordinator does
not silently replace it under same-subnet auto-pairing; use an independently
verified fingerprint to authorize a new identity off-subnet or when strict
verification is enabled.
A known pinned coordinator can reconnect at a different address.
These checks do not yet bind a seed to a persistent cluster identity.

Compare the effective settings and recent application logs on both hosts.
Check UDP port 7999 in both directions, TCP access to the advertised
orchestrator and node endpoints, firewall and Wi-Fi client isolation rules,
and which interfaces and routes carry the traffic. If discovery authentication
is enabled, all participants need the same secret and clocks within the
accepted skew; do not share the secret in diagnostics. A visible announcement
does not prove its advertised address is reachable or its identity is trusted.
Check pairing policy, changed certificate pins, and registration failures
separately. An older-version registration can return HTTP 409 while the
orchestrator still records the node.

Do not delete identity, memory, or task files to force convergence. Back up
and preserve both sides when independent clusters have accumulated state.

Default automatic startup waits one 15-second discovery lease before choosing
a role. If it sees an active orchestrator, it joins that coordinator as a node;
otherwise, it elects among the visible startup candidates by capability score
and stable ID. Explicit orchestrator startup still uses capability and stable
ID to select its coordinator. The UDP discovery listener keeps an announcement
visible for 15 seconds after it was last heard. The election has no quorum,
consensus log, or cross-partition coordinator.

If a LAN is partitioned, the candidates visible on each side can differ. Each
partition may elect its own local winner, and both winners may continue serving
their local cluster. When announcements become visible again, instances rank
the currently visible candidates using the same capability/ID ordering; an
announcement that has expired is no longer part of that view. This is local
leader selection, not a guarantee that only one leader exists across a
partitioned network.

Node agents probe their current orchestrator's `GET /api/status` endpoint every
five seconds with a two-second request timeout, verifying the expected paired
coordinator identity before sending the request. Four consecutive failed
probes start a background failover election without blocking node task scheduling.
Changing the selected coordinator cancels its predecessor's election and
starts a fresh failure count; a new election waits for the old callback to end.
The failed coordinator is excluded from that node's election view while the
visible startup candidates are ranked for one 15-second discovery lease.
When the node selects a different coordinator, it resumes accepting the old
coordinator's announcements after the previous election callback exits.
Recovery also restores discovery after cancellation completes, so a late
election callback cannot leave the recovered coordinator excluded. Receiving
an announcement does not by itself establish trust or reachability.
Startup and failover refuse an election if the receive socket fails during
that window, even if it has recovered by the end. A node retries failover
after a transient listener failure while the coordinator remains unreachable.
If the coordinator responds during the election window, the node cancels that
election and stops advertising its candidacy. If cancellation is observed
before constructing a promoted server, its task and shard stores are not
opened. Cancellation can race with that check. Once construction starts,
recovery cancellation alone does not abort promotion: construction
recovers persisted tasks, and startup and shutdown can change shard state or
stop engines. A promotion already in progress may therefore still complete
after recovery. The node rechecks the selected coordinator identity and
address before updating its local selection, but a newly started server can
serve before that check. These checks detect neither dropped or one-way
traffic nor partitions and are not a worker fence.

A promoted node reuses its paired node identity and member certificate roster;
it does not create a new trust identity. Members that already trust that node
can register with the promoted coordinator, and update its role to
orchestrator after registration. Untrusted LAN announcements cannot win a
failover election. New members still require authorization: with strict pairing
verification disabled, PIN-less enrollment is accepted only from a prefix
assigned to the elected leader's local interfaces. A same-subnet join can
also use the leader's one-time PIN without a fingerprint. Off-subnet or strict
joins require both the PIN and an out-of-band verified certificate fingerprint.
Node-PIN invitations on the same subnet can instead be accepted locally
without entering fingerprints when strict verification is disabled.
Discovery visibility alone does not grant membership.

Ejected node IDs are persisted and shared with joined nodes during peer
refresh. A promoted node enforces the latest blocklist it received, but a
partition or promotion before refresh can leave it stale; this propagation is
best-effort and does not provide partition-safe revocation. A valid manual
pairing PIN reauthorizes an ID. A device using a new ID is not covered.

A combined-role host can advertise both its worker and a coordinator candidate
under the same identity. For an already registered, trusted worker, coordinator
announcements do not mean the worker disappeared: the orchestrator continues
probing the worker's registered mutual-TLS address rather than the advertised
coordinator port. Failed worker probes and expired announcements still make the
worker unavailable. A worker explicitly announcing a different coordinator is
still excluded from the old coordinator's scheduling.

For a discovered worker, the coordinator temporarily prefers the address from
its most recent successful identity-checked TLS status probe over the address
in a periodic registration. That preference expires after 15 seconds or when
discovery no longer verifies the worker. It does not prove continued
reachability; explicitly configured addresses are still used for discovery
and registration. Remote registrations must identify the same node as the
authenticated client certificate.

Failover remains partition-local. Simultaneous elections on disconnected
network segments may promote different nodes, and recovery does not provide
quorum-based conflict resolution or globally exclusive writes.

### Stepping down after failover

A failover-promoted orchestrator checks its discovery view every five seconds
for a trusted active orchestrator that should lead instead: one that outranks
it, the orchestrator it replaced (when that one leads at least as many
members), or one that leads more members. The challenger must also answer the
promoted node's mutual-TLS `GET /api/status` with a 2xx response, meaning it
still considers itself elected; an orchestrator that can see a higher-ranked
promoted node yields with HTTP 503 instead, so only one side steps down. The
same challenger must qualify on two consecutive checks.

On stepping down, the promoted orchestrator stops announcing itself and
answers as a yielded instance (HTTP 503). Its node agent points at the
challenger, registers there, and resumes its ordinary node announcement. The
retired orchestrator keeps its listener bound and is reinstated if a later
failover elects the same node again. This heals one-way visibility, where the
original orchestrator cannot hear the promoted node's announcements, but it is
still not consensus: neither side can resolve a partition it cannot see.

### Multi-homed hosts

Announcements are sent from a socket bound to each local IPv4 LAN address to
that interface's subnet broadcast address. On a host with several interfaces
on one subnet (for example a Hyper-V external switch and a network bridge), an
unbound socket would let the OS route every broadcast through one preferred
interface, which other nodes might not hear. If binding an address fails, that
interface falls back to the OS default route and is retried at most once every
five seconds. On wildcard listeners, automatically chosen HTTPS advertisements
use the sending interface's address; explicitly configured addresses and
fixed listener hosts are preserved. A fallback socket uses the default
advertisement rather than claiming the interface that failed to bind.

Receivers retain a bounded set of recent HTTPS locators per identity. A node
tries alternate coordinator locators with the expected pinned identity, and
the coordinator checks both the worker's pinned TLS identity and status ID
before recording a reachable locator. Failover step-down similarly checks the
challenger's TLS identity and can try alternate locators. Registration uses
the OS-selected source IPv4 address for the coordinator route when the node
address is automatic; loopback and explicit addresses retain the configured
default. These locators are not themselves proof of identity or reachability.
Authenticated announcements retain the existing wire format; older receivers
may retain only the first interface announcement for each timestamp.

The discovery listener retries initial bind and read failures with capped
backoff. Startup still fails if the initial bind cannot be established; a
running node-only listener can recover in the background.

## Write authority and trust

Election is evaluated against each process's current discovery snapshot. An
orchestrator that sees a higher-ranked active orchestrator stops serving its
control API with HTTP 503; this applies to paired TLS callers as well as local
dashboard requests. A partition that cannot see the other winner can continue
to accept writes under its own local view. Ranking and expiration cannot fence
a remote partition that is not visible; this system does not provide consensus
or globally exclusive writes.

Node agents accept plaintext API traffic only from loopback. Other requests
must present a client certificate whose fingerprint is pinned by pairing.
When a node sees a different active election winner, it rejects state-changing
requests signed by a previously paired orchestrator identity; reads and
requests from other pinned cluster members retain their existing behavior.
The paired identities remain pinned across a leadership change, but a pin
proves identity, not current leadership. A previously paired orchestrator can
become the local authority again if it is the best active orchestrator visible
to that node.

Pairing bootstrap is the deliberate exception to ordinary pin authentication.
`POST /api/pairing/join` is accepted only by the locally elected orchestrator.
The cluster-wide strict policy requires a one-time PIN and out-of-band
fingerprint for all joins; otherwise both may be waived for a connection
within a local interface prefix. A TLS invitation creates only a pending
invitation and requires local acceptance. With strict mode off, a node-PIN
invitation may be accepted without fingerprint entry if both connections are
on-subnet; its observed coordinator certificate is pinned for the return
connection, but is not independently authenticated. Other invitations require
independently verified fingerprints. The subsequent join is still checked
against the coordinator's policy. A join with a wrong or expired PIN does not
add a trust pin.

## Optional request-view fencing

Active orchestrator responses expose the server's current view in
`X-Maistr0-Orchestrator-ID` and `X-Maistr0-Orchestrator-Epoch` headers.
`GET /api/status` keeps its existing JSON body shape; the ID and opaque
epoch are available only in response headers. The epoch is fresh at startup
and changes on observed loss of first rank or retirement, including when
the same server later wins again. Treat it as opaque, not as a monotonically
ordered term shared by different machines. A client may
send both headers on a state-changing request. If either supplied value is
missing or does not match the receiving server's view, the request is rejected
with HTTP 409 (`apperr.Conflict`). The response still carries the server's
current view, so the client can refresh before submitting new work. Do not
automatically replay an operation with an unknown outcome.

This fence is deliberately backward-compatible: clients that send neither
header continue to work as before. Pairing and invitation endpoints remain
governed by their existing PIN/trust checks and are not fenced by these
optional headers. A yielded server continues to reject service with HTTP 503
(`apperr.Unavailable`); request-view fencing does not create consensus or make
partition-local elections globally authoritative.

Local generation checks also cover pending work even without these headers.
Workers separately track selection changes by coordinator ID and address.
They discard late heartbeat outcomes and delayed registration, policy, event
and memory responses from a superseded selection. Local checks cannot
distinguish an unseen partition or retract an already admitted external
effect. See the [failure-mode matrix](./distributed-guarantees.md#failure-mode-test-matrix).

## Consensus migration status

The application still runs the ranking-and-TTL election described above.
Quorum consensus is being introduced in stages; the current status and the
coordinated-upgrade requirement are documented in
[`consensus-migration.md`](./consensus-migration.md). Until consensus is wired
to startup and all mutation paths, the runtime does not guarantee one global
coordinator across partitions. The guarantees that do and do not hold across
tasks, capacity, synchronization, and shard groups are summarized in
[Distributed-system guarantees and limits](./distributed-guarantees.md).
The opt-in `quorum_enabled` setting starts Raft only on the explicitly
bootstrapped first voter, defaults the Raft listener to `:7454`, and disables
LAN election and discovery. HTTP mutations are rejected with `503 Service
Unavailable` until voter admission and quorum-backed authority fencing exist.
This staged read-only behavior is not a global split-brain guarantee; see
[`consensus-migration.md`](./consensus-migration.md) before enabling it.