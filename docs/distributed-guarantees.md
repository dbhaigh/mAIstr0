# Distributed-system guarantees and limits

This page states what the current architecture guarantees, what it does not,
and which tests show each behavior. It summarizes behavior that is documented
in more detail in:

- [LAN election and partitions](./lan-election.md)
- [Dispatcher retries](./dispatcher-retries.md)
- [Memory and task-history synchronization](./memory-sync.md)
- [Consensus migration status](./consensus-migration.md)
- [Concurrency, backpressure, and resource ownership](./concurrency-ownership.md)

These characterization tests run in the default suite without real models,
accelerators, or network partitions. They use fake engines, `httptest`
servers, injected discovery snapshots, and fake supervisor processes. A
passing test shows the behavior of those code paths. It does not certify a
particular hardware or network deployment.

## Summary of non-guarantees

The runtime does **not** provide:

- **A single cluster-wide coordinator during a partition.** Election ranks the
  candidates visible to each process. Each side of a partition can elect,
  promote, and serve its own coordinator.
- **Globally exclusive writes or fencing.** Pins prove identity, not current
  leadership. View headers are optional, and a node that cannot see a newer
  winner still accepts writes from the coordinator it last saw.
- **Exactly-once execution or delivery.** Separate submissions, partition
  winners, cache expiry, worker restart and operator retries can duplicate
  effects. A failed response does not establish that execution failed.
- **Conflict-free merging of divergent coordinators.** When a partition
  heals, the losing coordinator yields. Memory merges are additive and
  idempotent. Task history replaces records by task ID. Neither replays or
  reconciles the work each side performed independently.
- **Forced termination of uncooperative handlers.** SIGTERM, Ctrl+C, and
  tray **Quit** initiate cooperative component shutdown. Pending protocol
  classifiers are closed and joined; HTTP handlers receive cancellation and
  have a shared five-second shutdown grace. An engine that ignores its context
  cannot be forcibly stopped as a Go goroutine. Signal notifications are
  restored before cleanup, so a subsequent signal uses the operating-system
  default action. Startup calls without context support may
  finish before component shutdown begins. Restart recovery marks persisted
  active dispatch attempts as outcome-unknown and non-resumable.

## Authority and mutation inventory

**LAN mode is local authority, not a lease or a Raft term.** Automatic startup
listens for 15 seconds, prefers an active coordinator and otherwise ranks the
visible candidates. Higher capability wins, then lower ID. An ordinary
candidate does not displace an active coordinator. Announcements refresh
visibility for 15 seconds, not an exclusive right to write. With discovery
disabled, a non-retired explicit coordinator considers itself elected.
Workers probe the selected coordinator every five seconds (two-second timeout);
four consecutive failures trigger a new 15-second election. Recovery or a
changed selection cancels the old election. A promoted server can retire
without closing its listener. Reinstatement still requires winning the local
ranking. There is no atomic transfer of task ownership between processes.

Production HTTP listeners check local election and trust; the route mux alone
is not the authorization boundary. Observed rank loss or retirement invalidates
captured coordinator work. Workers also invalidate their local selection on
endpoint or ID changes, including A to B to A. A restart creates a fresh opaque
view, not a restored leadership grant. The optional [view headers](./lan-election.md#optional-request-view-fencing)
do not travel as a mandatory worker term. Checks at admission, body reads,
queue exits and selected I/O boundaries cannot recall a request already sent,
roll back an in-progress disk write or stop an external process. Local cleanup
and recording an interrupted outcome remain necessary after authority loss.

**Staged quorum mode** uses authenticated Raft transport, durable membership,
committed configuration and operation-ID deduplication inside the consensus
core. An isolated minority cannot commit there. The worker challenge protocol
is tested separately; normal tasks, routing, placement, memory and updates do
not commit through it. Production state-changing HTTP requests, including
pairing, remain disabled (503), as do LAN registration, synchronization,
failover, coordinator shard recovery/repair and central update coordination.
Startup membership reconciliation still runs. This is not a writable quorum
control plane. See [consensus migration](./consensus-migration.md).

| State and owner | Mutation paths | Boundary and recovery |
| --- | --- | --- |
| Membership and availability: discovery, election, registry | Announce/expire, elect/promote/retire, register, probe, heartbeat, health sweep, eject, roster and event refresh | Reject delayed results for a changed local view. Probe publication and expiry compare the original registration, not just its timestamp. Ejection revokes local trust before registry removal. |
| Node configuration: worker and local operator | Model enable/disable and refresh, runtime settings, properties, service actions, pairing policy, drain/stop and their dashboard proxies | Preserve route-specific loopback, trusted member and coordinator checks. A trusted certificate alone is not a grant of coordinator status. |
| Placement: orchestrator and worker supervisors | Shard create, membership reload, start/stop/restart/delete, repair/evict, reservation and health recovery, pipeline reshard, stage load/unload and request open/prefill/decode/forward/close | Recheck placement and readiness before restoring capacity. Failed startup releases reservations. A retired owner must not send rollback stops to a successor's members; inspect any already-started processes. |
| Deployment: provisioner and worker | Pull/refresh models, install workers, download/configure heads, start/restart/stop managed engines, proxy generation, automatic provisioning | Worker lifecycle checks remain in force. A process already started, supervisor restart or completed download is not undone by election. |
| Task and inference: task manager, dispatcher, worker | Create/submit, plan, assign/reassign, reserve, execute, validate, complete, approve, synthesize, cancel, resume, checkpoint, replica import and restart; direct/chat/router, peer, agent and dialogue turns | Persist running attempts before sending workflow work; retain unknown outcomes rather than replaying. Interactive turns, separate submissions and provider calls do not gain durable worker deduplication. |
| Memory: local stores and sync owners | Experiences, facts and deletion, dialogues/session state, pruning, snapshot merge, peer acknowledgements, task-history pull/push | Snapshot-bound acknowledgements; peer positions merge monotonically. Local writes and replication are not a distributed transaction. |
| Executables: local update owner and coordinator | Poll signed catalog, persist rollout marker, queue self-update, fan out upgrade requests, stage/apply peer or central bundles, prepare rejoin | Check eligibility across polling and fanout; keep signature, pin, local approval and drain requirements. Losing authority cannot unstage an already accepted upgrade. |
| Pairing and trust: identity store | PIN creation/consumption, invitations and acceptance, join/connect, policy and roster propagation, pin replacement, rejoin-ticket issue/consume, revocation, blocklist and explicit reauthorization | Trust is local and persistent where configured. Delayed coordinator responses are checked against the captured selection. Unseen revocations are not globally enforced. |

## Failure-mode test matrix

Run `go test -count=1 ./...` from the root. Each named Go test is independently
selectable with `-run`. Tests model failures at their observable boundaries:
injected views, closed connections, stopped or failing supervisor doubles,
coordinated delays and reopening real stores. They do not power-cycle machines.

| Fault | Expected observation | Reproduction |
| --- | --- | --- |
| Simultaneous candidates, partition and healing | Stable ties; both sides can write while isolated, loser yields on shared view | `TestElectionTieBreakIsStableAcrossInputPermutations`, `TestPartitionElectsOneLeaderPerSideAndHealsToOne`, `TestPartitionHealingCrashAndRestartInvalidateOldWrites` |
| Coordinator crash, restart, stale view | Expiry permits local failover; the old epoch cannot authorize a write against a fresh instance | `TestHeartbeatMonitorElectionThresholdCharacterization`, `TestFailoverReElectionCharacterization`, `TestPartitionHealingCrashAndRestartInvalidateOldWrites` |
| Stale heartbeat or late promotion | A replaced coordinator's failure does not trigger another election; shutdown fences promotion | `TestHeartbeatIgnoresFailureAfterCoordinatorChanged`, `TestFailoverCoordinatorCloseFencesLaterPromotion` |
| Retirement and reinstatement during a write | Reject delayed cancellation, approval, ejection, PIN rotation, memory deletion, outbound work, partial registration and queued execution even after A returns | `TestDelayedBodylessMutationsAfterReinstatement`, `TestRetirementInvalidatesOldViewAndPendingWrites`, `TestRegistrationFencedWhileReadingBody`, `TestCoordinatorExecutionAdmissionRechecksHandoff` |
| Delayed discovery, registration, policy, events or catalog | No resurrection of an old endpoint, stale worker selection or self-update from a superseded poll | `TestDelayedDiscoveryProbeCannotRestoreMembership`, `TestFailedProbeCannotExpireSameTickRegistration`, `TestDelayedCoordinatorRepliesAfterHandoff`, `TestCentralUpdatePollSkipsWhenOrchestratorIsNotElected` |
| Worker disappears during inference or reply is lost | No second dispatch; ambiguous workflow becomes non-resumable | `TestPeerDispatchLostResponseRequiresReconciliation`, `TestDispatchDoesNotRetryWhenCompletedResponseIsLost`, `TestDispatchResultAfterReinstatementRequiresReconciliation` |
| Duplicates, conflicting payload, panic or cancelled waiter | One owner while retained, independent waiter cancellation, conflict or unknown instead of recomputation | `TestExecuteAttemptIdentityAndAmbiguousChat`, `TestExecuteConcurrentDuplicateAndCancelledWaiter`, `TestAttemptPanicDoesNotStrandDuplicates` |
| Ambiguous 503, first-byte timeout, unknown 404 or known missing model | No speculative replay; only explicit missing-model refusal permits another placement after dispatch | `TestInferenceDoesNotReplayAmbiguousOutcomes`, `TestRouterDoesNotReplayFirstByteTimeout`, `TestPeerDispatchUnrecognizedNotFoundIsAmbiguous`, `TestRouterRetriesMissingModelBeforeForwardingContent`, `TestEndToEndInferenceBenchmarks` |
| Restart with active work, stale replica rejoining | Completed records stay terminal; lost active attempts become unknown; no duplicate local admission | `TestRestartClosesRunningAttemptAsOutcomeUnknown`, `TestStaleReplicaCannotUndoExecutionEvidenceAcrossRestart`, `TestPartitionLocalDispatchAdmissionAndOrphanRecovery` |
| Delayed or reordered synchronization and restart | No import from a superseded coordinator or standalone leader, or acknowledgement of unsent history; committed watermarks do not regress | `TestStandaloneReplicationLosesAuthorityDuringUpload`, `TestDelayedMemoryPullAfterHandoffDoesNotAdvanceWatermarks`, `TestTaskHistoryRejectsRetiredFetchAndAcknowledgesOnlySentSnapshot`, `TestOutOfOrderSnapshotsConverge`, `TestWatermarksPersistAcrossRestart` |
| Memory merge fails part-way, then the store restarts | No watermark published or record served for the unfinished merge; a retry completes it | `TestFailedMergeDoesNotAdvanceWatermarks`, `TestInterruptedMergeStaysUnpublished` |
| Worker fails during deployment, member lost or head changed | Reverse rollback while authoritative, reverify on recovery, do not restore invalid reservations | `TestShardCreateMemberStartFailureStopsStartedMembersInReverse`, `TestShardRecoveryFromPersistedStateReverifiesMembers`, `TestShardGroupRecoveryRejectsReconfiguredHead` |
| Handoff during start/recovery; degraded inference | No stale readiness or reservation; dispatched generation requires reconciliation | `TestShardDeploymentHandoffDuringHeadStart`, `TestShardRecoveryLosingAuthorityDoesNotRestoreCapacity`, `TestShardGenerationCancelledOnDegradedGroupRequiresReconciliation` |
| Certificate replacement, revoked re-enrolment and ticket replay | Changed pin requires repair; local ejection survives restart/promotion; ticket is node-bound and single-use | `TestRuntimeCertificateRotationRequiresPeerRepair`, `TestEjectionDuringRegistrationCannotRestoreWorker`, `TestEjectedNodeRequiresPINAfterRestart`, `TestPropagatedEjectionIsEnforcedAfterPromotion`, `TestRejoinTicketIsNodeBoundDurableAndSingleUse` |
| Raft isolation and recovery versus application writes | Minority cannot commit to the core, committed state survives restart; application writes remain disabled | `TestPartitionedMinorityCannotCommitMutations`, `TestSingleNodeMutationSurvivesRestart`, `TestWorkerFenceRejectsMinorityAndPinnedNonLeader`, `TestQuorumReadOnlyRejectsMutationsIncludingPairing`, `TestQuorumReadOnlyRejectsAllMutationsAndAllowsReads` |

## Coordinator discovery, election, and failover

**Guaranteed**

- Ranking is deterministic. The same visible candidate set elects the same
  winner regardless of the order in which announcements arrived. Ties are
  broken by capability score, then stable ID.
  (`TestElectionTieBreakIsStableAcrossInputPermutations`)
- An announcement expires 15 seconds after it was last heard, and only
  expired candidates leave the view. A fresh announcement restores an expired
  leader. (`TestSnapshotDropsOnlyCandidatesOutsideTheTTL`,
  `TestExpiredLeaderIsRestoredByAFreshAnnouncement`)
- Once every process shares one view again, every process elects the same
  winner. (`TestPartitionElectsOneLeaderPerSideAndHealsToOne`,
  `TestPartitionWinnersAgreeOnceAllSidesShareOneView`)
- An orchestrator's write authority follows its current local view; it
  rejects service with HTTP 503 when it sees a higher-ranked active
  orchestrator. (`TestWriteAuthorityFollowsLocalView`,
  `TestYieldedOrchestratorRejectsPairingAndMutations`)
- A node starts a failover election only after the configured number of
  consecutive failed heartbeat probes. Untrusted candidates cannot win.
  (`TestHeartbeatMonitorElectionThresholdCharacterization`,
  `TestFailoverReElectionCharacterization`)
- After the failover coordinator is closed, an in-progress election window
  ends and no later election, promotion, or step-down watch starts.
  (`TestFailoverCoordinatorCloseFencesLaterPromotion`,
  `TestFailoverElectionWindowElapsesWhileOpen`)

**Not guaranteed under partition**

- Each side elects and serves a local winner.
  (`TestPartitionElectsOneLeaderPerSideAndHealsToOne`,
  `TestFailoverPartitionsPromoteIndependently`)
- Both winners accept writes for as long as they cannot see each other. There
  is no quorum, lease, or epoch that stops the minority side.
- Detection is bounded by timers, not by agreement: four failed five-second
  probes, then a 15-second election window. A slow but live coordinator can
  be replaced while it is still serving some members.
- Healing depends on announcements becoming mutually visible. One-way
  visibility heals only through the step-down check described in
  [LAN election](./lan-election.md#stepping-down-after-failover). If the
  weaker leader can never see the stronger one, both stay elected.
- A heartbeat is not a lease. Selection changes reset the failure count;
  shutdown joins the cancellable election callback but cannot undo work
  already started by a promotion.

## Pairing, trust, and lifecycle authority

**Guaranteed**

- A pairing PIN expires after 30 minutes, is accepted once, and is locked out
  after 20 failed attempts. A successful remote join rotates the PIN.
  (`TestPairingPINLifecycleCharacterization`,
  `TestRemotePINJoinRotatesPINForNextJoin`)
- A node invitation PIN persists in the native credential store, expires after
  30 minutes, and rotates on consumption or expiry. It is local-dashboard-only
  and does not replace local acceptance. Fingerprint confirmation is required
  for strict, off-subnet, and legacy invitations; same-subnet node-PIN
  invitations can omit it when strict verification is off.
  (`TestNodePairingPINPersistsAndRotates`,
  `TestNodePINInvitationRequiresPINAndLocalConfirmation`)
- A rejected join (wrong, expired, or reused PIN) leaves the trust roster
  unchanged. (`TestRemotePairingJoinRejectionsLeaveTrustUnchanged`)
- Pinned clients refuse a server that presents a different certificate, or a
  pinned certificate under another expected ID. Unpinned TLS clients are
  rejected by trusted-peer gates.
  (`TestPinnedClientsRefuseServerWithDifferentCertificate`,
  `TestPinnedDialRejectsPinnedServerUnderAnotherExpectedID`,
  `TestTrustedPeerGatesRejectUnpinnedClientsOverTLS`)
- Revoking a pin closes its tracked inbound and outbound connections, and
  later requests fail. (`TestRevocationClosesConnectionsAndFailsLaterRequests`,
  `TestRevocationClosesTrackedInboundConnection`)
- Successful ejection persists the node ID, revokes its trust and rejoin
  tickets, and requires a valid one-use PIN for readmission. A node promoted
  after receiving the blocklist enforces its stored snapshot.
  (`TestEjectedNodeRequiresPINAfterRestart`,
  `TestPropagatedEjectionIsEnforcedAfterPromotion`)
- When a node sees a different election winner, it rejects state-changing
  requests from the previously paired orchestrator. Reads, and requests from
  other pinned members, keep their existing behavior. Managed-engine lifecycle
  endpoints reject callers that are not the current coordinator.
  (`TestCoordinatorWriteFenceMethodAndCallerMatrix`,
  `TestCoordinatorHandoffMovesWriteAuthorityOverMutualTLS`,
  `TestManagedLifecycleEndpointsRejectUnauthorizedCallers`)
- A request that supplies stale or incomplete view headers is rejected with
  HTTP 409. (`TestViewFenceAdditionalStaleViewCases`)

**Not guaranteed**

- Discovery does not authenticate membership or leadership. New enrollment
  can omit both the PIN and fingerprint only when strict verification is
  disabled and the accepted connection shares a prefix assigned to the
  orchestrator's local interfaces. On that subnet, a valid one-use PIN can be
  used without a fingerprint. Discovery metadata alone never grants
  membership. Same-subnet node-PIN invitations without verified fingerprints
  trust the LAN for first contact, so an impersonator can capture PINs.
  Existing pinned relationships can reconnect.
- Requests without view headers do not prove which server incarnation the
  client intended. They still undergo local admission checks.
- A node that cannot see the newer winner still treats the old orchestrator
  as current.
- Ejection propagation is best-effort. Partitions, early promotion, and older
  versions can leave a coordinator with a stale blocklist; a device can also
  rejoin with a different self-selected node ID.
- Trust updates use an owner-restricted temporary file, file sync, and atomic
  replacement, with directory sync where supported. Failed additions,
  revocations, and ejections roll back the in-memory state. A directory-sync
  error can occur after replacement, so a failed write does not prove that the
  old on-disk state remains; reconcile before retrying.
  (`TestTrustPersistenceFailureCharacterization`,
  `TestPairingJoinPersistenceFailureCharacterization`)
- A pairing join whose trust write fails returns HTTP 400, not a server error,
  and consumes the PIN without issuing a replacement.
- The node write fence only checks callers that were paired as orchestrators.
  Other pinned members can still send state-changing requests. A node that
  knows no coordinator treats itself as the coordinator.

## Task lifecycle, retries, and recovery

**Guaranteed**

- A dependent subtask waits for every prerequisite and receives their outputs
  in order. A failed prerequisite releases its dependents without input
  rather than blocking them.
  (`TestDependentWaitsForEveryPrerequisiteAndReceivesOrderedOutputs`,
  `TestFailedPrerequisiteReleasesDependentsWithoutInput`)
- Approval is accepted once, including under concurrent approval, and only
  for a task that is awaiting approval.
  (`TestApproveIsAcceptedOnlyOnceUnderConcurrency`,
  `TestApproveRejectsTasksNotAwaitingApproval`)
- A finished subtask or terminal task ignores late or duplicate outcomes. A
  finished subtask cannot be started again, and a finished dispatch attempt
  is recorded once. (`TestTerminalTasksIgnoreLateSubtaskUpdates`,
  `TestFinishedDispatchAttemptCannotBeRecordedTwice`)
- One task manager admits at most one active dispatch attempt per subtask.
  An unknown outcome blocks automatic retry, reassignment, and task resume;
  late success cannot overwrite that state. (`TestDuplicateDispatchAttemptAdmissionIsSingleFlight`,
  `TestDispatchDoesNotRetryWhenCompletedResponseIsLost`,
  `TestRestartClosesRunningAttemptAsOutcomeUnknown`)
- Only failed or cancelled tasks can be resumed. Resuming any other task
  returns HTTP 409, and concurrent resume requests admit exactly one caller.
  (`TestResumeIsLimitedToStoppedTasks`,
  `TestConcurrentResumeAdmitsExactlyOneCaller`)
- A resume or an approval that cannot be saved leaves the task as it was, so
  the action can be repeated, and a synthesis start that cannot be saved
  leaves a resumable failed task. Resuming a task whose subtasks are all
  complete returns it to its approval gate or synthesizes its result.
  (`TestResumePersistenceFailureLeavesTaskResumable`,
  `TestApprovePersistenceFailureLeavesTaskAwaitingApproval`,
  `TestSynthesisStartPersistenceFailureLeavesTaskResumable`,
  `TestResumeWithNoUnfinishedSubtasksFinishesTheTask`)
- After a restart, a persisted running attempt is recovered as failed with an
  unknown outcome and cannot be resumed until it is reconciled outside the
  application. Failures known to precede execution can still be resumed.

**Not guaranteed**

- There is no cluster-wide fencing or exactly-once execution. A partition can
  produce independent local coordinators and task managers, and duplicate
  submissions can create separate tasks. See
  [lost responses and duplicate compute](./dispatcher-retries.md#lost-responses-and-duplicate-compute).
- Cancellation cannot prove a worker stopped; a worker may continue side
  effects after its request is canceled. Its outcome remains unknown locally.
- Some task records have a resumable flag, but any unknown execution outcome
  overrides it; the resume handler checks both the flag and attempt history.
- Separate managers can independently admit work for the same task ID during a
  partition. Replica synchronization is not a distributed lock and cannot
  merge or fence concurrent side effects.

## Capacity reservations

**Guaranteed**

- A router reservation is released exactly once on each tested terminal
  path: a successful stream, a non-retryable upstream rejection, a client
  cancellation before upstream headers, and a client disconnect after the
  stream is committed. (`TestRouterReleasesCapacityOnEveryTerminalPath`)
- Concurrent routed requests never exceed a node's orchestrator-side
  capacity. (`TestRouterConcurrentRequestsNeverExceedNodeCapacity`)
- Workers also apply their execution-capacity gate to direct generation,
  chat, proxy, managed-engine proxy, and dialogue inference.
  (`TestDirectGenerateWaitsForNodeExecutionCapacity`)
- A shard-group request lease is single-use and remains safe when the group
  is stopped while the lease is held.
  (`TestShardAcquireRequestReleaseIsSingleUseAcrossStop`)
- A failed shard-group acquisition does not call a release callback, and the
  router verifies the head's model only while it holds a lease. It releases
  the lease when verification fails.
  (`TestRouterShardGroupAcquisitionAndHeadVerification`)

**Not guaranteed**

- Reservations are local to one orchestrator process. Two coordinators in a
  partition reserve against the same worker independently.
- Router timeouts and handler panics release reservations through deferred
  calls, but no test asserts those paths.

## Streaming, cancellation, and dashboard updates

**Guaranteed**

- Each in-flight harness or dialogue turn owns its own cancellation handle.
  An overlapping turn on the same session cannot remove another turn's
  handle, and an interrupt cancels every in-flight turn on that session.
  (`TestOverlappingHarnessTurnsKeepTheirOwnCancellation`,
  `TestOverlappingDialogueTurnsKeepTheirOwnCancellation`)
- A streamed harness turn ends with a `done` event when it completes and an
  `error` event when the backend fails. A client disconnect cancels the turn
  without an error event. In every case the turn's cancellation handle is
  removed. (`TestHarnessStreamTerminalEventsAndCleanup`)
- The router does not replay transport errors or stream failures, including
  timeouts before the first byte. A missing-model refusal can still be retried.
- The dashboard snapshot counts every healthy member, regardless of where the
  leader appears in the node list.
  (`TestSnapshotCountsEveryHealthyMemberRegardlessOfLeaderPosition`)

**Not guaranteed**

- Agent-loop progress events are best effort. An event that cannot be queued
  within 50 ms is dropped. The final message returned by the turn is not
  affected.
- Streams cannot be resumed after a disconnect.
- Dashboard updates are coalesced. Slow subscribers miss intermediate
  snapshots and receive a later full snapshot.
- Overlapping turns on one dialogue are not serialized. Each reads the history
  as it was when it started, and replies are appended in completion order.

## Memory synchronization

**Guaranteed**

- Merges are idempotent; repeated and reordered deliveries converge. See
  [memory sync](./memory-sync.md#protocol-behavior) for the tie rules.
- A peer watermark advances only after a complete transfer. An interrupted
  paged pull leaves the watermark unchanged, so the next pass resumes from the
  last committed point. (`TestSyncPeerMemoryInterruptedPagedPullDoesNotAdvanceWatermarks`)
- A store that cannot be read returns an error (HTTP 500 to a peer) instead
  of an empty snapshot, and a sync pass against an unreadable peer does not
  advance watermarks. (`TestPeerMemorySyncGetReportsUnreadableStore`,
  `TestFetchMemorySyncFromUnreadablePeerDoesNotAdvanceWatermarks`)
- A peer watermark ahead of local state, or an older protocol version, falls
  back to a full snapshot.
- Replayed, reordered, interleaved-stale, and partially applied pages
  converge to the same state, and a bbolt peer resume point survives a
  reopen. (`TestSyncCharacterizationReplayedBatchIsIdempotent`,
  `TestSyncCharacterizationReorderedPagesConverge`,
  `TestSyncCharacterizationPartialPageKeepsPeerResumePoint`,
  `TestSyncCharacterizationResumePointSurvivesReopen`)
- A merge that fails part-way, or a store reopened after one, publishes no
  watermark for it and serves none of its records, so no receiver can skip
  the records that were not stored. Carried sequences stay reserved from
  local writes. (`TestFailedMergeDoesNotAdvanceWatermarks`,
  `TestFailedMergeReservesCarriedSequences`,
  `TestInterruptedMergeStaysUnpublished`)

**Not guaranteed**

- Synchronization is eventual. Records written during a partition reach the
  other side only after a later successful pass.
- Facts resolve conflicts by last writer wins, so clock skew between nodes can
  affect which value is kept.
- Store-level `Snapshot()` callers that are not part of synchronization still
  log a read failure and receive an empty snapshot.
- A sequence gap that is already covered by an advertised watermark is
  recovered only by a full snapshot.
  (`TestSyncCharacterizationSequenceGapRecovery`)
- A wiped bbolt peer that keeps its owner ID and writes past its old watermark
  before the next sync hides the reused sequences until a full snapshot.
  (`TestSyncCharacterizationWipedPeerSequenceRegression`)
- A merge that is still restoring a node's own earlier records, or a snapshot
  mixing records with and without origin metadata, can publish that origin
  early, because locally assigned sequences are published at once. See
  [memory sync](./memory-sync.md#protocol-behavior).

## Managed shard groups

**Guaranteed**

- Creation fails without reserving capacity when members lack memory, and
  before starting any engine when a member is unavailable.
  (`TestShardCreateInsufficientMemoryFailsWithoutReservations`,
  `TestShardCreateUnavailableMemberFailsBeforeStartingEngines`)
- While still authoritative, when a member fails to start or does not report
  ready, the coordinator stops known started members in reverse order.
  (`TestShardCreateMemberStartFailureStopsStartedMembersInReverse`)
- Stop and delete are idempotent, and conflicting operations are rejected
  while one is in progress. (`TestShardStopAndDeleteIdempotency`,
  `TestShardOperationsConflictWhileStartInProgress`)
- Recovery from persisted state re-verifies every member before the group is
  ready. (`TestShardRecoveryFromPersistedStateReverifiesMembers`)
- A request still running on a group 60 seconds after a health sweep marked
  it degraded is cancelled, and the group's engines are stopped only after
  that request has released its slot. A workflow subtask cancelled this way
  after dispatch fails with an unknown outcome, not a retryable failure.
  (`TestDegradedShardGroupCancelsItsRequestAfterTheGracePeriod`,
  `TestShardGenerationCancelledOnDegradedGroupRequiresReconciliation`)
- With `auto_deploy_vllm` set, a request that names a model deploys it for
  the first time only across idle nodes whose managed vLLM engines report the
  same cached files, never downloads, and refuses before any engine starts
  when a node no longer matches its report or the planner refuses the set.
  A replacement is planned from the same reports. Planning never places a
  model on a vLLM engine that reports another.
  (`TestVLLMOnDemandDeploysOnlyAcrossAgreeingHolders`,
  `TestVLLMOnDemandRefusesBeforeStartingAnyEngine`,
  `TestShardReconcilerReplansReportedVLLMDeploymentsThroughNodeReports`,
  `TestVLLMPlanningNeverUsesAnEngineThatReportsAnotherModel`)
- A supervisor startup failure leaves the engine retryable, duplicate starts
  are rejected, stops are idempotent, and a pre-launch failure does not leak
  the output pipe. (`TestManagerStartupFailureLeavesRetryableFailedState`,
  `TestManagerRejectsDuplicateStartAndStopsIdempotently`,
  `TestVLLMNetworkPreflightFailureClosesOutputPipe`)

**Not guaranteed**

- A failed member is not replaced automatically; the group degrades and then
  fails until it is restarted.
- Inference is serialized per group. Adding members increases model capacity,
  not request throughput.
- vLLM distributed traffic is not encrypted and requires a trusted private
  network.
- Fake-process tests do not certify tensor correctness or accelerator
  compatibility. Use the [hardware validation checklist](./hardware-validation.md).

## Race testing

The concurrency boundaries above are exercised under `go test -race` on Linux,
including concurrent approval, resume, overlapping turns, router reservations,
and shard leases. Native Windows race runs can fail before tests start; see
[development](./development.md) for that limitation.
