# Executable update paths

This map describes the four distinct update/lifecycle paths as implemented on
2026-12-18. They converge on `selfupdate.applyRequestedUpgrade` and the
replacement helper, but their source authorization and orchestration are not
interchangeable. No common verification or apply helper was extracted: the
shared runner already owns the common replacement lifecycle, while each source
has different trust and failure semantics.

## 1. Central orchestrator-led rollout

```text
enabled + elected coordinator
  -> fetch HTTPS catalog -> validate trusted Ed25519 signature and assets
  -> persist signed pending marker -> queue orchestrator self-update
  -> stage platform artifact -> verify digest, size, version and platform
  -> fence new work -> wait for all update participants to become idle
  -> obtain trusted rejoin ticket -> launch replacement helper
  -> restart/rejoin -> read and verify pending marker
  -> announce release to lagging nodes -> clear marker
```

The pending marker is persisted before self-update so a restart can resume the
cluster rollout. A marker for another URL or a superseded release is discarded;
an invalid signature or malformed marker fails closed. Nodes download their own
platform artifact from the configured service after receiving the signed
catalog.

Transition coverage:

- Election and configuration gates: `TestCentralUpdatePollSkipsWhenOrchestratorIsNotElected`,
  `TestRunCentralUpdatesValidatesOptionsAndStopsWithContext`.
- HTTPS, catalog validation, signature, and artifact digest/version:
  `TestFetchReleaseCatalogRequiresHTTPSAndTrustedSignature`,
  `TestReleaseCatalogRequiresEverySupportedPlatformAndSafePaths`,
  `TestReleaseCatalogSignatureCoversAllArtifacts`,
  `TestDownloadCentralArtifactVerifiesDigestAndReportedVersion`,
  `TestCentralArtifactSignatureFailureNeverDownloads`,
  `TestCentralArtifactDigestMismatchLeavesNothingStaged`.
- Pending marker persistence, validation, restart resume, URL change, and
  supersession: `TestCentralUpdatePollsSelfThenResumesClusterRollout`,
  `TestPendingCentralUpdateMarkerRoundTripRejections`,
  `TestCentralUpdatePollRejectsTamperedPendingMarker`,
  `TestCentralUpdatePollDiscardsPendingMarkerForOtherURL`,
  `TestCentralUpdatePollClearsSupersededPendingMarker`.
- Failure before rejoin/restart: `TestApplyCentralUpgradeFailsClosedBeforeRejoinAndRestart`.
- The complete self-update-then-node-rollout sequence after actual process
  replacement is not covered end to end; the integration test below exercises
  the shared replacement/rejoin path with a local executable instead of a
  signed central catalog. Central rollout restart recovery is covered by the
  state-machine tests.

## 2. Explicit peer-publisher upgrade

```text
validated request + peer updates explicitly enabled
  -> require paired, currently available HTTPS publisher
  -> pin its TLS identity; reject redirects
  -> fetch manifest (verify configured signature, or legacy checksum mode)
  -> download and validate digest, size, version and platform
  -> fence new work -> wait idle -> recheck publisher pin
  -> request rejoin ticket -> launch replacement helper
  -> restart/rejoin -> consume ticket and rotate certificate pin
```

Peer-source authorization is rechecked after the idle wait because trust can
change while the binary is staged. A missing/revoked pin, bad manifest, or
failed ticket preparation prevents restart.

Coverage includes `TestUpgradeHandlerValidatesAndQueuesManualRequest`,
`TestPeerUpgradeGateUsesCurrentPersistedRuntimeSettings`,
`TestDistributionRequiresPairedIdentity`,
`TestDownloadRequiresConfiguredPublisherSignature`,
`TestLegacyPeerDownloadUsesChecksumWithoutPublisherKey`,
`TestDownloadVerifiesBytesVersionPlatformAndCleansPartialFiles`,
`TestApplyRequestedUpgradeFailsClosedBeforeRestartIfRejoinUnavailable`,
`TestUpgradeRejoinTicketSurvivesRestartAndRestoresTrust`, and
`TestUpgradeRejoinTwoNodeLocalCluster`.

## 3. Operator-supplied local executable

```text
validated absolute path
  -> resolve symlinks; require regular file distinct from installed binary
  -> copy to a same-directory staging file
  -> probe version; require a newer supported executable for this platform
  -> inspect staged size/digest -> fence/wait idle
  -> obtain rejoin ticket -> launch shared replacement helper
```

This source is explicitly selected by the operator, so it does not use peer
publisher authorization. It still receives executable/version/platform/digest
checks and the common rejoin-before-stop lifecycle. The two-node integration
test exercises this route.

Relevant coverage: `TestUpgradeRequestRequiresOneValidSource`,
`TestApplyRequestedUpgradeFailsClosedBeforeRestartIfRejoinUnavailable`,
`TestReplacementHelperPreservesArgumentsAndBackup`,
`TestReplacementLockSerializesConcurrentHelpers`,
`TestArtifactManifestRollbackRestoresPreviousSidecar`, and
`TestUpgradeRejoinTwoNodeLocalCluster`.

## 4. Host-controller lifecycle and replacement handoff

```text
dashboard request
  -> validate source and reload persisted opt-in policy
  -> if child is running: verify current coordinator authority and forward
  -> if child is stopped: start child, wait for authority endpoint,
     reject changed authority, then forward request
  -> child stages update and requests controller handoff
  -> helper waits for child and controller to exit
  -> replace executable and restore controller/service ownership
  -> recover by restarting the original binary if replacement startup fails
```

The controller is a lifecycle owner, not another binary source or verifier.
Service-managed cleanup is deferred to controller startup; non-service
replacement cleanup is passed as restart arguments. Cleanup only accepts the
staged helper beside the installed executable.

Coverage includes `TestUpgradeActionForwardsOneValidatedSourceToRunningNode`,
`TestStoppedUpgradeStartsNodeAndForwardsAfterCurrentAuthorityIsReady`,
`TestStoppedUpgradeRejectsChangedOrchestratorAuthority`,
`TestCentralUpgradeGateUsesCurrentPersistedRuntimeSettings`,
`TestSupervisorStopsWhenChildRequestsUpdateHandoff`,
`TestControllerHandoffRequestMatchesBothProcesses`,
`TestReplacementStartArgsRespectControllerOwnership`,
`TestDeferredCleanupPersistsTheStagedHelperPath`,
`TestCleanupRefusesPathsOutsideStagedImage`,
`TestCleanupPendingRecoversStagedJobAfterCrash`,
`TestLaunchHelperRejectsVersionMismatchAndBadHandoffs`, and
`TestReplacementHelperPreservesArgumentsAndBackup`.

## Shared replacement and rollback behavior

The replacement helper validates the staged image again, serializes concurrent
replacement attempts, waits for the exact parent/controller processes, backs up
the installed executable and sidecar, and restores them if installation or
restart fails. Platform-specific lock implementations stay separate. Coverage
is in `internal/selfupdate/selfupdate_test.go`,
`internal/selfupdate/central_state_machine_test.go`, and
`internal/selfupdate/process_windows_test.go`.

## Refactor decision

There is no second generic update workflow to extract. `applyRequestedUpgrade`
already shares idle fencing, rejoin preparation, helper launch, status, and
cleanup across the three request sources. The staging branches intentionally
retain distinct trust rules (operator path, paired peer, signed central
catalog); the host controller intentionally owns process authority and
restart. Further abstraction would obscure these differences without removing
meaningful duplication.
