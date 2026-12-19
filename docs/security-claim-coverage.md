# Security claim-to-test map

This map connects user-facing security claims in the
[README security essentials](../README.md#security-essentials) and
[pairing and security](./pairing-and-security.md) to existing automated tests.
It is a coverage map, not a claim that tests prove security against every
attacker or deployment environment.

## Pairing, identity, and trust

- One-use PINs, expiry, attempt lockout, and concurrent consumption:
  `TestPairingPINIsSingleUse`, `TestPairingPINExpires`,
  `TestPairingPINLimitsFailedAttempts`,
  `TestNodePairingPINConcurrentUseSucceedsOnce`,
  `TestNodePairingPINLocksAndFailsClosed`.
- Fingerprint shape, certificate identity, case-insensitive pin comparison,
  and TLS key proof: `TestValidateFingerprintRequiresExactly64HexCharacters`,
  `TestBootstrapFingerprintRejectsDifferentCertificateWithSameID`,
  `TestTrustedCertificateFingerprintComparisonIsCaseInsensitive`,
  `TestPairingRecordMustMatchTLSKeyProof`,
  `TestTrustedPeerGatesRejectUnpinnedClientsOverTLS`.
- Same-subnet defaults, strict/off-subnet policy, invitations, and no PIN
  disclosure to remote peers: `TestSameSubnetWithoutPINIsAcceptedByDefault`,
  `TestSameSubnetWithInvalidPINIsRejected`,
  `TestStrictPairingPolicyRequiresPINOnSameSubnet`,
  `TestPairingFromDifferentSubnetRequiresPIN`,
  `TestStrictPairingRequiresFingerprintAndOneTimePINOnFirstContact`,
  `TestRemotePairingStatusNeverExposesPIN`.
- TLS 1.3, protected credentials, migration, and identity persistence:
  `TestIdentityTLSRequiresTLS13`,
  `TestOpenDoesNotPersistPrivateKeyAndMigratesLegacyIdentity`,
  `TestOpenProtectedFailsClosedOnMissingOrCorruptCredential`,
  `TestOpenProtectedNativeCredentialStore`,
  `TestProtectedIdentityLockAcrossProcesses`,
  `TestProtectedIdentityRejectsStaleRosterWrites`.
- Ejection and blocklist behavior: `TestConcurrentEjectionAndAutomaticPairingLeaveNodeBlocked`,
  `TestProtectedIdentityPersistsEjectionBlocklist`,
  `TestPairingResponsePersistsEjectionBlocklist`,
  `TestPairingPolicyRejectsBlocklistFromAnotherTrustedPeer`.

## Network and discovery boundaries

- Loopback/plaintext separation and browser-origin checks:
  `TestServeDualSeparatesLoopbackAndPairedTraffic`,
  `TestLoopbackOnlyRejectsRemotePlaintext`,
  `TestLoopbackOnlyValidatesHostAndBrowserOrigin`.
- Discovery HMAC, forgery, and replay rejection:
  `TestAuthenticatedAnnouncementsRejectForgedAndReplayedPackets`,
  `TestAuthenticatedAnnouncementsRejectOlderFreshReplay`,
  `TestAuthenticatedInterfaceAnnouncementsKeepDistinctLocatorsWithoutAcceptingReplays`.
- Dashboard and engine credential redaction:
  `TestDiagnosticsRedactsSecretsAndDoesNotExposeRecentLogMessages`,
  `TestStructuredLoggingOmitsOpaqueURLSecrets`,
  `TestStructuredLoggingRedactsDynamicErrorsAndRoutesFileOnlyRecords`,
  `TestEngineAPIsRedactCredentialsAndPreserveRoundTrip`.

## Executable update trust

- Signed peer manifests and tampering/wrong publisher:
  `TestManifestSignatureRejectsTamperingAndWrongPublisher`,
  `TestDownloadRequiresConfiguredPublisherSignature`.
- Signed central catalogs, secure fetch, artifact digest and reported version:
  `TestReleaseCatalogSignatureCoversAllArtifacts`,
  `TestFetchReleaseCatalogRequiresHTTPSAndTrustedSignature`,
  `TestDownloadCentralArtifactVerifiesDigestAndReportedVersion`,
  `TestCentralArtifactDigestMismatchLeavesNothingStaged`,
  `TestCentralArtifactSignatureFailureNeverDownloads`.
- Rejoin tickets are node-bound, durable, expiring, and single-use:
  `TestRejoinTicketIsNodeBoundDurableAndSingleUse`,
  `TestRejoinTicketExpiresAndCannotBeReused`,
  `TestRejoinEndpointIssuesNodeBoundSingleUseTicketAndAudits`,
  `TestRejoinEndpointRejectsExpiredTicketAndPreservesStrictPolicy`,
  `TestUpgradeRejoinTicketSurvivesRestartAndRestoresTrust`.

## Claims requiring deployment or operator controls

- Constant-time PIN comparison is an implementation property, not reliably
  provable with a deterministic timing unit test. The tests cover PIN
  acceptance/rejection and lockout, not timing resistance.
- Out-of-band fingerprint verification, keeping the signing key offline,
  restricting an external reverse proxy, filesystem/Windows ACL review, and
  coordinating upgrades across old binaries are operator/environment
  procedures. They are documented but are not fully assertable in portable
  unit tests. Existing ACL tests cover file-mode behavior and Windows warning
  selection, not every host's effective ACL.
- Partition-local election, best-effort blocklist propagation, and the absence
  of consensus are explicit limitations, not guarantees to test as successful
  security controls. Authority checks and blocklist paths have focused tests;
  no test can prove every partition schedule or old-version interaction.

No material positive security claim reviewed here had an unexplained code-test
gap that justified adding another test. In particular, route/OpenAPI drift
already has `TestRegisteredHTTPRoutesAreDocumented`, and pairing/update
invariants already have focused tests in their owning packages.
