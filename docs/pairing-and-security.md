# Pairing and security

See the [security claim-to-test map](./security-claim-coverage.md) for existing
automated coverage and claims that rely on operator or deployment controls.

mAIstr0 is local-first. Inference and orchestration run on configured engines
and cluster nodes; a cloud service is not required. Cluster peers authenticate
with self-signed certificates whose SHA-256 fingerprints are pinned during
pairing. Normal HTTP control-plane and RPC-relay traffic requires mutual TLS 1.3 or later and a
currently valid, explicitly trusted peer certificate. The trust roster is
stored with the node identity. By default, private keys are generated in
memory at process startup and are never written to disk. In that default
mode, any previously stored legacy private key is ignored and removed.
An opt-in protected mode instead stores the stable certificate and private key
in the current account's native credential store, with explicit migration.
The identity file retains the node ID, public certificate, and trust
roster; POSIX identity and log files are restricted to mode 0600, including
existing files reopened by the application. On Windows startup checks the
identity file, current log, and retained log archives for
allow entries granted to broad principals. It warns but does not change ACLs.
Review the file and parent-directory Security settings; remove broad grants
such as Everyone, Authenticated Users, Users, Guests, Interactive, Network,
and Anonymous, while retaining the current service/user account and SYSTEM.
For a service installation, preserve its service account instead of assuming
the interactive user is the owner. Apply the same review to custom identity,
data, and log paths. The separate short-lived upgrade rejoin-ticket cache is
restricted to mode 0600 on POSIX and to the current process account and
LocalSystem on Windows.

## Pairing a node

1. The orchestrator's local **Setup > Pairing access** panel displays the
   active one-time PIN below the certificate SHA-256 fingerprint. The
   fingerprint is 64 hexadecimal characters of the complete DER-encoded leaf
   certificate, not the public key alone. Generate a PIN there if none is
   active.
2. With the default policy, a discovered node on a prefix assigned to one of
   the orchestrator's local interfaces can join automatically without the
   fingerprint or PIN. The node resolves advertised hostnames when checking
   its local interface prefixes. The coordinator independently checks the
   actual accepted connection's local and remote addresses against its
   interface prefixes; discovery and DNS alone never authorize membership.
   On that same subnet, a node can instead provide the one-time PIN without
   the fingerprint. The coordinator consumes the PIN to authorize the node,
   but the PIN does not authenticate the coordinator to the node. A malicious
   same-subnet endpoint could obtain the PIN and impersonate the coordinator;
   verify the fingerprint or enable strict mode when that threat matters.
   After restart, a node retries registration in the background. With the
   default ephemeral identity and same-subnet policy, its new certificate can
   be paired automatically without a new-join prompt; strict mode or an
   off-subnet connection still requires the verified fingerprint and PIN. An
   explicit upgrade can instead use the short-lived rejoin ticket described
   below. To start manual pairing, open the join form from the node's
   **Pairing access** panel.
3. For connections outside those prefixes, or whenever strict verification is
   enabled, enter the orchestrator's HTTPS address, out-of-band verified
   fingerprint, and PIN in the node's **Setup** panel. For unattended
   enrollment, provide the PIN and fingerprint through protected node
   configuration.

PINs are six digits, expire after 30 minutes, can be used once, and are
invalidated after 20 failed attempts. Comparisons use a constant-time
comparison. Attempt and outcome logs omit PIN values. The local operator can
view the active PIN or generate a replacement from the Setup panel. A PIN
generated there remains visible across dashboard status refreshes without
exposing it on remote TLS status requests.

For an orchestrator-initiated invitation, the node's local **Setup > Pairing
access** page shows a separate node PIN above its certificate fingerprint.
Enter that PIN on the orchestrator's discovered-node pairing action and accept
the invitation locally on the node. With strict verification disabled and
both actual connections on local interface prefixes, neither fingerprint needs
to be entered. The coordinator certificate observed on the invitation is
pinned for the subsequent connection, but this does not authenticate first
contact: an impersonator on the LAN could capture PINs. Verify both
fingerprints out of band or enable strict mode on untrusted networks. The node
PIN is consumed and replaced when the invitation is received. An unused
node PIN is retained across restarts in the current account's native credential
store, and automatically replaced on expiry. After 20 incorrect attempts it
is locked until expiry. If the credential store is unavailable or locked, the
node PIN is unavailable; there is no plaintext fallback. The legacy
orchestrator-PIN invitation and node-initiated join remain available.
Both peers must support node-PIN invitations; older nodes reject that path.
Older coordinators or nodes that lack the local-confirmation extension still
require local fingerprint confirmation.

Ejecting a node revokes its certificate, invalidates its outstanding rejoin
tickets, and persists its node ID on an enrollment blocklist. The same ID
cannot rejoin automatically, even from the local subnet. To reauthorize it,
use the normal manual pairing flow with a fresh one-use PIN. A verified
coordinator fingerprint is also required off-subnet or in strict mode.
Successful pairing clears the block.

The coordinator shares the blocklist with paired nodes on pairing and during
their normal peer refresh, so a node that has received it can enforce it if
promoted. This is best-effort, not consensus: a partition, failover before
refresh, or an older coordinator can admit an ID whose ejection it has not
received. Older binaries do not enforce or propagate the blocklist and can
discard it when rewriting identity files; upgrade participants together and
do not downgrade identity files without accounting for this loss. The block
is by self-selected node ID, not machine identity: a device can generate a
different ID and join under the ordinary LAN policy.

The **Require the out-of-band fingerprint and one-use PIN** control in
**Pairing access** is a cluster-wide strict-mode setting. The active coordinator
enforces changes immediately and propagates them to joined nodes during their
regular peer refresh. Strict mode defaults to off when no policy is saved;
an explicitly enabled policy remains enabled across restarts. Strict mode
applies to new joins and re-pairs; it does not
revoke or rewrite existing trust. With strict mode off, subnet-based auto-pair
uses the local interface prefix and the discovered orchestrator identity as the
trust boundary. A one-time PIN can also authorize same-subnet first contact
without the fingerprint. First-contact TLS outside that path still requires
the independently verified fingerprint. Existing pins reconnect without
supplying it again. Orchestrator-to-orchestrator pairing is disabled. Remote
pairing status never discloses the active PIN.

Discovery remains unauthenticated by default and can optionally authenticate
announcements with a shared cluster HMAC key (see below). Discovery identifies
candidate addresses only; the server-side interface-prefix check is what
authorizes PIN-less enrollment.

Legacy, strict-mode, and off-subnet invitations require independently verified
destination and coordinator fingerprints. Node-PIN invitations can instead
use same-subnet first contact and local acceptance as described above; the
offered fingerprint is then pinned to the observed invitation certificate, not
independently authenticated. Neither direction follows
redirects or persists an enrollment certificate different from the actual TLS
leaf. Pairing responses are bounded to 1 MiB. Invitations do not bypass PIN
validation.

### Default ephemeral identity migration

Existing identity files retain their stable node ID and trusted peer roster;
legacy private-key fields are ignored and removed on the first successful
startup. Because certificates are regenerated on every process start, peers
must accept the new certificate through the normal pairing policy or the
authorized upgrade rejoin flow. By default, same-subnet auto-pairing is enabled
for new joins and re-pairs; turn on strict mode in the coordinator's
**Pairing access** panel to require the verified fingerprint and a valid PIN
for every new or changed certificate. The global policy is stored in each
node's runtime settings as peers refresh and is used if a node becomes the
coordinator. Existing trust remains unchanged when strict mode is enabled.
Invitation-accept clients can continue to send JSON
`{"fingerprint":"<verified 64-hex SHA-256>"}`; eligible local node-PIN
invitations also accept `{}`. The compatibility status field
`auto_join_available` now reports whether a discovered candidate is on a local
interface prefix and strict mode is disabled. Peer executable updates are now
opt-in with `--allow-peer-updates`; `--no-peer-updates` wins if both flags are
present.

### Protected identity migration

Protected identity is opt-in separately in node and orchestrator JSON. A fresh
identity is created in Windows Credential Manager, macOS Keychain, or Linux
Secret Service for the account running the application. The store must be
available and unlocked, including for services; an unavailable, missing,
corrupt, or expired protected credential fails startup rather than falling
back to an ephemeral key. The controller and child must use the same OS account
and node configuration. The key is bound to the identity's canonical path and
account; moving the file or changing accounts is not a supported migration.
There is currently no automated protected-key rotation or disaster recovery.

For an existing installation:

1. Stop **all** application and controller processes using the identity,
   including older binaries, and back up configuration, identity metadata,
   tasks, memory, and any reusable credentials. Older binaries ignore the
   protection marker and can overwrite it; do not restart them after migration.
2. Locate the existing identity file and its `id`. With a configured
   `memory_path`, the file is `memory_path` plus `.identity`; otherwise it is
   `identity-<sanitized-id>.json` in the user's mAIstr0 configuration directory,
   with characters other than ASCII letters, digits, hyphens, and underscores
   replaced by hyphens. The node and orchestrator use separate identities;
   migrate each applicable file.
3. As the same account that runs the service, run:

   ```text
   maistr0 migrate-identity --identity-path "<existing-file>" --id "<existing-id>" --confirm-stopped
   ```

   The command requires an existing regular file and explicit confirmation.
   A legacy file with a reusable private key retains its certificate; otherwise
   a new certificate is created. Verify the printed public SHA-256 fingerprint
   out of band and re-pair affected peers under the existing pairing policy.
   Rerunning the command can complete an interrupted migration.
4. Set `"protected_identity": true` in the node and orchestrator configuration
   files. Set the orchestrator's `"orchestrator_id"` to its existing ID and
   the node's `"node_id"` to its existing ID. For new installations choose
   stable, distinct IDs. Configure separate node and orchestrator memory paths
   when both roles run together, and restart using the same account.

Protected metadata and cooperating writers use an OS file lock and detect
stale trust-roster updates. A restored older protected roster with the same
certificate is not detected. Do not copy or restore identity metadata without
the corresponding account credential and an operator-controlled recovery plan.
Protected identities do not provide quorum, fence workers, or prevent split
brain; the current partition-local election still applies.

## Upgrade and rejoin

The dashboard's **Upgrade** action accepts either an absolute executable path
on the target node or a currently trusted peer ID. Peer-sourced upgrades remain
opt-in and require `--allow-peer-updates`. The node fences new work, waits for
active work to finish, stages and verifies the replacement, then requests a
rejoin ticket from its current orchestrator over the existing mTLS channel
before the replacement helper stops the process.

Ticket issuance and use are restricted to a previously trusted node on the
orchestrator's connected local subnet while strict pairing verification is
disabled. The ticket is node-ID-bound, single-use, and expires after five
minutes. The orchestrator durably stores only its SHA-256 digest and expiry;
the raw token is returned over mTLS and stored in a separate protected local
cache. After restart, the node presents the ticket together with its freshly
generated certificate over mTLS. The orchestrator consumes the ticket and
updates the node's certificate pin atomically; the cluster's normal roster
refresh propagates the new certificate to other paired nodes.

The running process deliberately does not consume a ticket it has just cached.
It defers rejoin-ticket use until restart, preventing its own registration loop
from racing the replacement helper. If the application child is stopped under
the host service controller, the controller starts it and rechecks that the
orchestrator is still current before forwarding the upgrade request; the node
remains responsible for requesting and presenting the ticket. Lifecycle and
node status updates expose upgrade progress, ticket state, and failure reason
without exposing the token.

An expired, reused, wrong-node, off-subnet, or strict-mode request is rejected.
Strict mode continues to require the out-of-band fingerprint and one-use PIN;
the rejoin ticket does not relax pairing for other nodes or general enrollment.
If the ticket cannot be issued, the upgrade is not applied. The cache contains
only the short-lived ticket, never a long-lived private key, and audit events
record issuance, use, and rejection without logging the token.

The process-level happy path is exercised by
`go test ./internal/integration -run '^TestUpgradeRejoinTwoNodeLocalCluster$' -count=1 -timeout=5m`;
it replaces a running node binary, rejoins the local TLS orchestrator, and
checks the stable node ID, rotated certificate pin, consumed-ticket status,
and new executable version.

## Certificates and pin changes

Fingerprint generation is deterministic for the same certificate, and
fingerprint comparisons are case-insensitive. Each process startup creates a
fresh local key and certificate while preserving the stable node ID and trusted
peer roster. The certificate fingerprint therefore changes on every restart;
peers that pin the previous certificate must accept the new one through the
normal pairing policy or an authorized upgrade rejoin before accepting its
connections.

Structured security audit events record identity lifecycle, PIN
generation/verification/consumption, certificate validation, trust changes and
revocations, and rejected peer authentication. Events include relevant
identity or peer IDs and certificate fingerprints, but never PIN or private-key
values.

Certificate fingerprint comparisons are case-insensitive. Structured security
audit events record identity lifecycle, PIN generation/verification/consumption,
certificate validation, trust changes and revocations, and rejected peer
authentication. Events include relevant identity or peer IDs and certificate
fingerprints, but never PIN or private-key values.

Changing or removing a peer pin closes pooled connections authenticated with
the old pin. If a peer certificate changes unexpectedly, verify the peer out
of band and re-pair it rather than disabling certificate checks. A pin proves
identity, not current leadership; the current election authority is checked
separately for mutating requests.

## Optional LAN discovery authentication

Discovery remains unauthenticated by default for compatibility. To authenticate
LAN announcements, set `discovery_hmac_secret` to the same standard-base64
encoding of a random 32-byte value in every node and orchestrator config.
Generate a value locally with `openssl rand -base64 32`; do not commit it or
include it in support logs. In `auto` or `both` startup, the node and
orchestrator values must match. When configured, listeners reject unsigned,
forged, stale, and replayed announcements. All discovery participants must run
a version configured with the same key; older or keyless announcements are
rejected. This authenticates discovery only; it does not replace
the applicable pairing policy or prevent packet loss, denial of service, or
election splits during a network partition.

The Local Network panel labels the current instance as
**HMAC-SHA256 enabled** or **Unauthenticated (default)**. `GET
/api/security/status` returns only that mode and never the secret.

## Central and manual executable updates

Central updates are disabled unless `--allow-central-updates` is set, and
require an HTTPS release catalog signed by the key configured as
`central_update_publisher_key`. Only the elected orchestrator polls the
configured update service. It applies its own platform release first, then
announces the signed catalog to healthy nodes; each node downloads its own
platform binary directly from that service. Automatic peer polling has been
removed. See [central update configuration](./configuration.md#central-orchestrator-led-executable-updates)
for catalog publishing, platform assets, bootstrap, and replacement behavior.

Explicit peer upgrades remain disabled unless `--allow-peer-updates` is set.
Without a
configured publisher key, the existing paired-peer and SHA-256 checksum path
is retained for compatibility. To require release signatures on a node, set
its `peer_update_publisher_key` to the standard-base64 32-byte Ed25519 public
key for the release publisher. A configured key causes unsigned, invalidly
signed, or tampered manifests to be rejected before staging.

Keep the Ed25519 private key offline. `cmd/updatebundle` creates a `.peer.json`
manifest beside each executable. Create an unencrypted PKCS#8 key on the
publisher machine with `openssl genpkey -algorithm ED25519 -out release-private.pem`,
then sign each published manifest for manual peer upgrades with:

```text
maistr0 sign-release --manifest path/to/maistr0.peer.json --key path/to/release-private.pem
```

The key must be an unencrypted PKCS#8 Ed25519 PEM file. The command updates the
manifest in place and prints the public-key configuration value; distribute
that public value to receiving nodes through protected configuration. The
signature covers the manifest metadata other than the signature itself, whose
SHA-256 and size bind it to the executable. Protect and back up the private
key separately; rotating the configured public key requires signing future
manifests with the matching private key. Every peer that may publish an update must serve a signed sidecar matching its
executable once a receiver key is configured. macOS update manifests support
both `darwin/arm64` and `darwin/amd64`.

## Local dashboard boundary

Plain HTTP is accepted only from loopback clients and only when the Host is
`localhost` or a loopback IP address. Browser requests must be same-origin;
cross-site fetch metadata and mismatched Origin or Referer headers are
rejected. Non-browser local API clients without browser-origin metadata remain
supported.

The dashboard is not an authentication boundary between mutually untrusted
local users. Protect the operating-system account and do not expose the
loopback listener through an unauthenticated reverse proxy. A reverse proxy
must authenticate users and keep cluster mTLS traffic separate; see the
[API reference](./api.md#access-and-trust).

For an authenticated dashboard proxy, disable buffering on the SSE endpoint
so updates arrive promptly. Cluster nodes must continue connecting directly
to the orchestrator's HTTPS/mTLS listener; do not terminate or replace the
client-certificate identity used for cluster traffic. Prometheus on the
orchestrator host can scrape `http://127.0.0.1:7450/metrics`; remote scrapers
must use a trusted client certificate or a separately authenticated,
network-restricted proxy.

Example Nginx dashboard location:

```nginx
location / {
    auth_basic "mAIstr0";
    auth_basic_user_file /etc/nginx/maistr0.htpasswd;
    proxy_pass http://127.0.0.1:7450;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_buffering off;
    proxy_read_timeout 660s;
}
```

## Request limits and prompt-free logging

HTTP servers bound header-read and idle-connection time. JSON request bodies
use route-appropriate limits: 64 KiB for small control records, 1 MiB for
control requests, 8 MiB for node-status reports, and 20 MiB for inference
payloads. Existing stage, synchronization, compatibility, and router-specific
limits remain in effect, with a 256 MiB absolute request-body ceiling.

Default logs and SSE snapshots omit prompts, model outputs, pairing PINs, API
keys, authentication material, and private keys. Pairing errors returned by a
peer are not copied into local errors or logs. CI runs `go vet` and
`govulncheck`.

Public engine URLs omit userinfo, query strings, and fragments; inventory
failures expose a generic health message instead of upstream content. Saving an
unchanged redacted engine endpoint preserves its existing credentials; change
credentials through protected configuration. Managed-process stdout/stderr is
drained with bounded line buffering but logged only as byte/truncation metadata,
not regex-filtered raw output. This intentionally reduces engine log detail.

## External integrations and remaining trust

Managed executables run as the application account, inherit its environment,
and are not sandboxed. Use a dedicated account with a minimal environment and
operator-controlled executable/model allowlists. HTTPS host, archive path,
size, and digest checks restrict downloads but do not independently authenticate
their publishers. A checksum fetched from the same source is not a release
signature. Opt-in central updates require a signed catalog and trust the
configured publisher key and private update service. Signed peer manifests are
optional and only enforced when a trusted peer publisher key is configured;
manual peer upgrades remain disabled unless explicitly enabled. Enabling
central updates trusts its release publisher to execute code, while enabling a
manual peer upgrade trusts the selected paired publisher (see
[configuration](./configuration.md#central-orchestrator-led-executable-updates)).
External inference adapters retain their configured HTTP/TLS transport; cluster
certificate pinning does not secure a separate remote engine HTTP endpoint.
Use HTTPS or an authenticated encrypted network for those connections. Keep
PIN-bearing configuration files private; command-line PINs may also appear in
shell history or process listings.

vLLM distributed data traffic is **not mTLS protected**. Keep it on explicitly
trusted private interfaces, preferably an authenticated encrypted overlay such
as WireGuard; `allow_insecure_shard_network` deliberately bypasses the network
preflight. The GGML peer RPC relay uses mTLS, while its worker-side raw service
is loopback-only. Discovery can still be spoofed in the default unauthenticated
mode or disrupted regardless of HMAC configuration; network partitions can
elect multiple local coordinators. Neither certificate pins nor PINs provide
global consensus or availability against network attackers.

For coordinated vulnerability reporting, see the repository
[security policy](../SECURITY.md).
