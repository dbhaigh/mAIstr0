# mAIstr0

mAIstr0 is a local-first Go application for planning and routing LLM work
across trusted LAN machines. It includes a web dashboard, worker nodes,
interactive agents, and synchronized cluster memory; a cloud service is not
required.

Current version: **0.1.1.28**. See the [changelog](./changelog.md#01128-2026-12-19)
and the [documentation index](./docs/README.md).

Task workflows select models from local-addressed engines or managed local
shards; locally downloaded models remain eligible. This is not an egress
firewall: a local engine or proxy can still forward requests to a paid cloud
service. Other inference APIs and optional agent harnesses are not restricted
by this task policy. See [model engine configuration](./docs/configuration.md#model-engines).

## Quick start

Download the package for your platform from
[GitHub Releases](https://github.com/dbhaigh/mAIstr0/releases).
Linux builds support amd64 and arm64, with an additional Ubuntu amd64 archive
for rapid iterations. Windows amd64 has a ZIP and a self-extracting `.exe`.
macOS has a menu-bar app ZIP and a command-line archive for each of Apple
Silicon and Intel. Verify the download against `checksums.txt` (Windows and
Linux) or `checksums-darwin.txt` (macOS) before extracting it. The macOS
app is unsigned and unnotarized; Gatekeeper may block the first
launch. Only approve the app if you trust the download. See the
[macOS installation guide](./docs/node-service-controller.md#macos-launchagent)
for first-launch approval and the optional background service.

From the extracted command-line package, check the version and start automatic
election. If no active orchestrator is
visible on the LAN, this instance becomes the orchestrator and starts its
local worker; otherwise it joins the visible orchestrator as a node.

PowerShell:

```powershell
.\maistr0.exe --version
.\maistr0.exe --role auto
```

bash:

```sh
./maistr0 --version
./maistr0 --role auto
```

To start a node on another machine, use the orchestrator's HTTPS address and
the orchestrator certificate fingerprint that you verified out of band when
the connection is off-subnet or strict pairing verification is enabled:

PowerShell:

```powershell
.\maistr0.exe --role node `
  --orchestrator-addr https://192.168.1.10:7450 `
  --orchestrator-fingerprint "PASTE_VERIFIED_SHA256_FINGERPRINT"
```

bash:

```sh
./maistr0 --role node \
  --orchestrator-addr https://192.168.1.10:7450 \
  --orchestrator-fingerprint "PASTE_VERIFIED_SHA256_FINGERPRINT"
```

When both machines share a connected local interface prefix, a node can join
automatically if the coordinator's **Pairing access** panel has strict
verification disabled. On that subnet, you can also pair with the one-time PIN
without entering the fingerprint. For other connections, pair in the **Setup**
panels using the one-time PIN and independently verified certificate fingerprint.
Find the PIN below the certificate fingerprint in the orchestrator's local
**Setup > Pairing access** panel.
For an invitation initiated from the orchestrator, use the separate node PIN
shown above the fingerprint on the node's local **Setup > Pairing access**
panel and confirm the invitation on the node. With strict verification off
and both connections on the same subnet, no fingerprint entry is needed.
This trusts the local network for first contact: an impersonator on the LAN
could capture a PIN. Verify fingerprints or enable strict mode on untrusted LANs.
Enable strict verification in **Pairing access** to require both checks for
every new join or re-pair. Discovery by itself never establishes trust. For
unattended enrollment, provide the PIN securely with `--pairing-pin`; do not
store or reuse it.

Default ports (configurable):

- Orchestrator API/dashboard listener: TCP `7450`
- Node API/dashboard listener: TCP `7451`
- Host service controller (paired mutual TLS): TCP `7453`
- LAN discovery: UDP `7999`
- Optional managed llama.cpp RPC relay: TCP `7452`; do not expose the raw RPC
  backend

The dashboard opens automatically by default; the orchestrator dashboard is
available locally at `http://127.0.0.1:7450`. Use `--no-browser` to suppress
browser launch, `--print-config` to inspect redacted normalized settings, and
`--diagnostics` for a prompt-free local health summary.

Persistent runtime options, including `--allow-peer-updates`, can be edited in
the dashboard and take effect after restart. Install the companion controller
service to manage stopped nodes from the dashboard; see
[node service controller](./docs/node-service-controller.md).

## Security essentials

- Pair only machines you trust. For off-subnet or strict-mode first contact,
  verify the orchestrator's 64-hex-character SHA-256 certificate fingerprint
  through an authenticated out-of-band channel and supply it with the one-time
  PIN. On the same subnet with strict mode disabled, the one-time PIN alone is
  sufficient.
- By default, private keys stay in memory and a fresh certificate is created
  at each process start. Peers must establish trust in the new certificate
  through the pairing policy or upgrade rejoin flow. Protected identity mode
  can instead keep a stable key in the native credential store.
- Discovery and election do not authenticate peers or provide partition-safe
  consensus. Mutating cluster requests still require current authority and
  authenticated trust.
- Ejection blocks automatic readmission of the same node ID and propagates
  best-effort to paired nodes. It does not prevent a device from joining with
  a different ID or guarantee revocation across partitions or older versions.
- Keep the dashboard on loopback; do not expose it through an unauthenticated
  proxy or public tunnel. Keep certificates, PINs, API credentials, and model
  data private.
- Central executable updates are disabled by default. When explicitly enabled,
  the elected orchestrator applies a signed release from the configured HTTPS
  service before announcing it to nodes; each node downloads its own platform
  binary. Automatic peer polling is removed; manual peer upgrades remain
  separately opt-in and grant the selected paired publisher code-execution
  authority. See [update configuration](./docs/configuration.md#central-orchestrator-led-executable-updates).
- Shard data planes have separate trust requirements; follow the
  [network guidance](./docs/engines.md#distributed-shard-network-security)
  before enabling distributed engines.

See [pairing and security](./docs/pairing-and-security.md) before enrolling
nodes. Its
[claim-to-test map](./docs/security-claim-coverage.md) links material security
statements to the existing automated coverage.

## Development

Run from the repository root:

```sh
go build ./...
go vet ./...
go test ./...
node --test web/app_test.js
```

Run `go test -race ./...` on Linux where the race detector and its compiler
prerequisites are available. See the [development guide](./docs/development.md)
for platform-specific helpers, integration tests, contracts, benchmarks, and
release checks.

## Documentation

Start with the [documentation index](./docs/README.md). Key references:

- [API](./docs/api.md)
- [Dashboard](./docs/dashboard.md)
- [Configuration](./docs/configuration.md)
- [Engines and deployment support](./docs/engines.md)
- [Harness integration qualification](./docs/harness-qualification.md)
- [Memory and task synchronization](./docs/sync.md)
- [Pairing and security](./docs/pairing-and-security.md)
- [Architecture](./docs/architecture.md)
- [Development](./docs/development.md)
- [OpenAPI, schemas, and porting guide](./contracts/PORTING.md)
- [Contributing](./CONTRIBUTING.md), [security reporting](./SECURITY.md), and
  [license](./LICENSE)
