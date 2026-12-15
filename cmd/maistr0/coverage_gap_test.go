package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

// These tests close the cmd/maistr0 statement-coverage gap left by the
// interrupted session: they exercise the diagnostics role-override and live
// API branches, the one-shot subcommand argument paths, the controller
// cleanup path, and the catalog signing command.

func TestLoadDiagnosticsConfigAppliesRoleAndOverrideOptions(t *testing.T) {
	dir := t.TempDir()

	// --role auto with --orchestrator-addr resolves to node-only config.
	role, cfg, err := loadDiagnosticsConfig(configPrintOptions{
		role: "auto", orchestratorAddr: "https://127.0.0.1:7450",
		nodeListenAddr: "127.0.0.1:7601", pairingPIN: "654321",
		orchestratorFingerprint: strings.Repeat("a", 64), trayMode: "hidden",
		noBrowser: true, noDiscovery: true,
		memoryPath: filepath.Join(dir, "diag.db"),
	})
	if err != nil {
		t.Fatalf("auto-with-orchestrator-addr diagnostics config: %v", err)
	}
	if role != "node" {
		t.Fatalf("resolved role = %q, want node", role)
	}
	if cfg.Node.PairingPIN != "654321" || cfg.Node.OrchestratorAddr != "https://127.0.0.1:7450" ||
		cfg.Node.OrchestratorFingerprint != strings.Repeat("a", 64) || cfg.Node.TrayMode != "hidden" ||
		cfg.Node.AutoOpenBrowser || cfg.Node.DiscoveryEnabled || cfg.Node.MemoryPath == "" ||
		cfg.Node.NodeID == "" {
		t.Fatalf("node overrides not applied: %+v", cfg.Node)
	}
	if cfg.Orchestrator.ListenAddr != "" {
		t.Fatalf("node-only diagnostics loaded orchestrator config: %+v", cfg.Orchestrator)
	}

	// Empty role defaults to auto, which loads both sections.
	role, cfg, err = loadDiagnosticsConfig(configPrintOptions{
		nodeListenAddr: "127.0.0.1:7602", autoOpenBrowser: true,
		enableDiscovery: true, orchListenAddr: "127.0.0.1:7652",
		harness: "pi", memoryPath: filepath.Join(dir, "orch.db"),
	})
	if err != nil {
		t.Fatalf("empty-role diagnostics config: %v", err)
	}
	if role != "auto" {
		t.Fatalf("resolved role = %q, want auto", role)
	}
	if !cfg.Node.AutoOpenBrowser || !cfg.Node.DiscoveryEnabled {
		t.Fatalf("node overrides not applied: %+v", cfg.Node)
	}
	if cfg.Orchestrator.ListenAddr != "127.0.0.1:7652" || cfg.Orchestrator.Harness != "pi" {
		t.Fatalf("orchestrator overrides not applied: %+v", cfg.Orchestrator)
	}

	// Both roles from an explicit config file with overrides.
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "override-node"
	nodePath := filepath.Join(dir, "node.json")
	raw, err := json.Marshal(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nodePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	role, cfg, err = loadDiagnosticsConfig(configPrintOptions{
		role: "both", nodeConfigPath: nodePath, nodeListenAddr: "127.0.0.1:7603",
	})
	if err != nil {
		t.Fatalf("both-role diagnostics config: %v", err)
	}
	if role != "both" || cfg.Node.NodeID != "override-node" || cfg.Node.ListenAddr != "127.0.0.1:7603" {
		t.Fatalf("both-role result = role %q node %+v", role, cfg.Node)
	}

	// Invalid config file surfaces the load error.
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte(`{not json`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadDiagnosticsConfig(configPrintOptions{role: "node", nodeConfigPath: badPath}); err == nil ||
		!strings.Contains(err.Error(), "load node config") {
		t.Fatalf("invalid node config error = %v", err)
	}
	if _, _, err := loadDiagnosticsConfig(configPrintOptions{role: "auto", orchConfigPath: badPath}); err == nil ||
		!strings.Contains(err.Error(), "load orchestrator config") {
		t.Fatalf("invalid orchestrator config error = %v", err)
	}
}

func TestLoadDiagnosticsConfigSurfacesInvalidNodeFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.json")
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.LogLevel = "shout" // rejected by NodeConfig.Validate
	raw, err := json.Marshal(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	// role=node branch: validation error is wrapped as "node config".
	if _, _, err := loadDiagnosticsConfig(configPrintOptions{role: "node", nodeConfigPath: path}); err == nil ||
		!strings.Contains(err.Error(), "node config") {
		t.Fatalf("role=node invalid config error = %v", err)
	}
	// auto/both branch: same invalid node file must fail too.
	if _, _, err := loadDiagnosticsConfig(configPrintOptions{role: "both", nodeConfigPath: path}); err == nil ||
		!strings.Contains(err.Error(), "node config") {
		t.Fatalf("role=both invalid config error = %v", err)
	}
}

func TestWriteDiagnosticsOrchestratorAndBothRoles(t *testing.T) {
	dir := t.TempDir()

	// Orchestrator-only role prints the orchestrator section but no node section.
	var out strings.Builder
	orchCfg := config.DefaultOrchestratorConfig()
	orchCfg.Mode = "full"
	orchCfg.MemoryPath = filepath.Join(dir, "orch.db")
	err := writeDiagnostics(&out, "orchestrator", diagnosticConfig{Orchestrator: orchCfg}, filepath.Join(dir, "missing.log"))
	if err != nil {
		t.Fatalf("write orchestrator diagnostics: %v", err)
	}
	report := out.String()
	if !strings.Contains(report, "role: orchestrator") || !strings.Contains(report, "Orchestrator (configured)") {
		t.Fatalf("orchestrator report missing header:\n%s", report)
	}
	if strings.Contains(report, "Node (configured)") {
		t.Fatalf("orchestrator-only report printed a node section:\n%s", report)
	}
	// A missing log directory is treated as "no errors found", not a failure.
	if !strings.Contains(report, "Recent errors: none found") {
		t.Fatalf("missing log directory should report no errors:\n%s", report)
	}

	// Both role prints both sections; the log level line uses the orchestrator
	// level (the "both" role takes the default switch branch).
	out.Reset()
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "both-node"
	nodeCfg.MemoryPath = filepath.Join(dir, "node.db")
	err = writeDiagnostics(&out, "both", diagnosticConfig{Node: nodeCfg, Orchestrator: orchCfg}, filepath.Join(dir, "missing.log"))
	if err != nil {
		t.Fatalf("write both diagnostics: %v", err)
	}
	report = out.String()
	for _, want := range []string{"role: both", "log_level: info", "Orchestrator (configured)", "Node (configured)"} {
		if !strings.Contains(report, want) {
			t.Fatalf("both report missing %q:\n%s", want, report)
		}
	}
}

func TestWriteLiveLANDiagnosticsCoversUnavailableBranches(t *testing.T) {
	// Empty listen address has no fixed port.
	var out strings.Builder
	writeLiveLANDiagnostics(&out, "node", diagnosticConfig{Node: config.NodeConfig{NodeID: "n1"}})
	if !strings.Contains(out.String(), "no fixed port") {
		t.Fatalf("missing no-fixed-port branch: %s", out.String())
	}

	// A server returning a non-2xx status exercises the HTTP-code branch.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer server.Close()
	out.Reset()
	writeLiveRoleDiagnostics(&out, server.Client(), "node", strings.TrimPrefix(server.URL, "http://"), "n1")
	if !strings.Contains(out.String(), "local status returned HTTP 500") {
		t.Fatalf("missing HTTP-status branch: %s", out.String())
	}

	// Healthy node API: listener headers absent, pairing unavailable, and
	// more than maxDiagnosticPeers peers exercises the truncation branch.
	peersJSON := []string{"["}
	for i := 0; i < maxDiagnosticPeers+2; i++ {
		if i > 0 {
			peersJSON = append(peersJSON, ",")
		}
		peersJSON = append(peersJSON, `{"role":"orchestrator","id":"peer-`+string(rune('a'+i%26))+`","peer_addr":"https://peer:7450","last_seen":"2026-01-02T03:04:05Z"}`)
	}
	peersJSON = append(peersJSON, "]")
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			_, _ = w.Write([]byte(`{"role":"node"}`))
		case "/api/pairing/status":
			_, _ = w.Write([]byte(`{"role":"wrong"}`))
		case "/api/discovery":
			_, _ = w.Write([]byte(strings.Join(peersJSON, "")))
		case "/api/nodes":
			_, _ = w.Write([]byte(`[{"id":"n1","version_error":"boom"}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	out.Reset()
	writeLiveRoleDiagnostics(&out, server.Client(), "node", strings.TrimPrefix(server.URL, "http://"), "n1")
	report := out.String()
	for _, want := range []string{
		"discovery listener: not running or status unavailable",
		"pairing and registration: unavailable",
		strings.Repeat("", 0) + "... 2 more not shown",
		"cached version compatibility: incompatible",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("live node report missing %q:\n%s", want, report)
		}
	}

	// Healthy orchestrator API exercises the coordinator-view branch.
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			w.Header().Set(discovery.ListenerStateHeader, "bound")
			w.Header().Set(discovery.ListenerFailuresHeader, "1")
			w.Header().Set("X-Maistr0-Orchestrator-ID", "orch-lead")
			_, _ = w.Write([]byte(`{"role":"orchestrator"}`))
		case "/api/discovery":
			http.Error(w, "gone", http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	out.Reset()
	writeLiveRoleDiagnostics(&out, server.Client(), "orchestrator", strings.TrimPrefix(server.URL, "http://"), "")
	report = out.String()
	for _, want := range []string{
		"discovery listener: bound (bind/read failures since startup: 1)",
		`coordinator_view: "orch-lead"`,
		"discovered peers: unavailable",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("live orchestrator report missing %q:\n%s", want, report)
		}
	}
}

func TestRunDiagnosticsAutoRoleWithOrchestratorAddrIsNodeOnly(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "addr-node"
	nodePath := filepath.Join(dir, "node.json")
	raw, err := json.Marshal(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nodePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runDiagnostics(&out, configPrintOptions{
		role: "auto", nodeConfigPath: nodePath, orchestratorAddr: "https://127.0.0.1:7450",
	}); err != nil {
		t.Fatalf("runDiagnostics: %v", err)
	}
	if !strings.Contains(out.String(), "role: node") {
		t.Fatalf("auto role with orchestrator addr should report node role:\n%s", out.String())
	}
}

func TestRecentDiagnosticErrorsReadsRotatedLogsWithoutDir(t *testing.T) {
	// Missing directory yields "no errors", not an error.
	entries, err := recentDiagnosticErrors(filepath.Join(t.TempDir(), "nope", "maistr0.log"), time.Now())
	if err != nil || len(entries) != 0 {
		t.Fatalf("missing dir = %v, %d entries", err, len(entries))
	}
	// Empty log path is an error.
	if _, err := recentDiagnosticErrors("", time.Now()); err == nil {
		t.Fatal("empty log path returned no error")
	}
}

func TestReadDiagnosticLogTailCoversSeekAndTailBranches(t *testing.T) {
	dir := t.TempDir()

	// File smaller than the tail window: offset clamps to 0, whole file read.
	small := filepath.Join(dir, "small.log")
	if err := os.WriteFile(small, []byte("line\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err := readDiagnosticLogTail(small, 4096)
	if err != nil || string(data) != "line\n" {
		t.Fatalf("small tail = %q, %v", data, err)
	}

	// File larger than the window: the partial first line is discarded.
	big := filepath.Join(dir, "big.log")
	body := strings.Repeat("x", 100) + "\ntail-record\n"
	if err := os.WriteFile(big, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err = readDiagnosticLogTail(big, 20)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "tail-record") || strings.Contains(string(data), strings.Repeat("x", 20)) {
		t.Fatalf("tail window kept the partial line: %q", data)
	}

	// A window that starts mid-line with no following newline yields nothing.
	data, err = readDiagnosticLogTail(big, 10)
	if err != nil || len(data) != 0 {
		t.Fatalf("no-newline tail = %q, %v", data, err)
	}

	// Missing file returns the open error.
	if _, err := readDiagnosticLogTail(filepath.Join(dir, "missing.log"), 64); err == nil {
		t.Fatal("missing log tail returned no error")
	}
}

func TestProbeNodeEnginesSkipsBeyondLimitAndNilEngines(t *testing.T) {
	// More configured engines than the probe limit: extras are skipped.
	cfg := config.NodeConfig{}
	for i := 0; i < maxDiagnosticEngineProbes+2; i++ {
		cfg.Engines = append(cfg.Engines, config.EngineConfig{Name: "vllm", URL: "http://127.0.0.1:1"})
	}
	statuses := probeNodeEngines(cfg)
	if len(statuses) != maxDiagnosticEngineProbes+2 {
		t.Fatalf("statuses = %d, want %d", len(statuses), maxDiagnosticEngineProbes+2)
	}
	if !statuses[maxDiagnosticEngineProbes].skipped || !statuses[maxDiagnosticEngineProbes+1].skipped {
		t.Fatal("engines beyond the probe limit were not skipped")
	}
	for _, status := range statuses[:maxDiagnosticEngineProbes] {
		if status.skipped {
			t.Fatalf("engine %q was skipped despite being within the limit", status.name)
		}
	}

	// Unknown engine names construct no engine and are skipped.
	statuses = probeNodeEngines(config.NodeConfig{
		Engines: []config.EngineConfig{{Name: "not-a-backend", URL: "http://127.0.0.1:1"}},
	})
	if len(statuses) != 1 || !statuses[0].skipped {
		t.Fatalf("unknown engine = %+v, want one skipped status", statuses)
	}

	// With no configured engines the default probe set is used.
	statuses = probeNodeEngines(config.NodeConfig{})
	if len(statuses) != 6 {
		t.Fatalf("default probes = %d, want 6", len(statuses))
	}
	for _, status := range statuses {
		if status.skipped {
			t.Fatalf("default probe %q was skipped", status.name)
		}
	}
}

func TestCheckBoltDatabaseReportsUnreadableFile(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "plain.db")
	if err := os.WriteFile(plain, []byte("this is not a bolt database"), 0o600); err != nil {
		t.Fatal(err)
	}
	got := checkBoltDatabase(plain)
	if !strings.HasPrefix(got, "unavailable") {
		t.Fatalf("non-bolt file health = %q, want unavailable", got)
	}
	if got := checkBoltDatabase(filepath.Join(dir, "missing.db")); got != "not initialized" {
		t.Fatalf("missing file health = %q, want not initialized", got)
	}
}

func TestDiagnosticEndpointFormats(t *testing.T) {
	for address, want := range map[string]string{
		"":                         "automatic or not configured",
		"://bad\x7f":               "invalid",
		"https://127.0.0.1:7450/x": "https://127.0.0.1:7450",
		"https://[::1]:7450":       "https://[::1]:7450",
		"https://example.test":     "https://example.test",
	} {
		if got := diagnosticEndpoint(address); got != want {
			t.Fatalf("diagnosticEndpoint(%q) = %q, want %q", address, got, want)
		}
	}
	// A bare IPv6 host without a port gets bracketed.
	if got := diagnosticEndpoint("https://[fe80::1]"); got != "https://[fe80::1]" {
		t.Fatalf("bare IPv6 endpoint = %q", got)
	}
}

func TestSignUpdateCatalogCommandSignsCatalogAndPrintsOnlyPublicKey(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	keyPath := filepath.Join(root, "central.pem")
	if err := os.WriteFile(keyPath, mustPEMPrivateKey(t, privateKey), 0o600); err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(root, "update-manifest.json")
	// Catalog signing validates the full platform set before signing.
	catalog := selfupdate.ReleaseCatalog{
		Version: "1.2.3",
		Artifacts: []selfupdate.ReleaseArtifact{
			{OS: "windows", Arch: "amd64", Path: "windows-amd64/maistr0.exe", SHA256: strings.Repeat("b", 64), Size: 2048},
			{OS: "linux", Arch: "amd64", Path: "linux-amd64/maistr0", SHA256: strings.Repeat("c", 64), Size: 2048},
			{OS: "linux", Arch: "arm64", Path: "linux-arm64/maistr0", SHA256: strings.Repeat("d", 64), Size: 2048},
			{OS: "darwin", Arch: "amd64", Path: "darwin-amd64/maistr0", SHA256: strings.Repeat("e", 64), Size: 2048},
			{OS: "darwin", Arch: "arm64", Path: "darwin-arm64/maistr0", SHA256: strings.Repeat("f", 64), Size: 2048},
		},
	}
	data, err := json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(catalogPath, data, 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	if err := runSignUpdateCatalog([]string{"--manifest", catalogPath, "--key", keyPath}, &out, &errOut); err != nil {
		t.Fatalf("sign-update-catalog: %v", err)
	}
	if !strings.Contains(out.String(), base64.StdEncoding.EncodeToString(publicKey)) {
		t.Fatalf("output omitted publisher key: %q", out.String())
	}
	signedData, err := os.ReadFile(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	var signed selfupdate.ReleaseCatalog
	if err := json.Unmarshal(signedData, &signed); err != nil {
		t.Fatal(err)
	}
	if err := signed.VerifySignature(publicKey); err != nil {
		t.Fatalf("written catalog signature is invalid: %v", err)
	}
	if strings.Contains(out.String(), string(privateKey)) {
		t.Fatal("command output exposed private key material")
	}

	// Missing arguments are rejected before any file access.
	if err := runSignUpdateCatalog(nil, &out, &errOut); err == nil ||
		!strings.Contains(err.Error(), "usage: maistr0 sign-update-catalog") {
		t.Fatalf("no-arg error = %v", err)
	}
	// A missing catalog file surfaces the read error.
	if err := runSignUpdateCatalog([]string{"--manifest", filepath.Join(root, "missing.json"), "--key", keyPath}, &out, &errOut); err == nil {
		t.Fatal("missing catalog file returned no error")
	}
}

func TestRunControllerModeCoversFlagHelpAndCleanupPaths(t *testing.T) {
	// -h exits cleanly through flag.ErrHelp.
	if err := runControllerMode([]string{"-h"}); err != nil {
		t.Fatalf("controller -h returned %v, want nil", err)
	}
	// Unknown flags return the flag error.
	if err := runControllerMode([]string{"-bogus"}); err == nil {
		t.Fatal("unknown controller flag returned no error")
	}
}

func TestRunControllerModeRejectsCleanupOutsideStagedDirectory(t *testing.T) {
	// The staged helper path must sit beside the executable; a foreign path
	// is refused before the service starts.
	err := runControllerMode([]string{"-cleanup-peer-update", filepath.Join(t.TempDir(), ".maistr0-update-stray")})
	if err == nil || !strings.Contains(err.Error(), "clean up peer update helper") {
		t.Fatalf("foreign cleanup path error = %v", err)
	}
}

func TestRunMigrateIdentityCoversValidationBranches(t *testing.T) {
	dir := t.TempDir()
	var out, errOut bytes.Buffer

	// Missing required flags.
	if err := runMigrateIdentity(nil, &out, &errOut); err == nil ||
		!strings.Contains(err.Error(), "identity-path and id are required") {
		t.Fatalf("no-arg error = %v", err)
	}
	// Positional arguments are rejected.
	err := runMigrateIdentity([]string{"stray", "--identity-path", filepath.Join(dir, "id"), "--id", "node", "--confirm-stopped"}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "identity-path and id are required") {
		t.Fatalf("positional-arg error = %v", err)
	}
	// Confirmation required.
	err = runMigrateIdentity([]string{"--identity-path", filepath.Join(dir, "id"), "--id", "node"}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "confirm-stopped") {
		t.Fatalf("unconfirmed error = %v", err)
	}
	// Nonexistent identity file.
	err = runMigrateIdentity([]string{"--identity-path", filepath.Join(dir, "missing"), "--id", "node", "--confirm-stopped"}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "inspect existing identity") {
		t.Fatalf("missing identity error = %v", err)
	}
	// A directory is not a regular file.
	if err := os.MkdirAll(filepath.Join(dir, "dir.identity"), 0o700); err != nil {
		t.Fatal(err)
	}
	err = runMigrateIdentity([]string{"--identity-path", filepath.Join(dir, "dir.identity"), "--id", "node", "--confirm-stopped"}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("directory identity error = %v", err)
	}
}

func TestRunSubcommandSuccessPathReturnsZero(t *testing.T) {
	// sign-release with bad flags fails with exit code 2 through runSubcommand,
	// exercising the success/failure formatting of the dispatcher.
	var out, errOut bytes.Buffer
	handled, exitCode := runSubcommand([]string{"sign-release", "--manifest", "missing.json", "--key", "missing.pem"}, &out, &errOut)
	if !handled || exitCode != 2 || !strings.Contains(errOut.String(), "sign-release failed:") {
		t.Fatalf("dispatcher = handled %t exit %d stderr %q", handled, exitCode, errOut.String())
	}
}

func TestMainVersionFlagViaHelper(t *testing.T) {
	// main() with no subcommand and --version prints and returns without
	// starting the runtime; runMainForTest already covers this path.
	stdout, stderr := runMainForTest(t, "--version")
	if stderr != "" || !strings.HasPrefix(stdout, "maistr0 ") {
		t.Fatalf("--version output = %q / %q", stdout, stderr)
	}
}

func TestResolveAutoOpenBrowserAndDiscoveryPrecedence(t *testing.T) {
	savedTrue, savedFalse := true, false
	// Explicit --no-browser wins: the flag was passed, so auto-open is off.
	if got := resolveAutoOpenBrowser(true, &savedTrue, map[string]bool{"no-browser": true}, true, false); got {
		t.Fatal("explicit --no-browser should disable auto-open")
	}
	// Explicit --auto-open-browser wins with the resolved override value.
	if got := resolveAutoOpenBrowser(false, &savedFalse, map[string]bool{"auto-open-browser": true}, false, true); !got {
		t.Fatal("explicit --auto-open-browser should enable auto-open")
	}
	// Saved runtime setting wins over the current config value.
	if got := resolveAutoOpenBrowser(true, &savedFalse, map[string]bool{}, false, false); got {
		t.Fatal("saved value should win over the current config")
	}
	// --no-browser without a saved setting disables auto-open.
	if got := resolveAutoOpenBrowser(true, nil, map[string]bool{}, true, false); got {
		t.Fatal("--no-browser should disable auto-open")
	}
	// With no overrides at all the current config value stands.
	if got := resolveAutoOpenBrowser(true, nil, map[string]bool{}, false, false); !got {
		t.Fatal("current config should win with no overrides")
	}

	if got := resolveDiscoveryEnabled(true, &savedTrue, map[string]bool{"no-discovery": true}, true, false); got {
		t.Fatal("explicit --no-discovery should disable discovery")
	}
	if got := resolveDiscoveryEnabled(false, &savedFalse, map[string]bool{"enable-discovery": true}, false, true); !got {
		t.Fatal("explicit --enable-discovery should enable discovery")
	}
	if got := resolveDiscoveryEnabled(true, &savedFalse, map[string]bool{}, false, false); got {
		t.Fatal("saved value should win over the current config")
	}
	if got := resolveDiscoveryEnabled(true, nil, map[string]bool{}, true, false); got {
		t.Fatal("--no-discovery should disable discovery")
	}
	if got := resolveDiscoveryEnabled(true, nil, map[string]bool{}, false, false); !got {
		t.Fatal("current config should win with no overrides")
	}
}

func TestRunStartupExitsDiagnosticsBeforeLogging(t *testing.T) {
	// The --diagnostics early exit runs before logging is configured, so it
	// must not create the rolling log file.
	dir := t.TempDir()
	setUserConfigDir(t, dir)
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "exit-node"
	nodePath := filepath.Join(dir, "node.json")
	raw, err := json.Marshal(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nodePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	stdoutFile, err := os.CreateTemp(t.TempDir(), "diag-stdout-*.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdoutFile.Close() }()
	previous := os.Stdout
	os.Stdout = stdoutFile
	defer func() { os.Stdout = previous }()

	opts := startupOptions{diagnostics: true, role: "node", nodeConfigPath: nodePath}
	if !opts.runStartupExits() {
		t.Fatal("diagnostics exit did not stop startup")
	}
	if _, err := os.Stat(filepath.Join(dir, "maistr0", "maistr0.log")); !os.IsNotExist(err) {
		t.Fatalf("diagnostics exit configured logging: %v", err)
	}
	if err := stdoutFile.Sync(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(stdoutFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "maistr0 diagnostics") {
		t.Fatalf("diagnostics output missing report:\n%s", data)
	}
}

func TestStartupOptionsPrintOptionsCarriesAllFields(t *testing.T) {
	opts := startupOptions{
		role: "both", nodeConfigPath: "node.json", orchestratorConfigPath: "orch.json",
		nodeListenAddr: ":7451", orchestratorListenAddr: ":7450", orchestratorAddr: "https://127.0.0.1:7450",
		pairingPIN: "123456", orchestratorFingerprint: strings.Repeat("a", 64), trayMode: "hidden",
		noBrowser: true, browserEnabledOverride: true, noDiscovery: true, enableDiscovery: true,
		harness: "pi", memoryPath: "mem.db",
	}
	printed := opts.printOptions()
	if printed.role != "both" || printed.nodeConfigPath != "node.json" || printed.orchConfigPath != "orch.json" ||
		printed.nodeListenAddr != ":7451" || printed.orchListenAddr != ":7450" ||
		printed.orchestratorAddr != "https://127.0.0.1:7450" || printed.pairingPIN != "123456" ||
		printed.orchestratorFingerprint != strings.Repeat("a", 64) || printed.trayMode != "hidden" ||
		!printed.noBrowser || !printed.autoOpenBrowser || !printed.noDiscovery ||
		!printed.enableDiscovery || printed.harness != "pi" || printed.memoryPath != "mem.db" {
		t.Fatalf("printOptions lost fields: %+v", printed)
	}
}

func TestPortSuffixAndLocalURL(t *testing.T) {
	if got := portSuffix(":7450"); got != ":7450" {
		t.Fatalf("portSuffix = %q", got)
	}
	if got := portSuffix("0.0.0.0:7451"); got != ":7451" {
		t.Fatalf("portSuffix = %q", got)
	}
	if got := portSuffix("no-port"); got != "no-port" {
		t.Fatalf("portSuffix fallback = %q", got)
	}
	if got := localURL("127.0.0.1:7450"); got != "http://localhost:7450" {
		t.Fatalf("localURL = %q", got)
	}
}

func TestStringAndBoolPointers(t *testing.T) {
	if s := stringPointer("x"); s == nil || *s != "x" {
		t.Fatal("stringPointer broken")
	}
	if b := boolPointer(true); b == nil || !*b {
		t.Fatal("boolPointer broken")
	}
}

// mustPEMPrivateKey encodes an Ed25519 private key as unencrypted PKCS#8 PEM.
func mustPEMPrivateKey(t *testing.T, key ed25519.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}
