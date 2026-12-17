package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/logging"
	bolterrors "go.etcd.io/bbolt/errors"
)

// setUserConfigDir redirects os.UserConfigDir for the duration of one test.
// Windows resolves it through APPDATA; Unix falls back to HOME/XDG_CONFIG_HOME.
func setUserConfigDir(t *testing.T, dir string) {
	t.Helper()
	t.Setenv("APPDATA", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("HOME", dir)
}

func TestApplicationLogPathUsesConfiguredConfigDir(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)

	path, err := applicationLogPath()
	if err != nil {
		t.Fatalf("applicationLogPath: %v", err)
	}
	configDir, err := os.UserConfigDir()
	if err != nil {
		t.Fatalf("os.UserConfigDir: %v", err)
	}
	want := filepath.Join(configDir, "maistr0", "maistr0.log")
	if path != want {
		t.Fatalf("applicationLogPath = %q, want %q", path, want)
	}
}

func TestConfigureLoggingCreatesAndUsesDailyFile(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)

	file, path, err := configureLogging()
	if err != nil {
		t.Fatalf("configureLogging: %v", err)
	}
	// Close before the temp directory is removed, then point the process-wide
	// logger at a discard sink so later tests do not write into the closed
	// DailyFile or the real user config directory.
	t.Cleanup(func() {
		_ = file.Close()
		logging.ConfigureSlog(os.Stderr, io.Discard)
	})

	configDir, err := os.UserConfigDir()
	if err != nil {
		t.Fatalf("os.UserConfigDir: %v", err)
	}
	want := filepath.Join(configDir, "maistr0", "maistr0.log")
	if path != want {
		t.Fatalf("configureLogging path = %q, want %q", path, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat log file: %v", err)
	}
	if info.Size() == 0 {
		t.Fatalf("configureLogging wrote no startup log line to %s", path)
	}
}

func TestLoadOrchestratorConfigAppliesOverrides(t *testing.T) {
	cfg := loadOrchestratorConfig("", "127.0.0.1:7450", true)
	if cfg.ListenAddr != "127.0.0.1:7450" {
		t.Fatalf("listen override = %q", cfg.ListenAddr)
	}
	if cfg.DiscoveryEnabled {
		t.Fatal("--no-discovery did not disable discovery")
	}

	path := filepath.Join(t.TempDir(), "orchestrator.json")
	content := `{"listen_addr": ":7459", "discovery_enabled": true, "harness": "codexcli"}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg = loadOrchestratorConfig(path, "", false)
	if cfg.ListenAddr != ":7459" || !cfg.DiscoveryEnabled || cfg.Harness != "codexcli" {
		t.Fatalf("file-loaded config = %+v", cfg)
	}

	cfg = loadOrchestratorConfig(path, "127.0.0.1:7460", true)
	if cfg.ListenAddr != "127.0.0.1:7460" || cfg.DiscoveryEnabled {
		t.Fatalf("override config = %+v", cfg)
	}
}

func TestLoadNodeConfigAppliesOverrides(t *testing.T) {
	cfg := loadNodeConfig("", "", "", false)
	if cfg.ListenAddr == "" || !cfg.DiscoveryEnabled {
		t.Fatalf("default node config = %+v", cfg)
	}

	path := filepath.Join(t.TempDir(), "node.json")
	content := `{"listen_addr": ":7560", "orchestrator_addr": "https://127.0.0.1:7450", "discovery_enabled": true}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg = loadNodeConfig(path, "", "", false)
	if cfg.ListenAddr != ":7560" || cfg.OrchestratorAddr != "https://127.0.0.1:7450" || !cfg.DiscoveryEnabled {
		t.Fatalf("file-loaded node config = %+v", cfg)
	}

	cfg = loadNodeConfig(path, "127.0.0.1:7561", "https://127.0.0.1:7459", true)
	if cfg.ListenAddr != "127.0.0.1:7561" || cfg.OrchestratorAddr != "https://127.0.0.1:7459" || cfg.DiscoveryEnabled {
		t.Fatalf("override node config = %+v", cfg)
	}
}

func TestPrintConfigValidationErrorsFlattensJoinedViolations(t *testing.T) {
	joined := errors.Join(
		errors.New("listen_addr: invalid"),
		errors.Join(errors.New("nested"), errors.New("leaf")),
	)

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = writer
	func() {
		defer func() { os.Stderr = previous }()
		printConfigValidationErrors(joined)
	}()
	if err := writer.Close(); err != nil {
		t.Fatalf("close pipe: %v", err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read pipe: %v", err)
	}
	out := string(data)
	for _, want := range []string{"listen_addr: invalid", "nested", "leaf", "configuration error:"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q missing %q", out, want)
		}
	}
	if strings.Count(out, "configuration error:") != 3 {
		t.Fatalf("expected three violation lines, got %q", out)
	}
}

func TestSafeHealthErrorClassifiesKnownFailures(t *testing.T) {
	if got := safeHealthError(bolterrors.ErrTimeout); got != "busy" {
		t.Fatalf("timeout = %q, want busy", got)
	}
	if got := safeHealthError(fmt.Errorf("wrapped: %w", os.ErrPermission)); got != "permission denied" {
		t.Fatalf("permission = %q, want permission denied", got)
	}
	if got := safeHealthError(errors.New("other")); got != "*errors.errorString" {
		t.Fatalf("generic = %q, want the error type name", got)
	}
}

func TestWarnSensitiveFileACLsAcceptsLogsAndNonLogs(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "maistr0.log")
	if err := os.WriteFile(logPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, "maistr0-2026-12-01-120000.000000000.log")
	if err := os.WriteFile(archive, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Passing the same log twice covers the dedupe branch and the rotation
	// glob; the non-log path covers the extension filter. HasBroadACL only
	// inspects and must not panic on private temp files.
	warnSensitiveFileACLs(logPath, logPath, filepath.Join(dir, "ignored.txt"))
}

// exitConfigValidation terminates the process, so it is exercised through a
// subprocess, mirroring the protected-identity startup test pattern.
const exitValidationHelper = "MAISTR0_TEST_EXIT_CONFIG_VALIDATION"

func TestExitConfigValidationPrintsAndExits(t *testing.T) {
	if os.Getenv(exitValidationHelper) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestExitConfigValidationPrintsAndExits$")
		cmd.Env = append(os.Environ(), exitValidationHelper+"=1")
		output, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("helper exit error = %v (output: %s)", err, output)
		}
		if code := exitErr.ExitCode(); code != 2 {
			t.Fatalf("exit code = %d, want 2 (output: %s)", code, output)
		}
		if !strings.Contains(string(output), "configuration error: bad listen_addr") ||
			!strings.Contains(string(output), "configuration error: bad log_level") {
			t.Fatalf("helper output missing violation lines: %s", output)
		}
		return
	}

	exitConfigValidation(errors.Join(errors.New("bad listen_addr"), errors.New("bad log_level")))
}

func writeNodeConfigFile(t *testing.T, dir string, cfg config.NodeConfig) string {
	t.Helper()
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal node config: %v", err)
	}
	path := filepath.Join(dir, "node.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write node config: %v", err)
	}
	return path
}

func TestRunDiagnosticsWritesNodeReport(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)

	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "diagnostics-test-node"
	nodeCfg.AdvertiseAddr = "https://127.0.0.1:7451"
	nodeCfg.MemoryPath = filepath.Join(dir, "node.db")
	configPath := writeNodeConfigFile(t, dir, nodeCfg)

	var out bytes.Buffer
	if err := runDiagnostics(&out, configPrintOptions{role: "node", nodeConfigPath: configPath}); err != nil {
		t.Fatalf("runDiagnostics: %v", err)
	}
	report := out.String()
	for _, want := range []string{
		"maistr0 diagnostics",
		"role: node",
		"diagnostics-test-node",
		"Live node (local API)",
		"not initialized",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("report missing %q:\n%s", want, report)
		}
	}
}

func TestRunDiagnosticsAutoRoleIncludesBothSections(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)

	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "auto-node"
	nodeCfg.MemoryPath = filepath.Join(dir, "node.db")
	nodePath := writeNodeConfigFile(t, dir, nodeCfg)

	orchCfg := config.DefaultOrchestratorConfig()
	orchCfg.Mode = config.OrchestratorModeMinimal
	orchCfg.MemoryPath = filepath.Join(dir, "orch.db")
	data, err := json.Marshal(orchCfg)
	if err != nil {
		t.Fatalf("marshal orchestrator config: %v", err)
	}
	orchPath := filepath.Join(dir, "orchestrator.json")
	if err := os.WriteFile(orchPath, data, 0o600); err != nil {
		t.Fatalf("write orchestrator config: %v", err)
	}

	var out bytes.Buffer
	if err := runDiagnostics(&out, configPrintOptions{role: "auto", nodeConfigPath: nodePath, orchConfigPath: orchPath}); err != nil {
		t.Fatalf("runDiagnostics auto: %v", err)
	}
	report := out.String()
	for _, want := range []string{"Orchestrator (configured)", "Node (configured)", "minimal mode"} {
		if !strings.Contains(report, want) {
			t.Fatalf("auto report missing %q:\n%s", want, report)
		}
	}
}

func TestRunDiagnosticsRejectsUnknownRole(t *testing.T) {
	var out bytes.Buffer
	err := runDiagnostics(&out, configPrintOptions{role: "quantum"})
	if err == nil || !strings.Contains(err.Error(), "unknown --role") {
		t.Fatalf("runDiagnostics error = %v, want unknown role", err)
	}
}

func TestRunDiagnosticsSurfacesInvalidNodeConfig(t *testing.T) {
	dir := t.TempDir()
	setUserConfigDir(t, dir)

	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.LogLevel = "shout" // invalid level; rejected by NodeConfig.Validate
	configPath := writeNodeConfigFile(t, dir, nodeCfg)

	var out bytes.Buffer
	err := runDiagnostics(&out, configPrintOptions{role: "node", nodeConfigPath: configPath})
	if err == nil || !strings.Contains(err.Error(), "node config") {
		t.Fatalf("runDiagnostics error = %v, want a node-config validation error", err)
	}
}
