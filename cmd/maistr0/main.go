// Command maistr0 runs either the cluster orchestrator, a node agent, or
// both in a single process (handy for local testing on one machine). It
// also drives the optional system tray presence (Windows) and best-effort
// auto-opens the dashboard in the default browser on startup.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/fileguard"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/selfupdate"
	buildversion "github.com/maistr0/maistr0/internal/version"
)

func main() {
	if handled, exitCode := runSubcommand(os.Args[1:], os.Stdout, os.Stderr); handled {
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "controller" {
		if err := runControllerMode(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "maistr0 controller: %v\n", err)
			os.Exit(1)
		}
		return
	}

	opts := parseStartupOptions(os.Args[1:])
	if opts.showVersion {
		fmt.Printf("maistr0 %s\n", buildversion.String())
		return
	}
	runStartup(&opts)
}

// runStartup composes the resolved startup options into a running process:
// logging, role resolution and election, role startup, ACL warnings, dashboard
// auto-open, update loops, and the tray/host-controller endgame. It replaces
// the original 583-line main() body, which is now pure composition.
func runStartup(opts *startupOptions) {
	opts.recordEffectiveSettings()

	// Resolve early-exit jobs (peer-update apply/cleanup, diagnostics,
	// print-config) before logging is configured.
	if opts.runStartupExits() {
		return
	}

	logFile, logFilePath, err := configureLogging()
	if err != nil {
		fatalf("failed to initialize application log: %v", err)
	}
	defer closeutil.Discard(logFile)

	if opts.pairTo != "" {
		fatal("--pair-to is no longer supported; orchestrators cannot be paired")
	}

	opts.role = resolveRole(opts)
	runCtx, stopRuntime := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopRuntime()

	election, electionOrchCfg, electionNodeCfg := runStartupElection(opts, runCtx)
	if election.stop {
		return
	}
	if election.join {
		opts.orchestratorAddr = election.PeerAddr
	}
	opts.role = election.role

	// The upgrade-request channel must exist before role startup: the agent
	// upgrade gate and the central-update queue both send through it, and a
	// nil channel would silently reject every upgrade request.
	if opts.upgradeRequests == nil {
		opts.upgradeRequests = make(chan selfupdate.UpgradeRequest, 1)
	}

	rc := &runtimeConfig{opts: opts, runCtx: runCtx, stopRuntime: stopRuntime, hostControl: opts.hostControlAddr}

	var rs roleStartup
	switch opts.role {
	case "node":
		rs = startNodeRole(rc)
	case "both":
		rs = startBothRole(rc, electionOrchCfg, electionNodeCfg)
	default:
		fatalf("unknown --role %q (want orchestrator, node, or both)", opts.role)
	}

	sensitiveFilePaths := append([]string{logFilePath}, rs.sensitiveFiles...)
	warnSensitiveFileACLs(sensitiveFilePaths...)

	applyDisplayOverrides(&rs, opts.trayMode, opts.noBrowser)
	if rs.autoOpen {
		openDashboardAfterDelay(runCtx, rs.dashboardURL)
	}

	policy := updatePolicy{}.fromFlags(opts.allowPeerUpdates, opts.noPeerUpdates, opts.allowCentralUpdates, opts.noCentralUpdates)
	shutdown := newRuntimeShutdown(rc, &rs)
	loops := startUpdateLoops(rc, &rs, policy, shutdown)

	quit := func() {
		stopRuntime()
		<-loops.peerDone
		<-loops.centralDone
		shutdown()
	}
	go func() {
		<-runCtx.Done()
		quit()
	}()

	if opts.hostControlAddr != "" {
		<-runCtx.Done()
		return
	}
	runTrayPresence(&rs, opts.role, logFilePath, quit)
}

func electionDiscoveryStable(initial, final discovery.ListenerHealth) bool {
	return initial.Bound && final.Bound && initial.Failures == final.Failures
}

func startupOrchestratorWinner(candidate discovery.Announcement, peers []discovery.Peer, preferActive bool) discovery.Announcement {
	if preferActive {
		if active, ok := discovery.BestActiveOrchestrator(peers); ok {
			return active.Announcement
		}
	}
	return discovery.BestOrchestratorCandidate(candidate, peers)
}

func stringPointer(value string) *string { return &value }

func boolPointer(value bool) *bool { return &value }

func configureLogging() (*logging.DailyFile, string, error) {
	path, err := applicationLogPath()
	if err != nil {
		return nil, "", err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, "", fmt.Errorf("create log directory: %w", err)
	}
	file, err := logging.OpenDailyFile(path, 7)
	if err != nil {
		return nil, "", fmt.Errorf("open rolling log %s: %w", path, err)
	}
	logging.ConfigureSlog(os.Stderr, file)
	logging.Infof("main", "maistr0: logging to %s", path)
	return file, path, nil
}

func applicationLogPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("locate user config directory: %w", err)
	}
	return filepath.Join(configDir, "maistr0", "maistr0.log"), nil
}

func warnSensitiveFileACLs(paths ...string) {
	seen := make(map[string]struct{}, len(paths))
	files := append([]string(nil), paths...)
	for _, path := range paths {
		if filepath.Ext(path) != ".log" {
			continue
		}
		pattern := filepath.Join(filepath.Dir(path), strings.TrimSuffix(filepath.Base(path), ".log")+"-*.log")
		archives, err := filepath.Glob(pattern)
		if err != nil {
			logging.Warnf("main", "main: could not enumerate rotated log files in %s: %v", filepath.Dir(path), err)
			continue
		}
		files = append(files, archives...)
	}
	for _, path := range files {
		path = filepath.Clean(path)
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		broad, err := fileguard.HasBroadACL(path)
		if err != nil {
			logging.Warnf("main", "main: could not inspect Windows ACL for %s; review its permissions manually: %v", path, err)
			continue
		}
		if broad {
			logging.Warnf("main", "main: %s grants access to a broad Windows principal; restrict its ACL to the current user and SYSTEM", path)
		}
	}
}

func loadOrchestratorConfig(path, listenOverride string, noDiscovery bool) config.OrchestratorConfig {
	cfg, err := config.LoadOrchestratorConfig(path)
	if err != nil {
		fatalf("failed to load orchestrator config: %v", err)
	}
	if listenOverride != "" {
		cfg.ListenAddr = listenOverride
	}
	if noDiscovery {
		cfg.DiscoveryEnabled = false
	}
	return cfg
}

func resolveAutoOpenBrowser(current bool, saved *bool, explicit map[string]bool, noBrowser, autoOpenBrowser bool) bool {
	if explicit["no-browser"] {
		return !noBrowser
	}
	if explicit["auto-open-browser"] {
		return autoOpenBrowser
	}
	if saved != nil {
		return *saved
	}
	if noBrowser {
		return false
	}
	return current
}

func resolveDiscoveryEnabled(current bool, saved *bool, explicit map[string]bool, noDiscovery, enableDiscovery bool) bool {
	if explicit["no-discovery"] {
		return !noDiscovery
	}
	if explicit["enable-discovery"] {
		return enableDiscovery
	}
	if saved != nil {
		return *saved
	}
	if noDiscovery {
		return false
	}
	return current
}

func printNormalizedConfig(out io.Writer, options configPrintOptions) error {
	role := options.role
	if role == "auto" && options.orchestratorAddr != "" {
		role = "node"
	}
	if role == "node" {
		cfg, err := config.LoadNodeConfig(options.nodeConfigPath)
		if err != nil {
			return fmt.Errorf("load node config: %w", err)
		}
		if options.nodeListenAddr != "" {
			cfg.ListenAddr = options.nodeListenAddr
		}
		if options.orchestratorAddr != "" {
			cfg.OrchestratorAddr = options.orchestratorAddr
		}
		if options.pairingPIN != "" {
			cfg.PairingPIN = options.pairingPIN
		}
		if options.orchestratorFingerprint != "" {
			cfg.OrchestratorFingerprint = options.orchestratorFingerprint
		}
		if options.trayMode != "" {
			cfg.TrayMode = options.trayMode
		}
		if options.memoryPath != "" {
			cfg.MemoryPath = options.memoryPath
		}
		if options.noDiscovery {
			cfg.DiscoveryEnabled = false
		}
		if options.enableDiscovery {
			cfg.DiscoveryEnabled = true
		}
		if options.noBrowser {
			cfg.AutoOpenBrowser = false
		}
		if options.autoOpenBrowser {
			cfg.AutoOpenBrowser = true
		}
		if cfg.NodeID == "" {
			cfg.NodeID = nodeagent.DefaultNodeID()
		}
		if cfg.AdvertiseAddr == "" {
			cfg.AdvertiseAddr, err = discovery.DefaultAdvertisedAddress(cfg.ListenAddr)
			if err != nil {
				return fmt.Errorf("node advertised address: %w", err)
			}
		}
		cfg.Normalize()
		if err := cfg.Validate(); err != nil {
			return fmt.Errorf("node config: %w", err)
		}
		cfg, err = redactNodeConfig(cfg)
		if err != nil {
			return err
		}
		return writeNormalizedConfig(out, struct {
			Node config.NodeConfig `json:"node"`
		}{Node: cfg})
	}
	if role != "auto" && role != "both" && role != "orchestrator" {
		return fmt.Errorf("unknown --role %q (want auto, orchestrator, node, or both)", role)
	}

	orchCfg, err := config.LoadOrchestratorConfig(options.orchConfigPath)
	if err != nil {
		return fmt.Errorf("load orchestrator config: %w", err)
	}
	if options.orchListenAddr != "" {
		orchCfg.ListenAddr = options.orchListenAddr
	}
	if options.harness != "" {
		orchCfg.Harness = options.harness
	}
	if options.memoryPath != "" {
		orchCfg.MemoryPath = options.memoryPath
	}
	if options.trayMode != "" {
		orchCfg.TrayMode = options.trayMode
	}
	if options.noBrowser {
		orchCfg.AutoOpenBrowser = false
	}
	if options.autoOpenBrowser {
		orchCfg.AutoOpenBrowser = true
	}
	if options.noDiscovery {
		orchCfg.DiscoveryEnabled = false
	}
	if options.enableDiscovery {
		orchCfg.DiscoveryEnabled = true
	}
	orchCfg.Normalize()
	if err := orchCfg.Validate(); err != nil {
		return fmt.Errorf("orchestrator config: %w", err)
	}

	nodeCfg, err := config.LoadNodeConfig(options.nodeConfigPath)
	if err != nil {
		return fmt.Errorf("load node config: %w", err)
	}
	if options.nodeListenAddr != "" {
		nodeCfg.ListenAddr = options.nodeListenAddr
	}
	if options.orchestratorAddr != "" {
		nodeCfg.OrchestratorAddr = options.orchestratorAddr
	}
	if options.pairingPIN != "" {
		nodeCfg.PairingPIN = options.pairingPIN
	}
	if options.orchestratorFingerprint != "" {
		nodeCfg.OrchestratorFingerprint = options.orchestratorFingerprint
	}
	if options.trayMode != "" {
		nodeCfg.TrayMode = options.trayMode
	}
	if options.noBrowser {
		nodeCfg.AutoOpenBrowser = false
	}
	if options.autoOpenBrowser {
		nodeCfg.AutoOpenBrowser = true
	}
	if options.noDiscovery {
		nodeCfg.DiscoveryEnabled = false
	}
	if options.enableDiscovery {
		nodeCfg.DiscoveryEnabled = true
	}
	nodeCfg.Normalize()
	if err := nodeCfg.Validate(); err != nil {
		return fmt.Errorf("node config: %w", err)
	}
	nodeCfg, err = redactNodeConfig(nodeCfg)
	if err != nil {
		return err
	}
	orchCfg = redactOrchestratorConfig(orchCfg)
	return writeNormalizedConfig(out, struct {
		Node         config.NodeConfig         `json:"node"`
		Orchestrator config.OrchestratorConfig `json:"orchestrator"`
	}{Node: nodeCfg, Orchestrator: orchCfg})
}

func redactNodeConfig(cfg config.NodeConfig) (config.NodeConfig, error) {
	if cfg.PairingPIN != "" {
		cfg.PairingPIN = "[REDACTED]"
	}
	if cfg.DiscoveryHMACSecret != "" {
		cfg.DiscoveryHMACSecret = "[REDACTED]"
	}
	if cfg.PeerUpdatePublisherKey != "" {
		cfg.PeerUpdatePublisherKey = "[REDACTED]"
	}
	cfg.Engines = append([]config.EngineConfig(nil), cfg.Engines...)
	urls := []*string{&cfg.OrchestratorAddr, &cfg.AdvertiseAddr}
	for index := range cfg.Engines {
		if cfg.Engines[index].APIKey != "" {
			cfg.Engines[index].APIKey = "[REDACTED]"
		}
		urls = append(urls, &cfg.Engines[index].URL, &cfg.Engines[index].RegistryURL)
	}
	for _, value := range urls {
		if *value == "" {
			continue
		}
		redacted, err := httpx.RedactedURL(*value)
		if err != nil {
			return config.NodeConfig{}, fmt.Errorf("redact configuration endpoint: %w", err)
		}
		*value = redacted
	}
	return cfg, nil
}

func redactOrchestratorConfig(cfg config.OrchestratorConfig) config.OrchestratorConfig {
	if cfg.DiscoveryHMACSecret != "" {
		cfg.DiscoveryHMACSecret = "[REDACTED]"
	}
	return cfg
}

func writeNormalizedConfig(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func loadNodeConfig(path, listenOverride, orchestratorOverride string, noDiscovery bool) config.NodeConfig {
	cfg, err := config.LoadNodeConfig(path)
	if err != nil {
		fatalf("failed to load node config: %v", err)
	}
	if listenOverride != "" {
		cfg.ListenAddr = listenOverride
	}
	if orchestratorOverride != "" {
		cfg.OrchestratorAddr = orchestratorOverride
	}
	if noDiscovery {
		cfg.DiscoveryEnabled = false
	}
	return cfg
}

func exitConfigValidation(err error) {
	printConfigValidationErrors(err)
	os.Exit(2)
}

func printConfigValidationErrors(err error) {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, violation := range joined.Unwrap() {
			printConfigValidationErrors(violation)
		}
		return
	}
	fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
}

func runOrchestrator(srv *orchestrator.Server, listenAddr string) {
	if err := srv.Run(listenAddr); err != nil {
		fatalf("orchestrator server stopped: %v", err)
	}
}

func runNode(agent *nodeagent.Agent) {
	if err := agent.Run(); err != nil {
		fatalf("node agent stopped: %v", err)
	}
}

func fatalf(format string, args ...any) {
	logging.Errorf("main", format, args...)
	os.Exit(1)
}

func fatal(args ...any) {
	logging.Errorf("main", "%s", fmt.Sprint(args...))
	os.Exit(1)
}

// localURL turns a listen address like ":7450" or "0.0.0.0:7450" into a
// browser-openable http://localhost:PORT URL.
func localURL(listenAddr string) string {
	return "http://localhost" + portSuffix(listenAddr)
}

// portSuffix extracts ":port" from a listen address like ":7450".
func portSuffix(listenAddr string) string {
	if i := strings.LastIndex(listenAddr, ":"); i >= 0 {
		return listenAddr[i:]
	}
	return listenAddr
}

// openBrowser is a best-effort, cross-platform "open the default browser"
// helper; failures (e.g. headless server with no desktop) are non-fatal.
func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("explorer.exe", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		logging.Warnf("main", "main: could not auto-open browser (%v); dashboard is at %s", err, url)
	}
}
