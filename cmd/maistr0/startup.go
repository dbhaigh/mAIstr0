package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

const startupElectionWindow = 15 * time.Second

// startupOptions holds every resolved startup input: parsed CLI flags merged
// with saved runtime settings. parseStartupOptions owns flag definition,
// flag parsing, runtime-settings loading, and the precedence merge so that
// main() only composes the resolved options.
type startupOptions struct {
	role                    string
	runtimeConfigPath       string
	nodeConfigPath          string
	orchestratorConfigPath  string
	nodeListenAddr          string
	orchestratorListenAddr  string
	orchestratorAddr        string
	pairTo                  string
	pairingPIN              string
	orchestratorFingerprint string
	trayMode                string
	noBrowser               bool
	autoOpenBrowser         bool
	noDiscovery             bool
	enableDiscovery         bool
	harness                 string
	memoryPath              string
	showVersion             bool
	printConfig             bool
	diagnostics             bool
	noPeerUpdates           bool
	allowPeerUpdates        bool
	noCentralUpdates        bool
	allowCentralUpdates     bool
	applyPeerUpdate         string
	cleanupPeerUpdate       string
	hostControlAddr         string
	hostControllerPID       int
	hostControllerManaged   bool

	runtimeSettings   config.RuntimeSettings
	explicitFlags     map[string]bool
	controllerRestart []string

	// Resolved after precedence merge; these mirror the effective flag state.
	browserEnabledOverride   bool
	discoveryEnabledOverride bool

	// savedAutoOpenBrowser and savedDiscoveryEnabled are the persisted values
	// as loaded from disk, before the merge. Config resolution needs them.
	savedAutoOpenBrowser  *bool
	savedDiscoveryEnabled *bool

	// upgradeRequests carries executable-update requests from running agents
	// to the update loops. It is created by main() before role startup and
	// must never be nil when configureNodeUpgradeGate is called.
	upgradeRequests chan selfupdate.UpgradeRequest
}

// parseStartupOptions defines all CLI flags, parses them, loads saved runtime
// settings, and applies the documented precedence merge (explicit CLI flag
// wins over saved setting wins over config default). It also resolves the
// controller restart arguments and the browser/discovery display overrides.
func parseStartupOptions(args []string) startupOptions {
	var opts startupOptions

	role := flag.String("role", "auto", "which component to run: auto, orchestrator, node, or both")
	runtimeConfigPath := flag.String("runtime-config", config.DefaultRuntimeSettingsPath(), "path to persistent runtime settings")
	nodeConfigPath := flag.String("node-config", "", "path to node JSON config file")
	orchestratorConfigPath := flag.String("orchestrator-config", "", "path to orchestrator JSON config file")
	nodeListenAddr := flag.String("node-listen", "", "override node listen address, e.g. :7451")
	orchestratorListenAddr := flag.String("orchestrator-listen", "", "override orchestrator listen address, e.g. :7450")
	orchestratorAddr := flag.String("orchestrator-addr", "", "override the orchestrator address the node registers with (empty = auto-discover on the LAN)")
	pairTo := flag.String("pair-to", "", "deprecated; orchestrator federation is disabled")
	pairingPIN := flag.String("pairing-pin", "", "one-time PIN displayed by the orchestrator accepting a node")
	orchestratorFingerprint := flag.String("orchestrator-fingerprint", "", "out-of-band verified SHA-256 certificate fingerprint for first-contact pairing")
	trayMode := flag.String("tray-mode", "", `override tray behavior: "taskbar" or "hidden"`)
	noBrowser := flag.Bool("no-browser", false, "do not auto-open the dashboard in a browser on startup")
	autoOpenBrowser := flag.Bool("auto-open-browser", false, "auto-open the dashboard in a browser on startup")
	noDiscovery := flag.Bool("no-discovery", false, "disable LAN auto-discovery (node-only; orchestrator election requires discovery)")
	enableDiscovery := flag.Bool("enable-discovery", false, "enable LAN auto-discovery")
	harness := flag.String("harness", "", `override orchestrator agent backend (default: "pi")`)
	memoryPath := flag.String("memory-path", "", "override the cluster memory database file (empty = per-user data dir)")
	showVersion := flag.Bool("version", false, "print version and exit")
	printConfig := flag.Bool("print-config", false, "print normalized configuration and exit")
	diagnostics := flag.Bool("diagnostics", false, "print a redacted local health summary and exit")
	noPeerUpdates := flag.Bool("no-peer-updates", false, "disable explicitly requested upgrades from paired peers")
	allowPeerUpdates := flag.Bool("allow-peer-updates", false, "allow explicitly requested executable upgrades from paired peers (disabled by default)")
	noCentralUpdates := flag.Bool("no-central-updates", false, "disable central orchestrator-led updates")
	allowCentralUpdates := flag.Bool("allow-central-updates", false, "allow signed orchestrator-led executable updates (disabled by default)")
	applyPeerUpdate := flag.String("apply-peer-update", "", "internal staged executable replacement job")
	cleanupPeerUpdate := flag.String("cleanup-peer-update", "", "internal exited replacement-helper cleanup")
	hostControlAddr := flag.String("host-control-addr", "", "internal host controller address")
	hostControllerPID := flag.Int("host-controller-pid", 0, "internal host controller process ID")
	hostControllerManaged := flag.Bool("host-controller-managed", false, "internal OS service-managed controller marker")
	hostControllerRestartArgs := flag.String("host-controller-restart-args", "", "internal controller restart arguments")
	flag.Parse()

	if *showVersion {
		opts.showVersion = true
		return opts
	}

	// Capture explicit flags before any mutation so precedence can be resolved.
	opts.explicitFlags = make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { opts.explicitFlags[f.Name] = true })

	var controllerRestartArgs []string
	if *hostControllerRestartArgs != "" {
		if err := json.Unmarshal([]byte(*hostControllerRestartArgs), &controllerRestartArgs); err != nil {
			fatalf("decode controller restart arguments: %v", err)
		}
		if len(controllerRestartArgs) == 0 || controllerRestartArgs[0] != "controller" {
			fatal("invalid controller restart arguments")
		}
	}
	opts.controllerRestart = controllerRestartArgs

	runtimeSettings, err := config.LoadRuntimeSettings(*runtimeConfigPath)
	if err != nil {
		fatalf("failed to load runtime settings: %v", err)
	}
	opts.runtimeSettings = runtimeSettings

	opts.savedAutoOpenBrowser = runtimeSettings.AutoOpenBrowser
	opts.savedDiscoveryEnabled = runtimeSettings.DiscoveryEnabled
	savedAutoOpenBrowser := runtimeSettings.AutoOpenBrowser
	savedDiscoveryEnabled := runtimeSettings.DiscoveryEnabled

	// Apply saved settings where no explicit CLI flag was given.
	if runtimeSettings.Role != nil && !opts.explicitFlags["role"] {
		*role = *runtimeSettings.Role
	}
	if runtimeSettings.NodeConfigPath != nil && !opts.explicitFlags["node-config"] {
		*nodeConfigPath = *runtimeSettings.NodeConfigPath
	}
	if runtimeSettings.OrchestratorConfigPath != nil && !opts.explicitFlags["orchestrator-config"] {
		*orchestratorConfigPath = *runtimeSettings.OrchestratorConfigPath
	}
	if runtimeSettings.NodeListenAddr != nil && !opts.explicitFlags["node-listen"] {
		*nodeListenAddr = *runtimeSettings.NodeListenAddr
	}
	if runtimeSettings.OrchestratorListenAddr != nil && !opts.explicitFlags["orchestrator-listen"] {
		*orchestratorListenAddr = *runtimeSettings.OrchestratorListenAddr
	}
	if runtimeSettings.OrchestratorAddr != nil && !opts.explicitFlags["orchestrator-addr"] {
		*orchestratorAddr = *runtimeSettings.OrchestratorAddr
	}
	if runtimeSettings.TrayMode != nil && !opts.explicitFlags["tray-mode"] {
		*trayMode = *runtimeSettings.TrayMode
	}
	if runtimeSettings.AutoOpenBrowser != nil && !opts.explicitFlags["no-browser"] && !opts.explicitFlags["auto-open-browser"] {
		*noBrowser = !*runtimeSettings.AutoOpenBrowser
	}
	if opts.explicitFlags["auto-open-browser"] && !opts.explicitFlags["no-browser"] {
		*noBrowser = !*autoOpenBrowser
	}
	if runtimeSettings.DiscoveryEnabled != nil && !opts.explicitFlags["no-discovery"] && !opts.explicitFlags["enable-discovery"] {
		*noDiscovery = !*runtimeSettings.DiscoveryEnabled
	}
	if opts.explicitFlags["enable-discovery"] && !opts.explicitFlags["no-discovery"] {
		*noDiscovery = !*enableDiscovery
	}
	if runtimeSettings.Harness != nil && !opts.explicitFlags["harness"] {
		*harness = *runtimeSettings.Harness
	}
	if runtimeSettings.MemoryPath != nil && !opts.explicitFlags["memory-path"] {
		*memoryPath = *runtimeSettings.MemoryPath
	}
	if runtimeSettings.AllowPeerUpdates != nil && !opts.explicitFlags["allow-peer-updates"] {
		*allowPeerUpdates = *runtimeSettings.AllowPeerUpdates
	}
	if runtimeSettings.NoPeerUpdates != nil && !opts.explicitFlags["no-peer-updates"] {
		*noPeerUpdates = *runtimeSettings.NoPeerUpdates
	}
	if runtimeSettings.AllowCentralUpdates != nil && !opts.explicitFlags["allow-central-updates"] {
		*allowCentralUpdates = *runtimeSettings.AllowCentralUpdates
	}
	if runtimeSettings.NoCentralUpdates != nil && !opts.explicitFlags["no-central-updates"] {
		*noCentralUpdates = *runtimeSettings.NoCentralUpdates
	}

	opts.browserEnabledOverride = !*noBrowser && (opts.explicitFlags["auto-open-browser"] ||
		opts.explicitFlags["no-browser"] ||
		(savedAutoOpenBrowser != nil && *savedAutoOpenBrowser))
	opts.discoveryEnabledOverride = !*noDiscovery && (opts.explicitFlags["enable-discovery"] ||
		opts.explicitFlags["no-discovery"] ||
		(savedDiscoveryEnabled != nil && *savedDiscoveryEnabled))

	opts.role = *role
	opts.runtimeConfigPath = *runtimeConfigPath
	opts.nodeConfigPath = *nodeConfigPath
	opts.orchestratorConfigPath = *orchestratorConfigPath
	opts.nodeListenAddr = *nodeListenAddr
	opts.orchestratorListenAddr = *orchestratorListenAddr
	opts.orchestratorAddr = *orchestratorAddr
	opts.pairTo = *pairTo
	opts.pairingPIN = *pairingPIN
	opts.orchestratorFingerprint = *orchestratorFingerprint
	opts.trayMode = *trayMode
	opts.noBrowser = *noBrowser
	opts.autoOpenBrowser = *autoOpenBrowser
	opts.noDiscovery = *noDiscovery
	opts.enableDiscovery = *enableDiscovery
	opts.harness = *harness
	opts.memoryPath = *memoryPath
	opts.printConfig = *printConfig
	opts.diagnostics = *diagnostics
	opts.noPeerUpdates = *noPeerUpdates
	opts.allowPeerUpdates = *allowPeerUpdates
	opts.noCentralUpdates = *noCentralUpdates
	opts.allowCentralUpdates = *allowCentralUpdates
	opts.applyPeerUpdate = *applyPeerUpdate
	opts.cleanupPeerUpdate = *cleanupPeerUpdate
	opts.hostControlAddr = *hostControlAddr
	opts.hostControllerPID = *hostControllerPID
	opts.hostControllerManaged = *hostControllerManaged

	return opts
}

// configPrintOptions is the resolved view of startup options used by
// --print-config and --diagnostics. It is built from startupOptions after
// precedence merge.
type configPrintOptions struct {
	role                    string
	nodeConfigPath          string
	orchConfigPath          string
	nodeListenAddr          string
	orchListenAddr          string
	orchestratorAddr        string
	pairingPIN              string
	orchestratorFingerprint string
	trayMode                string
	noBrowser               bool
	autoOpenBrowser         bool
	noDiscovery             bool
	enableDiscovery         bool
	harness                 string
	memoryPath              string
}

func (o startupOptions) printOptions() configPrintOptions {
	return configPrintOptions{
		role:                    o.role,
		nodeConfigPath:          o.nodeConfigPath,
		orchConfigPath:          o.orchestratorConfigPath,
		nodeListenAddr:          o.nodeListenAddr,
		orchListenAddr:          o.orchestratorListenAddr,
		orchestratorAddr:        o.orchestratorAddr,
		pairingPIN:              o.pairingPIN,
		orchestratorFingerprint: o.orchestratorFingerprint,
		trayMode:                o.trayMode,
		noBrowser:               o.noBrowser,
		autoOpenBrowser:         o.browserEnabledOverride,
		noDiscovery:             o.noDiscovery,
		enableDiscovery:         o.enableDiscovery,
		harness:                 o.harness,
		memoryPath:              o.memoryPath,
	}
}

// recordEffectiveSettings writes the resolved boolean/string settings back
// into the runtime-settings struct so that SetRuntimeSettings persists the
// effective values (not the pre-merge defaults).
func (o *startupOptions) recordEffectiveSettings() {
	o.runtimeSettings.Role = stringPointer(o.role)
	o.runtimeSettings.NodeConfigPath = stringPointer(o.nodeConfigPath)
	o.runtimeSettings.OrchestratorConfigPath = stringPointer(o.orchestratorConfigPath)
	o.runtimeSettings.NodeListenAddr = stringPointer(o.nodeListenAddr)
	o.runtimeSettings.OrchestratorListenAddr = stringPointer(o.orchestratorListenAddr)
	o.runtimeSettings.OrchestratorAddr = stringPointer(o.orchestratorAddr)
	o.runtimeSettings.TrayMode = stringPointer(o.trayMode)
	o.runtimeSettings.AutoOpenBrowser = boolPointer(!o.noBrowser)
	o.runtimeSettings.DiscoveryEnabled = boolPointer(!o.noDiscovery)
	o.runtimeSettings.Harness = stringPointer(o.harness)
	o.runtimeSettings.MemoryPath = stringPointer(o.memoryPath)
	o.runtimeSettings.AllowPeerUpdates = boolPointer(o.allowPeerUpdates)
	o.runtimeSettings.NoPeerUpdates = boolPointer(o.noPeerUpdates)
	o.runtimeSettings.AllowCentralUpdates = boolPointer(o.allowCentralUpdates)
	o.runtimeSettings.NoCentralUpdates = boolPointer(o.noCentralUpdates)
}

// resolveRole returns the effective startup role. An explicit orchestrator
// address in auto mode forces node mode: the process registers with the
// given orchestrator instead of running its own election.
func resolveRole(opts *startupOptions) string {
	role := opts.role
	if role == "auto" && opts.orchestratorAddr != "" {
		role = "node"
	}
	return role
}

// electionResult reports the outcome of the startup orchestrator election.
// When join is true the process must run as a node at PeerAddr; when stop is
// true the startup window ended by signal and the process must exit.
type electionResult struct {
	stop     bool
	join     bool
	PeerAddr string
	role     string
}

// runStartupElection resolves the role for auto/orchestrator/both startups.
// With quorum enabled the election is skipped entirely (the process serves
// read-only until voter admission completes); otherwise it runs the LAN
// discovery election over the startup window and reports the resolved role.
//
// The function may call fatalf and exitConfigValidation on invalid input,
// matching the original main() control flow.
func runStartupElection(opts *startupOptions, runCtx context.Context) (electionResult, config.OrchestratorConfig, config.NodeConfig) {
	role := opts.role
	if role == "auto" || role == "orchestrator" || role == "both" {
		orchCfg := loadOrchestratorConfig(opts.orchestratorConfigPath, opts.orchestratorListenAddr, opts.noDiscovery)
		applyOrchConfigOverrides(&orchCfg, opts)
		if err := orchCfg.Validate(); err != nil {
			exitConfigValidation(err)
		}
		if err := logging.SetLevel(orchCfg.LogLevel); err != nil {
			fatalf("configure log level: %v", err)
		}
		nodeCfg := loadNodeConfig(opts.nodeConfigPath, opts.nodeListenAddr, opts.orchestratorAddr, opts.noDiscovery)
		applyNodeConfigOverrides(&nodeCfg, opts)
		if err := nodeCfg.Validate(); err != nil {
			exitConfigValidation(err)
		}
		if nodeCfg.QuorumEnabled {
			return runQuorumStartupCheck(opts, role, orchCfg, nodeCfg), orchCfg, nodeCfg
		}
		return runLANElection(opts, runCtx, orchCfg, nodeCfg), orchCfg, nodeCfg
	}
	return electionResult{role: role}, config.OrchestratorConfig{}, config.NodeConfig{}
}

// runQuorumStartupCheck validates quorum enrollment constraints and resolves
// the role for quorum-enabled startups. Quorum mode skips LAN election: the
// process serves read-only until voter admission and authority fencing
// complete. An enrolled non-bootstrap voter must start with --role=node, and
// a combined quorum role requires a protected identity with a stable
// orchestrator ID.
func runQuorumStartupCheck(opts *startupOptions, role string, orchCfg config.OrchestratorConfig, nodeCfg config.NodeConfig) electionResult {
	if err := checkQuorumStartup(nodeCfg); err != nil {
		fatal(err.Error())
	}
	quorumState, err := consensus.InspectCluster(
		nodeagent.ConsensusDataDir(nodeCfg.NodeID, nodeCfg.MemoryPath),
		nodeCfg.NodeID,
	)
	if err != nil {
		fatalf("inspect quorum enrollment: %v", err)
	}
	if quorumState.JoinIntent != nil && role != "node" {
		fatal("an enrolled non-bootstrap voter must start with --role=node; only the bootstrap voter may host the orchestrator")
	}
	if role == "auto" || role == "orchestrator" {
		role = "both"
	}
	if role != "node" &&
		(!orchCfg.ProtectedIdentity || orchCfg.OrchestratorID == "") {
		fatal("quorum-enabled combined role requires protected_identity and a stable orchestrator_id in the orchestrator config")
	}
	logging.Infof("main", "main: quorum mode skips LAN election; serving read-only until voter admission and authority fencing are complete")
	return electionResult{role: role}
}

// runLANElection runs the LAN discovery election for a single-orchestrator
// cluster over the startup window and resolves whether this process hosts the
// orchestrator ("both"), joins an existing coordinator as a node, or must
// exit because the window ended on signal.
func runLANElection(opts *startupOptions, runCtx context.Context, orchCfg config.OrchestratorConfig, nodeCfg config.NodeConfig) electionResult {
	if orchCfg.DiscoveryHMACSecret != nodeCfg.DiscoveryHMACSecret {
		fatal("node and orchestrator discovery_hmac_secret must match in auto or both roles")
	}
	preferActiveOrchestrator := opts.role == "auto"
	candidateID := orchCfg.OrchestratorID
	if candidateID == "" {
		candidateID = "orchestrator-" + discovery.OutboundIP()
	}
	candidateAddress, err := discovery.DefaultAdvertisedAddress(orchCfg.ListenAddr)
	if err != nil {
		fatalf("cannot determine orchestrator candidate address: %v", err)
	}
	candidate := discovery.Announcement{
		Role: "candidate", ID: candidateID,
		PeerAddr: candidateAddress,
		Score:    cluster.SelfScore(hardware.Detect()),
	}
	probe := discovery.ListenWithSecret(orchCfg.DiscoveryHMACKey(), candidate.ID)
	if err := probe.WaitReady(2 * time.Second); err != nil {
		probe.Close()
		fatalf("cannot elect a single orchestrator without LAN discovery: %v", err)
	}
	initialDiscoveryHealth := probe.Health()
	if !initialDiscoveryHealth.Bound {
		probe.Close()
		fatal("cannot start an election while the LAN discovery listener is unavailable")
	}
	stop := make(chan struct{})
	beaconDone := make(chan struct{})
	go func() {
		defer close(beaconDone)
		discovery.BeaconWithSecretOnInterfaces(func() discovery.Announcement { return candidate },
			func(ann discovery.Announcement, local net.IP) discovery.Announcement {
				ann.PeerAddr = discovery.AdvertisedAddressOnInterface(ann.PeerAddr, orchCfg.ListenAddr, local)
				return ann
			}, 250*time.Millisecond, stop, orchCfg.DiscoveryHMACKey())
	}()
	logging.Infof("main", "main: checking for an active orchestrator and startup candidates for %s", startupElectionWindow)
	started := background.Wait(runCtx, startupElectionWindow)
	close(stop)
	<-beaconDone
	peers := probe.Snapshot()
	finalDiscoveryHealth := probe.Health()
	probe.Close()
	if !started {
		return electionResult{stop: true}
	}
	if !electionDiscoveryStable(initialDiscoveryHealth, finalDiscoveryHealth) {
		fatal("LAN discovery listener failed during the startup election; refusing automatic promotion")
	}
	winner := startupOrchestratorWinner(candidate, peers, preferActiveOrchestrator)
	if winner.ID != candidate.ID {
		if winner.PeerAddr == "" {
			fatalf("orchestrator election selected %s without an HTTPS address", winner.ID)
		}
		logging.Infof("main", "main: joining orchestrator %s at %s as a node", winner.ID, winner.PeerAddr)
		return electionResult{join: true, PeerAddr: winner.PeerAddr, role: "node"}
	}
	logging.Infof("main", "main: elected orchestrator for this cluster; starting local node worker")
	return electionResult{role: "both"}
}

// runStartupExits handles the one-shot jobs that run after the settings merge
// and before logging is configured. It returns true when the process must
// exit. Note: --cleanup-peer-update runs its cleanup and then CONTINUES
// startup (it does not exit), preserving the original control flow.
func (o startupOptions) runStartupExits() bool {
	if o.applyPeerUpdate != "" {
		if err := selfupdate.Apply(o.applyPeerUpdate); err != nil {
			fatalf("peer update replacement failed: %v", err)
		}
		return true
	}
	if o.cleanupPeerUpdate != "" {
		if err := selfupdate.Cleanup(o.cleanupPeerUpdate); err != nil {
			fmt.Fprintf(os.Stderr, "peer update cleanup failed: %v\n", err)
		}
		// Intentionally no return: cleanup falls through to normal startup.
	}
	if o.diagnostics {
		if err := runDiagnostics(os.Stdout, o.printOptions()); err != nil {
			fmt.Fprintf(os.Stderr, "diagnostics failed: %v\n", err)
			os.Exit(2)
		}
		return true
	}
	if o.printConfig {
		if err := printNormalizedConfig(os.Stdout, o.printOptions()); err != nil {
			printConfigValidationErrors(err)
			os.Exit(2)
		}
		return true
	}
	return false
}
