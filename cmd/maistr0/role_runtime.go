package main

import (
	"context"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

// runtimeConfig bundles the resolved startup inputs plus the live runtime
// context that the role-startup units below share.
type runtimeConfig struct {
	opts        *startupOptions
	runCtx      context.Context
	stopRuntime context.CancelFunc
	hostControl string
}

// updatePolicy records whether executable updates are allowed from paired
// peers and from the central orchestrator update feed.
type updatePolicy struct {
	peerUpdates    bool
	centralUpdates bool
}

func (p updatePolicy) fromFlags(allowPeer, noPeer, allowCentral, noCentral bool) updatePolicy {
	return updatePolicy{
		peerUpdates:    allowPeer && !noPeer,
		centralUpdates: allowCentral && !noCentral,
	}
}

// roleStartup bundles the running components so main() can wire shutdown and
// update loops without knowing how each role constructed them.
type roleStartup struct {
	dashboardURL       string
	effectiveTrayMode  string
	autoOpen           bool
	closeOrchestrator  func()
	closeNode          func()
	closeQuorum        func()
	updateNode         *nodeagent.Agent
	updateOrchestrator *orchestrator.Server
	updateFailover     *failoverCoordinator
	updatePublisherKey []byte
	centralKey         []byte
	sensitiveFiles     []string

	// orchConfig carries the orchestrator config the role actually used (for
	// the node role that is the failover config reloaded during discovery
	// setup); the central-update runner reads its manifest URL from it.
	orchConfig config.OrchestratorConfig
}

// startNodeRole starts the node-only role. It loads and validates the node
// config, wires the upgrade gate and optional quorum consensus, starts the
// LAN discovery listener and failover coordinator when discovery is on, and
// launches the agent goroutine.
func startNodeRole(rc *runtimeConfig) roleStartup {
	opts := rc.opts
	var rs roleStartup

	cfg := loadNodeConfig(opts.nodeConfigPath, opts.nodeListenAddr, opts.orchestratorAddr, opts.noDiscovery)
	applyNodeConfigOverrides(&cfg, opts)
	cfg.ControlAddress = rc.hostControl
	if err := cfg.Validate(); err != nil {
		exitConfigValidation(err)
	}
	if err := checkQuorumStartup(cfg); err != nil {
		fatal(err.Error())
	}

	opts.runtimeSettings.AutoOpenBrowser = boolPointer(cfg.AutoOpenBrowser)
	opts.runtimeSettings.DiscoveryEnabled = boolPointer(cfg.DiscoveryEnabled)
	opts.runtimeSettings.TrayMode = stringPointer(cfg.TrayMode)
	opts.runtimeSettings.Harness = stringPointer(config.DefaultOrchestratorConfig().Harness)

	if err := logging.SetLevel(cfg.LogLevel); err != nil {
		fatalf("configure log level: %v", err)
	}

	agent, err := nodeagent.NewWithPersistentTasks(cfg)
	if err != nil {
		fatalf("failed to open node task history: %v", err)
	}
	agent.SetRuntimeSettings(opts.runtimeConfigPath, opts.runtimeSettings)
	agent.SetShutdownHandler(rc.stopRuntime)
	configureNodeUpgradeGate(agent, opts)

	if err := agent.InitializeIdentity(); err != nil {
		fatalf("failed to initialize node identity: %v", err)
	}

	closeQuorum := startQuorumForNode(cfg, agent)

	var nodeDiscovery *discovery.Listener
	if cfg.DiscoveryEnabled && !cfg.QuorumEnabled {
		nodeDiscovery = discovery.ListenWithSecret(cfg.DiscoveryHMACKey(), agent.ID())
		agent.SetDiscovery(nodeDiscovery)
		failover, failoverOrchCfg := startNodeFailover(rc, agent, nodeDiscovery, cfg)
		rs.orchConfig = failoverOrchCfg
		rs.updateFailover = failover
		rs.closeOrchestrator = func() {
			if err := failover.Close(); err != nil {
				logging.Errorf("main", "promoted orchestrator shutdown: %v", err)
			}
		}
	}

	rs.closeNode = func() {
		if nodeDiscovery != nil {
			nodeDiscovery.Close()
		}
		if err := agent.Close(); err != nil {
			logging.Errorf("main", "node shutdown: %v", err)
		}
	}
	rs.closeQuorum = closeQuorum
	rs.updateNode = agent
	rs.updatePublisherKey = cfg.TrustedPeerUpdatePublicKey()
	rs.centralKey = cfg.TrustedCentralUpdatePublicKey()
	rs.sensitiveFiles = []string{agent.IdentityPath()}
	rs.dashboardURL = localURL(cfg.ListenAddr)
	rs.effectiveTrayMode, rs.autoOpen = cfg.TrayMode, cfg.AutoOpenBrowser
	go runNode(agent)
	return rs
}

// startBothRole starts the combined orchestrator+node role. It validates the
// election configs, wires pairing between the local orchestrator and node,
// starts shared discovery, and launches both server goroutines.
func startBothRole(rc *runtimeConfig, electionOrch config.OrchestratorConfig, electionNode config.NodeConfig) roleStartup {
	opts := rc.opts
	var rs roleStartup

	orchCfg := electionOrch
	nodeCfg := electionNode

	opts.runtimeSettings.AutoOpenBrowser = boolPointer(orchCfg.AutoOpenBrowser)
	opts.runtimeSettings.DiscoveryEnabled = boolPointer(orchCfg.DiscoveryEnabled)
	opts.runtimeSettings.TrayMode = stringPointer(orchCfg.TrayMode)
	opts.runtimeSettings.Harness = stringPointer(orchCfg.Harness)

	// The local worker must register with this process's orchestrator,
	// regardless of any saved or command-line node address.
	nodeCfg.OrchestratorAddr = "https://" + discovery.OutboundIP() + portSuffix(orchCfg.ListenAddr)
	nodeCfg.ControlAddress = rc.hostControl
	nodeCfg.Normalize()
	if err := nodeCfg.Validate(); err != nil {
		exitConfigValidation(err)
	}
	if err := checkQuorumStartup(nodeCfg); err != nil {
		fatal(err.Error())
	}

	srv, err := orchestrator.NewWithConfig(orchCfg)
	if err != nil {
		fatalf("failed to configure orchestrator agent: %v", err)
	}
	requirePairing := opts.runtimeSettings.RequirePairingVerification != nil &&
		*opts.runtimeSettings.RequirePairingVerification
	srv.SetPairingVerificationRequired(requirePairing)

	srv.SetQuorumMode(nodeCfg.QuorumEnabled)
	srv.SetQuorumReadOnly(nodeCfg.QuorumEnabled)
	srv.SetDiscoveryEnabled(orchCfg.DiscoveryEnabled && !nodeCfg.QuorumEnabled)
	if err := srv.SetLocalNodeDashboard(localURL(nodeCfg.ListenAddr)); err != nil {
		fatalf("failed to configure local worker dashboard: %v", err)
	}

	agent, err := nodeagent.NewWithPersistentTasks(nodeCfg)
	if err != nil {
		fatalf("failed to open node task history: %v", err)
	}
	agent.SetRuntimeSettings(opts.runtimeConfigPath, opts.runtimeSettings)
	srv.SetPairingPolicyUpdater(agent.SetPairingVerificationRequired)
	agent.SetShutdownHandler(rc.stopRuntime)
	configureNodeUpgradeGate(agent, opts)

	closeQuorum := startQuorumForBoth(rc, srv, nodeCfg, agent)

	if err := srv.InitializeIdentity(); err != nil {
		fatalf("failed to initialize orchestrator identity: %v", err)
	}
	if err := agent.InitializeIdentity(); err != nil {
		fatalf("failed to initialize node identity: %v", err)
	}

	orchCert, err := srv.IdentityCertificate()
	if err != nil {
		fatalf("failed to read orchestrator identity: %v", err)
	}
	nodeCert, err := agent.IdentityCertificate()
	if err != nil {
		fatalf("failed to read node identity: %v", err)
	}
	if err := agent.PairLocalOrchestrator(srv.SelfID(), orchCert, nodeCfg.OrchestratorAddr); err != nil {
		fatalf("failed to pair local node with orchestrator: %v", err)
	}
	if err := srv.TrustPeer(agent.ID(), nodeCert); err != nil {
		fatalf("failed to pair orchestrator with local node: %v", err)
	}

	// A single process running both roles shares one UDP discovery socket
	// instead of each binding its own (which would conflict).
	if !nodeCfg.QuorumEnabled && (orchCfg.DiscoveryEnabled || nodeCfg.DiscoveryEnabled) {
		shared := discovery.ListenWithSecret(orchCfg.DiscoveryHMACKey(), srv.SelfID(), agent.ID())
		if err := shared.WaitReady(2 * time.Second); err != nil {
			shared.Close()
			fatalf("cannot start cluster discovery: %v", err)
		}
		srv.SetDiscovery(shared)
		agent.SetDiscovery(shared)
	}

	rs.closeOrchestrator = func() {
		if err := srv.Close(); err != nil {
			logging.Errorf("main", "orchestrator shutdown: %v", err)
		}
	}
	rs.closeNode = func() {
		if err := agent.Close(); err != nil {
			logging.Errorf("main", "node shutdown: %v", err)
		}
	}
	rs.closeQuorum = closeQuorum
	rs.updateNode = agent
	rs.updateOrchestrator = srv
	rs.updatePublisherKey = nodeCfg.TrustedPeerUpdatePublicKey()
	rs.centralKey = nodeCfg.TrustedCentralUpdatePublicKey()
	rs.sensitiveFiles = []string{srv.IdentityPath(), agent.IdentityPath()}
	rs.orchConfig = orchCfg
	rs.dashboardURL = localURL(orchCfg.ListenAddr)
	rs.effectiveTrayMode, rs.autoOpen = orchCfg.TrayMode, orchCfg.AutoOpenBrowser
	go runNode(agent)
	go runOrchestrator(srv, orchCfg.ListenAddr)
	return rs
}

// startQuorumForNode starts quorum consensus for a node-role startup and
// returns the close function (nil when quorum is disabled).
func startQuorumForNode(cfg config.NodeConfig, agent *nodeagent.Agent) func() {
	if !cfg.QuorumEnabled {
		return nil
	}
	quorum, err := startQuorumConsensus(cfg, agent)
	if err != nil {
		fatalf("failed to start quorum consensus: %v", err)
	}
	return func() {
		if err := quorum.Close(); err != nil {
			logging.Errorf("main", "quorum consensus shutdown: %v", err)
		}
	}
}

// startQuorumForBoth starts quorum consensus for a both-role startup, wires
// it into the orchestrator server, and returns the close function.
func startQuorumForBoth(rc *runtimeConfig, srv *orchestrator.Server, nodeCfg config.NodeConfig, agent *nodeagent.Agent) func() {
	if !nodeCfg.QuorumEnabled {
		return nil
	}
	quorum, err := startQuorumConsensus(nodeCfg, agent)
	if err != nil {
		fatalf("failed to start quorum consensus: %v", err)
	}
	if err := srv.SetQuorumMembership(quorum, agent.ID(), agent); err != nil {
		fatalf("failed to configure quorum membership: %v", err)
	}
	if err := srv.ReconcileQuorumMembership(rc.runCtx); err != nil {
		fatalf("failed to reconcile quorum membership: %v", err)
	}
	return func() {
		if err := quorum.Close(); err != nil {
			logging.Errorf("main", "quorum consensus shutdown: %v", err)
		}
	}
}

// startNodeFailover loads the orchestrator config for failover, validates it,
// and starts the failover coordinator. The orchestrator config is also written
// back into runtimeSettings.Harness for persistence. It returns the coordinator
// and the resolved orchestrator config (the central-update runner reads its
// manifest URL from this config).
func startNodeFailover(rc *runtimeConfig, agent *nodeagent.Agent, nodeDiscovery *discovery.Listener, nodeCfg config.NodeConfig) (*failoverCoordinator, config.OrchestratorConfig) {
	opts := rc.opts
	orchCfg := loadOrchestratorConfig(opts.orchestratorConfigPath, opts.orchestratorListenAddr, opts.noDiscovery)
	applyOrchConfigOverrides(&orchCfg, opts)
	orchCfg.Normalize()
	opts.runtimeSettings.Harness = stringPointer(orchCfg.Harness)
	if err := orchCfg.Validate(); err != nil {
		exitConfigValidation(err)
	}
	if nodeCfg.DiscoveryHMACSecret != orchCfg.DiscoveryHMACSecret {
		fatal("node and orchestrator discovery_hmac_secret must match for failover")
	}
	failover := newFailoverCoordinator(agent, nodeDiscovery, orchCfg, nodeCfg.ListenAddr)
	agent.SetCancellableElectionStarter(failover.StartElectionContext)
	return failover, orchCfg
}

// configureNodeUpgradeGate wires the agent's upgrade-requester callback so
// that peer and central update requests are gated by the resolved policy and
// forwarded through the shared upgrade-request channel.
func configureNodeUpgradeGate(agent *nodeagent.Agent, opts *startupOptions) {
	peerEnabled := opts.allowPeerUpdates && !opts.noPeerUpdates
	centralEnabled := opts.allowCentralUpdates && !opts.noCentralUpdates
	agent.SetUpgradeRequester(func(ctx context.Context, request selfupdate.UpgradeRequest) error {
		if request.PeerID != "" && !peerEnabled {
			return selfupdate.ErrPeerUpdatesDisabled
		}
		if request.Central != nil && !centralEnabled {
			return selfupdate.ErrCentralUpdatesDisabled
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case opts.upgradeRequests <- request:
			return nil
		default:
			return selfupdate.ErrUpgradeInProgress
		}
	})
}

// applyNodeConfigOverrides applies CLI flag overrides to a loaded node config.
func applyNodeConfigOverrides(cfg *config.NodeConfig, opts *startupOptions) {
	if opts.pairingPIN != "" {
		cfg.PairingPIN = opts.pairingPIN
	}
	if opts.orchestratorFingerprint != "" {
		cfg.OrchestratorFingerprint = opts.orchestratorFingerprint
	}
	if opts.memoryPath != "" {
		cfg.MemoryPath = opts.memoryPath
	}
	if opts.trayMode != "" {
		cfg.TrayMode = opts.trayMode
	}
	cfg.Normalize()
	cfg.AutoOpenBrowser = resolveAutoOpenBrowser(cfg.AutoOpenBrowser, opts.savedAutoOpenBrowser, opts.explicitFlags, opts.noBrowser, opts.autoOpenBrowser)
	cfg.DiscoveryEnabled = resolveDiscoveryEnabled(cfg.DiscoveryEnabled, opts.savedDiscoveryEnabled, opts.explicitFlags, opts.noDiscovery, opts.enableDiscovery)
}

// applyOrchConfigOverrides applies CLI flag overrides to a loaded orchestrator config.
func applyOrchConfigOverrides(cfg *config.OrchestratorConfig, opts *startupOptions) {
	if opts.harness != "" {
		cfg.Harness = opts.harness
	}
	if opts.memoryPath != "" {
		cfg.MemoryPath = opts.memoryPath
	}
	if opts.trayMode != "" {
		cfg.TrayMode = opts.trayMode
	}
	cfg.Normalize()
	cfg.AutoOpenBrowser = resolveAutoOpenBrowser(cfg.AutoOpenBrowser, opts.savedAutoOpenBrowser, opts.explicitFlags, opts.noBrowser, opts.autoOpenBrowser)
	cfg.DiscoveryEnabled = resolveDiscoveryEnabled(cfg.DiscoveryEnabled, opts.savedDiscoveryEnabled, opts.explicitFlags, opts.noDiscovery, opts.enableDiscovery)
}
