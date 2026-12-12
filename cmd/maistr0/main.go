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
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/fileguard"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/selfupdate"
	"github.com/maistr0/maistr0/internal/trayapp"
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
	runtimeSettings := &opts.runtimeSettings
	explicitFlags := opts.explicitFlags
	savedAutoOpenBrowser := opts.savedAutoOpenBrowser
	savedDiscoveryEnabled := opts.savedDiscoveryEnabled
	controllerRestartArgs := opts.controllerRestart
	// Aliases into the resolved options so the composition body below keeps
	// reading as flag-pointer usage; mutation through these writes back to opts.
	nodeConfigPath := &opts.nodeConfigPath
	orchConfigPath := &opts.orchestratorConfigPath
	nodeListenAddr := &opts.nodeListenAddr
	orchListenAddr := &opts.orchestratorListenAddr
	orchestratorAddr := &opts.orchestratorAddr
	pairingPIN := &opts.pairingPIN
	orchestratorFingerprint := &opts.orchestratorFingerprint
	trayMode := &opts.trayMode
	noBrowser := &opts.noBrowser
	autoOpenBrowser := &opts.autoOpenBrowser
	noDiscovery := &opts.noDiscovery
	enableDiscovery := &opts.enableDiscovery
	harness := &opts.harness
	memoryPath := &opts.memoryPath
	runtimeConfigPath := &opts.runtimeConfigPath
	allowPeerUpdates := &opts.allowPeerUpdates
	noPeerUpdates := &opts.noPeerUpdates
	allowCentralUpdates := &opts.allowCentralUpdates
	noCentralUpdates := &opts.noCentralUpdates
	hostControlAddr := &opts.hostControlAddr
	hostControllerPID := &opts.hostControllerPID
	hostControllerManaged := &opts.hostControllerManaged

	// Record the effective post-merge values before any early exit so that
	// later persistence writes the resolved settings (not pre-merge defaults).
	opts.recordEffectiveSettings()

	// Resolve early-exit jobs (peer-update apply/cleanup, diagnostics, print-config)
	// before logging is configured. Returns true when the process must exit.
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

	role := &opts.role
	if *role == "auto" && opts.orchestratorAddr != "" {
		*role = "node"
	}

	runCtx, stopRuntime := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopRuntime()
	preferActiveOrchestrator := *role == "auto"
	var electionOrchCfg config.OrchestratorConfig
	var electionNodeCfg config.NodeConfig
	if *role == "auto" || *role == "orchestrator" || *role == "both" {
		electionOrchCfg = loadOrchestratorConfig(*orchConfigPath, *orchListenAddr, *noDiscovery)
		if *harness != "" {
			electionOrchCfg.Harness = *harness
		}
		if *memoryPath != "" {
			electionOrchCfg.MemoryPath = *memoryPath
		}
		if *trayMode != "" {
			electionOrchCfg.TrayMode = *trayMode
		}
		electionOrchCfg.Normalize()
		electionOrchCfg.AutoOpenBrowser = resolveAutoOpenBrowser(electionOrchCfg.AutoOpenBrowser, savedAutoOpenBrowser, explicitFlags, *noBrowser, *autoOpenBrowser)
		electionOrchCfg.DiscoveryEnabled = resolveDiscoveryEnabled(electionOrchCfg.DiscoveryEnabled, savedDiscoveryEnabled, explicitFlags, *noDiscovery, *enableDiscovery)
		if err := electionOrchCfg.Validate(); err != nil {
			exitConfigValidation(err)
		}
		if err := logging.SetLevel(electionOrchCfg.LogLevel); err != nil {
			fatalf("configure log level: %v", err)
		}
		electionNodeCfg = loadNodeConfig(*nodeConfigPath, *nodeListenAddr, *orchestratorAddr, *noDiscovery)
		if *pairingPIN != "" {
			electionNodeCfg.PairingPIN = *pairingPIN
		}
		if *orchestratorFingerprint != "" {
			electionNodeCfg.OrchestratorFingerprint = *orchestratorFingerprint
		}
		if *memoryPath != "" {
			electionNodeCfg.MemoryPath = *memoryPath
		}
		if *trayMode != "" {
			electionNodeCfg.TrayMode = *trayMode
		}
		electionNodeCfg.Normalize()
		electionNodeCfg.AutoOpenBrowser = resolveAutoOpenBrowser(electionNodeCfg.AutoOpenBrowser, savedAutoOpenBrowser, explicitFlags, *noBrowser, *autoOpenBrowser)
		electionNodeCfg.DiscoveryEnabled = resolveDiscoveryEnabled(electionNodeCfg.DiscoveryEnabled, savedDiscoveryEnabled, explicitFlags, *noDiscovery, *enableDiscovery)
		if err := electionNodeCfg.Validate(); err != nil {
			exitConfigValidation(err)
		}
		if electionNodeCfg.QuorumEnabled {
			if err := checkQuorumStartup(electionNodeCfg); err != nil {
				fatal(err.Error())
			}
			quorumState, err := consensus.InspectCluster(
				nodeagent.ConsensusDataDir(electionNodeCfg.NodeID, electionNodeCfg.MemoryPath),
				electionNodeCfg.NodeID,
			)
			if err != nil {
				fatalf("inspect quorum enrollment: %v", err)
			}
			if quorumState.JoinIntent != nil && *role != "node" {
				fatal("an enrolled non-bootstrap voter must start with --role=node; only the bootstrap voter may host the orchestrator")
			}
			if *role == "auto" || *role == "orchestrator" {
				*role = "both"
			}
			if *role != "node" &&
				(!electionOrchCfg.ProtectedIdentity || electionOrchCfg.OrchestratorID == "") {
				fatal("quorum-enabled combined role requires protected_identity and a stable orchestrator_id in the orchestrator config")
			}
			logging.Infof("main", "main: quorum mode skips LAN election; serving read-only until voter admission and authority fencing are complete")
		} else {
			if electionOrchCfg.DiscoveryHMACSecret != electionNodeCfg.DiscoveryHMACSecret {
				fatal("node and orchestrator discovery_hmac_secret must match in auto or both roles")
			}
			candidateID := electionOrchCfg.OrchestratorID
			if candidateID == "" {
				candidateID = "orchestrator-" + discovery.OutboundIP()
			}
			candidateAddress, err := discovery.DefaultAdvertisedAddress(electionOrchCfg.ListenAddr)
			if err != nil {
				fatalf("cannot determine orchestrator candidate address: %v", err)
			}
			candidate := discovery.Announcement{
				Role: "candidate", ID: candidateID,
				PeerAddr: candidateAddress,
				Score:    cluster.SelfScore(hardware.Detect()),
			}
			probe := discovery.ListenWithSecret(electionOrchCfg.DiscoveryHMACKey(), candidate.ID)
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
						ann.PeerAddr = discovery.AdvertisedAddressOnInterface(ann.PeerAddr, electionOrchCfg.ListenAddr, local)
						return ann
					}, 250*time.Millisecond, stop, electionOrchCfg.DiscoveryHMACKey())
			}()
			logging.Infof("main", "main: checking for an active orchestrator and startup candidates for %s", startupElectionWindow)
			started := background.Wait(runCtx, startupElectionWindow)
			close(stop)
			<-beaconDone
			peers := probe.Snapshot()
			finalDiscoveryHealth := probe.Health()
			probe.Close()
			if !started {
				return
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
				*orchestratorAddr = winner.PeerAddr
				*role = "node"
			} else {
				logging.Infof("main", "main: elected orchestrator for this cluster; starting local node worker")
				*role = "both"
			}
		}
	}

	var dashboardURL, effectiveTrayMode string
	var autoOpen bool
	var closeOrchestrator func()
	var closeNode func()
	var closeQuorumConsensus func()
	var updateNode *nodeagent.Agent
	var updateOrchestrator *orchestrator.Server
	var updateFailover *failoverCoordinator
	var updatePublisherKey []byte
	var centralUpdatePublisherKey []byte
	upgradeRequests := make(chan selfupdate.UpgradeRequest, 1)
	peerUpdatesEnabled := *allowPeerUpdates && !*noPeerUpdates
	centralUpdatesEnabled := *allowCentralUpdates && !*noCentralUpdates
	configureNodeUpgrade := func(agent *nodeagent.Agent) {
		agent.SetUpgradeRequester(func(ctx context.Context, request selfupdate.UpgradeRequest) error {
			if request.PeerID != "" && !peerUpdatesEnabled {
				return selfupdate.ErrPeerUpdatesDisabled
			}
			if request.Central != nil && !centralUpdatesEnabled {
				return selfupdate.ErrCentralUpdatesDisabled
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case upgradeRequests <- request:
				return nil
			default:
				return selfupdate.ErrUpgradeInProgress
			}
		})
	}
	sensitiveFilePaths := []string{logFilePath}

	switch *role {
	case "node":
		cfg := loadNodeConfig(*nodeConfigPath, *nodeListenAddr, *orchestratorAddr, *noDiscovery)
		if *pairingPIN != "" {
			cfg.PairingPIN = *pairingPIN
		}
		if *orchestratorFingerprint != "" {
			cfg.OrchestratorFingerprint = *orchestratorFingerprint
		}
		if *memoryPath != "" {
			cfg.MemoryPath = *memoryPath
		}
		if *trayMode != "" {
			cfg.TrayMode = *trayMode
		}
		cfg.Normalize()
		cfg.AutoOpenBrowser = resolveAutoOpenBrowser(cfg.AutoOpenBrowser, savedAutoOpenBrowser, explicitFlags, *noBrowser, *autoOpenBrowser)
		cfg.DiscoveryEnabled = resolveDiscoveryEnabled(cfg.DiscoveryEnabled, savedDiscoveryEnabled, explicitFlags, *noDiscovery, *enableDiscovery)
		cfg.ControlAddress = *hostControlAddr
		if err := cfg.Validate(); err != nil {
			exitConfigValidation(err)
		}
		if err := checkQuorumStartup(cfg); err != nil {
			fatal(err.Error())
		}
		runtimeSettings.AutoOpenBrowser = boolPointer(cfg.AutoOpenBrowser)
		runtimeSettings.DiscoveryEnabled = boolPointer(cfg.DiscoveryEnabled)
		runtimeSettings.TrayMode = stringPointer(cfg.TrayMode)
		runtimeSettings.Harness = stringPointer(config.DefaultOrchestratorConfig().Harness)
		updatePublisherKey = cfg.TrustedPeerUpdatePublicKey()
		centralUpdatePublisherKey = cfg.TrustedCentralUpdatePublicKey()
		if err := logging.SetLevel(cfg.LogLevel); err != nil {
			fatalf("configure log level: %v", err)
		}
		agent, err := nodeagent.NewWithPersistentTasks(cfg)
		if err != nil {
			fatalf("failed to open node task history: %v", err)
		}
		agent.SetRuntimeSettings(*runtimeConfigPath, *runtimeSettings)
		agent.SetShutdownHandler(stopRuntime)
		configureNodeUpgrade(agent)
		if err := agent.InitializeIdentity(); err != nil {
			fatalf("failed to initialize node identity: %v", err)
		}
		if cfg.QuorumEnabled {
			quorum, err := startQuorumConsensus(cfg, agent)
			if err != nil {
				fatalf("failed to start quorum consensus: %v", err)
			}
			closeQuorumConsensus = func() {
				if err := quorum.Close(); err != nil {
					logging.Errorf("main", "quorum consensus shutdown: %v", err)
				}
			}
		}
		sensitiveFilePaths = append(sensitiveFilePaths, agent.IdentityPath())
		updateNode = agent
		var nodeDiscovery *discovery.Listener
		if cfg.DiscoveryEnabled && !cfg.QuorumEnabled {
			nodeDiscovery = discovery.ListenWithSecret(cfg.DiscoveryHMACKey(), agent.ID())
			agent.SetDiscovery(nodeDiscovery)

			orchCfg := loadOrchestratorConfig(*orchConfigPath, *orchListenAddr, *noDiscovery)
			if *harness != "" {
				orchCfg.Harness = *harness
			}
			if *memoryPath != "" {
				orchCfg.MemoryPath = *memoryPath
			}
			if *trayMode != "" {
				orchCfg.TrayMode = *trayMode
			}
			orchCfg.Normalize()
			runtimeSettings.Harness = stringPointer(orchCfg.Harness)
			if err := orchCfg.Validate(); err != nil {
				exitConfigValidation(err)
			}
			electionOrchCfg = orchCfg
			if cfg.DiscoveryHMACSecret != orchCfg.DiscoveryHMACSecret {
				fatal("node and orchestrator discovery_hmac_secret must match for failover")
			}
			failover := newFailoverCoordinator(agent, nodeDiscovery, orchCfg, cfg.ListenAddr)
			updateFailover = failover
			agent.SetCancellableElectionStarter(failover.StartElectionContext)
			closeOrchestrator = func() {
				if err := failover.Close(); err != nil {
					logging.Errorf("main", "promoted orchestrator shutdown: %v", err)
				}
			}
		}
		closeNode = func() {
			if nodeDiscovery != nil {
				nodeDiscovery.Close()
			}
			if err := agent.Close(); err != nil {
				logging.Errorf("main", "node shutdown: %v", err)
			}
		}
		dashboardURL = localURL(cfg.ListenAddr)
		effectiveTrayMode, autoOpen = cfg.TrayMode, cfg.AutoOpenBrowser
		go runNode(agent)

	case "both":
		orchCfg := electionOrchCfg
		nodeCfg := electionNodeCfg
		runtimeSettings.AutoOpenBrowser = boolPointer(orchCfg.AutoOpenBrowser)
		runtimeSettings.DiscoveryEnabled = boolPointer(orchCfg.DiscoveryEnabled)
		runtimeSettings.TrayMode = stringPointer(orchCfg.TrayMode)
		runtimeSettings.Harness = stringPointer(orchCfg.Harness)
		updatePublisherKey = nodeCfg.TrustedPeerUpdatePublicKey()
		centralUpdatePublisherKey = nodeCfg.TrustedCentralUpdatePublicKey()

		// The local worker must register with this process's orchestrator,
		// regardless of any saved or command-line node address.
		nodeCfg.OrchestratorAddr = "https://" + discovery.OutboundIP() + portSuffix(orchCfg.ListenAddr)
		nodeCfg.ControlAddress = *hostControlAddr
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
		requirePairingVerification := runtimeSettings.RequirePairingVerification != nil &&
			*runtimeSettings.RequirePairingVerification
		srv.SetPairingVerificationRequired(requirePairingVerification)
		updateOrchestrator = srv
		closeOrchestrator = func() {
			if err := srv.Close(); err != nil {
				logging.Errorf("main", "orchestrator shutdown: %v", err)
			}
		}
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
		agent.SetRuntimeSettings(*runtimeConfigPath, *runtimeSettings)
		srv.SetPairingPolicyUpdater(agent.SetPairingVerificationRequired)
		agent.SetShutdownHandler(stopRuntime)
		configureNodeUpgrade(agent)
		updateNode = agent
		closeNode = func() {
			if err := agent.Close(); err != nil {
				logging.Errorf("main", "node shutdown: %v", err)
			}
		}
		if err := srv.InitializeIdentity(); err != nil {
			fatalf("failed to initialize orchestrator identity: %v", err)
		}
		if err := agent.InitializeIdentity(); err != nil {
			fatalf("failed to initialize node identity: %v", err)
		}
		if nodeCfg.QuorumEnabled {
			quorum, err := startQuorumConsensus(nodeCfg, agent)
			if err != nil {
				fatalf("failed to start quorum consensus: %v", err)
			}
			if err := srv.SetQuorumMembership(quorum, agent.ID(), agent); err != nil {
				fatalf("failed to configure quorum membership: %v", err)
			}
			if err := srv.ReconcileQuorumMembership(runCtx); err != nil {
				fatalf("failed to reconcile quorum membership: %v", err)
			}
			closeQuorumConsensus = func() {
				if err := quorum.Close(); err != nil {
					logging.Errorf("main", "quorum consensus shutdown: %v", err)
				}
			}
		}
		sensitiveFilePaths = append(sensitiveFilePaths, srv.IdentityPath(), agent.IdentityPath())
		orchestratorCertificate, err := srv.IdentityCertificate()
		if err != nil {
			fatalf("failed to read orchestrator identity: %v", err)
		}
		nodeCertificate, err := agent.IdentityCertificate()
		if err != nil {
			fatalf("failed to read node identity: %v", err)
		}
		if err := agent.PairLocalOrchestrator(srv.SelfID(), orchestratorCertificate, nodeCfg.OrchestratorAddr); err != nil {
			fatalf("failed to pair local node with orchestrator: %v", err)
		}
		if err := srv.TrustPeer(agent.ID(), nodeCertificate); err != nil {
			fatalf("failed to pair orchestrator with local node: %v", err)
		}

		// A single process running both roles must share one UDP discovery
		// socket instead of each binding its own (which would conflict).
		// This is only used to find *other* peers on the LAN now.
		if !nodeCfg.QuorumEnabled && (orchCfg.DiscoveryEnabled || nodeCfg.DiscoveryEnabled) {
			shared := discovery.ListenWithSecret(orchCfg.DiscoveryHMACKey(), srv.SelfID(), agent.ID())
			if err := shared.WaitReady(2 * time.Second); err != nil {
				shared.Close()
				fatalf("cannot start cluster discovery: %v", err)
			}
			srv.SetDiscovery(shared)
			agent.SetDiscovery(shared)
		}

		dashboardURL = localURL(orchCfg.ListenAddr)
		effectiveTrayMode, autoOpen = orchCfg.TrayMode, orchCfg.AutoOpenBrowser
		go runNode(agent)
		go runOrchestrator(srv, orchCfg.ListenAddr)

	default:
		fatalf("unknown --role %q (want orchestrator, node, or both)", *role)
	}

	warnSensitiveFileACLs(sensitiveFilePaths...)

	if *trayMode != "" {
		effectiveTrayMode = *trayMode
	}
	if *noBrowser {
		autoOpen = false
	}

	if autoOpen {
		go func() {
			if background.Wait(runCtx, 750*time.Millisecond) {
				openBrowser(dashboardURL)
			}
		}()
	}

	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			stopRuntime()
			if closeQuorumConsensus != nil {
				closeQuorumConsensus()
			}
			if closeNode != nil {
				closeNode()
			}
			if closeOrchestrator != nil {
				closeOrchestrator()
			}
		})
		os.Exit(0)
	}
	updaterDone := make(chan struct{})
	if updateNode != nil {
		go func() {
			defer close(updaterDone)
			selfupdate.RunWithControllerHandoffAndRequestsAndCentralUpdates(runCtx, func() selfupdate.Source {
				source := updateNode.UpdateSource()
				source.PublisherPublicKey = updatePublisherKey
				source.CentralUpdatePublicKey = centralUpdatePublisherKey
				if updateOrchestrator != nil {
					source.Peers = append(source.Peers, updateOrchestrator.UpdateSource().Peers...)
				} else if updateFailover != nil {
					if promoted := updateFailover.ActiveOrchestrator(); promoted != nil {
						source.Peers = append(source.Peers, promoted.UpdateSource().Peers...)
					}
				}
				return source
			}, func() bool {
				return updateNode.UpdateIdle() &&
					(updateOrchestrator == nil || updateOrchestrator.UpdateIdle()) &&
					(updateFailover == nil || updateFailover.UpdateIdle())
			}, shutdown, selfupdate.ControllerHandoff{
				ControllerPID:  *hostControllerPID,
				ServiceManaged: *hostControllerManaged,
				RestartArgs:    controllerRestartArgs,
			}, upgradeRequests, peerUpdatesEnabled, centralUpdatesEnabled)
		}()
	} else {
		close(updaterDone)
	}
	centralUpdateDone := make(chan struct{})
	if centralUpdatesEnabled && (updateOrchestrator != nil || updateFailover != nil) &&
		electionOrchCfg.UpdateManifestURL != "" {
		go func() {
			defer close(centralUpdateDone)
			selfupdate.RunCentralUpdates(runCtx, selfupdate.CentralUpdateOptions{
				ManifestURL:        electionOrchCfg.UpdateManifestURL,
				PublisherPublicKey: centralUpdatePublisherKey,
				Coordinator: func() selfupdate.CentralUpdateCoordinator {
					if updateOrchestrator != nil && updateOrchestrator.Elected() {
						return updateOrchestrator
					}
					if updateFailover != nil {
						return updateFailover.ActiveOrchestrator()
					}
					return nil
				},
				QueueSelfUpdate: func(ctx context.Context, request selfupdate.UpgradeRequest) error {
					request.Completion = make(chan error, 1)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case upgradeRequests <- request:
					default:
						return selfupdate.ErrUpgradeInProgress
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case err := <-request.Completion:
						return err
					}
				},
			})
		}()
	} else {
		close(centralUpdateDone)
		if centralUpdatesEnabled && (updateOrchestrator != nil || updateFailover != nil) &&
			electionOrchCfg.UpdateManifestURL == "" {
			logging.Errorf("update", "central updates are enabled but update_manifest_url is not configured")
		}
	}
	quit := func() {
		stopRuntime()
		<-updaterDone
		<-centralUpdateDone
		shutdown()
	}
	go func() {
		<-runCtx.Done()
		quit()
	}()
	if *hostControlAddr != "" {
		<-runCtx.Done()
		return
	}
	trayapp.Run(trayapp.Options{
		Title:        "mAIstr0 (" + *role + ")",
		Mode:         effectiveTrayMode,
		DashboardURL: dashboardURL,
		LogFilePath:  logFilePath,
		LogDirectory: filepath.Dir(logFilePath),
		OnQuit:       quit,
	})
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
