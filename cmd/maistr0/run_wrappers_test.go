package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/version"
)

// TestMain answers -version like the shipped CLI so the test binary can serve
// as an executable distribution target: nodeagent.Run resolves the running
// executable's version through selfupdate.CurrentDistribution.
// Scan all args (not just os.Args[1]) because go test injects framework flags
// before the -version probe arrives. Write to os.Stdout explicitly: the built-in
// print goes to stderr, but selfupdate.executableVersion reads stdout only.
func TestMain(m *testing.M) {
	for _, arg := range os.Args[1:] {
		if arg == "-version" {
			_, _ = fmt.Fprintln(os.Stdout, "maistr0 "+version.String())
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

// freeTestAddr reserves then releases a loopback port so a served check can
// distinguish "listening" from a port another process already holds.
func freeTestAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func awaitListening(t *testing.T, address string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server at %s never began listening", address)
}

func nodeFixtureConfig(t *testing.T, listenAddr string) config.NodeConfig {
	t.Helper()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "run-node"
	cfg.ListenAddr = listenAddr
	cfg.AdvertiseAddr = "https://127.0.0.1:7451"
	cfg.DiscoveryEnabled = false
	cfg.AutoOpenBrowser = false
	cfg.MemoryPath = filepath.Join(t.TempDir(), "node.db")
	return cfg
}

func awaitClosed(t *testing.T, address string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
		if err != nil {
			return
		}
		_ = conn.Close()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server at %s still listening after shutdown", address)
}

// TestRunNodeServesUntilClosed covers the composition wrapper's success path:
// the agent serves on its listen address, and a clean external Close stops it
// without the wrapper taking the process down via fatalf.
func TestRunNodeServesUntilClosed(t *testing.T) {
	address := freeTestAddr(t)
	agent, err := nodeagent.New(nodeFixtureConfig(t, address))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runNode(agent)
	}()
	t.Cleanup(func() {
		if closeErr := agent.Close(); closeErr != nil {
			t.Errorf("close node agent: %v", closeErr)
		}
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("runNode did not return after the agent closed")
		}
		awaitClosed(t, address)
	})
	awaitListening(t, address)
}

// TestRunOrchestratorServesUntilClosed covers the composition wrapper's
// success path: the orchestrator serves, and a clean external Close stops it
// without the wrapper taking the process down via fatalf.
func TestRunOrchestratorServesUntilClosed(t *testing.T) {
	address := freeTestAddr(t)
	cfg := config.DefaultOrchestratorConfig()
	cfg.Mode = config.OrchestratorModeMinimal
	cfg.ListenAddr = address
	cfg.MemoryPath = filepath.Join(t.TempDir(), "orchestrator.db")
	server, err := orchestrator.NewWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Config validation requires discovery to stay enabled, but the runtime
	// flag can be turned off after construction so Run never binds the shared
	// LAN discovery port.
	server.SetDiscoveryEnabled(false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runOrchestrator(server, address)
	}()
	t.Cleanup(func() {
		if closeErr := server.Close(); closeErr != nil {
			t.Errorf("close orchestrator: %v", closeErr)
		}
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("runOrchestrator did not return after the server closed")
		}
		awaitClosed(t, address)
	})
	awaitListening(t, address)
}

// The fatalf exit paths terminate the process, so they are exercised through
// subprocess helpers mirroring the exitConfigValidation test pattern.

const runNodeHelper = "MAISTR0_TEST_RUN_NODE_FAILS"
const runOrchestratorHelper = "MAISTR0_TEST_RUN_ORCHESTRATOR_FAILS"

func TestRunNodeFailingAgentExitsOne(t *testing.T) {
	if os.Getenv(runNodeHelper) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRunNodeFailingAgentExitsOne$")
		cmd.Env = append(os.Environ(), runNodeHelper+"=1")
		output, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("helper exit error = %v (output: %s)", err, output)
		}
		if code := exitErr.ExitCode(); code != 1 {
			t.Fatalf("exit code = %d, want 1 (output: %s)", code, output)
		}
		if !strings.Contains(string(output), "node agent stopped:") {
			t.Fatalf("helper output missing node agent failure: %s", output)
		}
		return
	}

	// Occupy the configured listen port so the otherwise-valid fixture fails
	// inside Agent.Run at bind time; a config that fails validation at
	// construction never reaches the wrapper.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fatal("reserve failing listen address: ", err)
	}
	defer func() { _ = listener.Close() }()
	agent, err := nodeagent.New(nodeFixtureConfig(t, listener.Addr().String()))
	if err != nil {
		fatal("build failing node fixture: ", err)
	}
	runNode(agent)
}

func TestRunOrchestratorFailingServerExitsOne(t *testing.T) {
	if os.Getenv(runOrchestratorHelper) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRunOrchestratorFailingServerExitsOne$")
		cmd.Env = append(os.Environ(), runOrchestratorHelper+"=1")
		output, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("helper exit error = %v (output: %s)", err, output)
		}
		if code := exitErr.ExitCode(); code != 1 {
			t.Fatalf("exit code = %d, want 1 (output: %s)", code, output)
		}
		if !strings.Contains(string(output), "orchestrator server stopped:") {
			t.Fatalf("helper output missing orchestrator failure: %s", output)
		}
		return
	}

	// Occupy a loopback port so the otherwise-valid fixture fails inside
	// Server.Run at bind time; an invalid address would fail config
	// validation at construction instead and never reach the wrapper.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fatal("reserve failing listen address: ", err)
	}
	defer func() { _ = listener.Close() }()
	cfg := config.DefaultOrchestratorConfig()
	cfg.Mode = config.OrchestratorModeMinimal
	cfg.ListenAddr = listener.Addr().String()
	cfg.MemoryPath = filepath.Join(t.TempDir(), "orchestrator.db")
	server, err := orchestrator.NewWithConfig(cfg)
	if err != nil {
		fatal("build failing orchestrator fixture: ", err)
	}
	server.SetDiscoveryEnabled(false)
	runOrchestrator(server, cfg.ListenAddr)
}
