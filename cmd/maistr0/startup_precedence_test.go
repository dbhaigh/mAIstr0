package main

import (
	"encoding/json"
	"flag"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
)

// parseStartupOptionsForTest runs parseStartupOptions against a fresh
// flag.CommandLine (the same swap pattern runMainForTest uses) with an
// optional persisted runtime-settings file. It never exercises exit paths:
// saved settings are always valid and no one-shot flags are set.
func parseStartupOptionsForTest(t *testing.T, settings *config.RuntimeSettings, args ...string) startupOptions {
	t.Helper()
	path := filepath.Join(t.TempDir(), "runtime.json")
	if settings != nil {
		data, err := json.Marshal(settings)
		if err != nil {
			t.Fatalf("marshal runtime settings: %v", err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("write runtime settings: %v", err)
		}
	}
	argv := append([]string{"-runtime-config", path}, args...)

	prevArgs, prevCommandLine := os.Args, flag.CommandLine
	t.Cleanup(func() {
		os.Args, flag.CommandLine = prevArgs, prevCommandLine
	})
	os.Args = append([]string{"maistr0"}, argv...)
	flag.CommandLine = flag.NewFlagSet("maistr0", flag.ContinueOnError)
	flag.CommandLine.SetOutput(io.Discard)
	return parseStartupOptions(argv)
}

func sp(value string) *string { return &value }
func bp(value bool) *bool     { return &value }

type precedenceCase struct {
	name  string
	saved *config.RuntimeSettings
	args  []string
	want  func(t *testing.T, opts startupOptions)
}

func wantStrings(want map[string]string) func(*testing.T, startupOptions) {
	return func(t *testing.T, opts startupOptions) {
		t.Helper()
		got := map[string]string{
			"role":                   opts.role,
			"nodeConfigPath":         opts.nodeConfigPath,
			"orchestratorConfigPath": opts.orchestratorConfigPath,
			"nodeListenAddr":         opts.nodeListenAddr,
			"orchestratorListenAddr": opts.orchestratorListenAddr,
			"orchestratorAddr":       opts.orchestratorAddr,
			"trayMode":               opts.trayMode,
			"harness":                opts.harness,
			"memoryPath":             opts.memoryPath,
		}
		for field, expected := range want {
			if got[field] != expected {
				t.Errorf("%s = %q, want %q", field, got[field], expected)
			}
		}
	}
}

func wantBools(want map[string]bool) func(*testing.T, startupOptions) {
	return func(t *testing.T, opts startupOptions) {
		t.Helper()
		got := map[string]bool{
			"noBrowser":                opts.noBrowser,
			"autoOpenBrowser":          opts.autoOpenBrowser,
			"noDiscovery":              opts.noDiscovery,
			"enableDiscovery":          opts.enableDiscovery,
			"noPeerUpdates":            opts.noPeerUpdates,
			"allowPeerUpdates":         opts.allowPeerUpdates,
			"noCentralUpdates":         opts.noCentralUpdates,
			"allowCentralUpdates":      opts.allowCentralUpdates,
			"browserEnabledOverride":   opts.browserEnabledOverride,
			"discoveryEnabledOverride": opts.discoveryEnabledOverride,
		}
		for field, expected := range want {
			if got[field] != expected {
				t.Errorf("%s = %v, want %v", field, got[field], expected)
			}
		}
	}
}

func TestStartupPrecedenceMatrix(t *testing.T) {
	cases := []precedenceCase{
		{
			name:  "defaults with no settings file",
			saved: nil,
			args:  nil,
			want: func(t *testing.T, opts startupOptions) {
				wantStrings(map[string]string{
					"role": "auto", "nodeConfigPath": "", "orchestratorConfigPath": "",
					"nodeListenAddr": "", "orchestratorListenAddr": "", "orchestratorAddr": "",
					"trayMode": "", "harness": "", "memoryPath": "",
				})(t, opts)
				wantBools(map[string]bool{
					"noBrowser": false, "autoOpenBrowser": false,
					"noDiscovery": false, "enableDiscovery": false,
					"noPeerUpdates": false, "allowPeerUpdates": false,
					"noCentralUpdates": false, "allowCentralUpdates": false,
					"browserEnabledOverride": false, "discoveryEnabledOverride": false,
				})(t, opts)
			},
		},

		// Saved-setting-only: each persisted value applies when no flag given.
		{name: "saved role applies", saved: &config.RuntimeSettings{Role: sp("node")},
			want: wantStrings(map[string]string{"role": "node"})},
		{name: "saved node-config applies", saved: &config.RuntimeSettings{NodeConfigPath: sp("saved-node.json")},
			want: wantStrings(map[string]string{"nodeConfigPath": "saved-node.json"})},
		{name: "saved orchestrator-config applies", saved: &config.RuntimeSettings{OrchestratorConfigPath: sp("saved-orch.json")},
			want: wantStrings(map[string]string{"orchestratorConfigPath": "saved-orch.json"})},
		{name: "saved node-listen applies", saved: &config.RuntimeSettings{NodeListenAddr: sp(":7451")},
			want: wantStrings(map[string]string{"nodeListenAddr": ":7451"})},
		{name: "saved orchestrator-listen applies", saved: &config.RuntimeSettings{OrchestratorListenAddr: sp(":7450")},
			want: wantStrings(map[string]string{"orchestratorListenAddr": ":7450"})},
		{name: "saved orchestrator-addr applies", saved: &config.RuntimeSettings{OrchestratorAddr: sp("10.0.0.5:7450")},
			want: wantStrings(map[string]string{"orchestratorAddr": "10.0.0.5:7450"})},
		{name: "saved tray-mode applies", saved: &config.RuntimeSettings{TrayMode: sp("hidden")},
			want: wantStrings(map[string]string{"trayMode": "hidden"})},
		{name: "saved harness applies", saved: &config.RuntimeSettings{Harness: sp("codex")},
			want: wantStrings(map[string]string{"harness": "codex"})},
		{name: "saved memory-path applies", saved: &config.RuntimeSettings{MemoryPath: sp("saved-memory.db")},
			want: wantStrings(map[string]string{"memoryPath": "saved-memory.db"})},
		{name: "saved allow-peer-updates applies", saved: &config.RuntimeSettings{AllowPeerUpdates: bp(true)},
			want: wantBools(map[string]bool{"allowPeerUpdates": true, "noPeerUpdates": false})},
		{name: "saved no-peer-updates applies", saved: &config.RuntimeSettings{NoPeerUpdates: bp(true)},
			want: wantBools(map[string]bool{"noPeerUpdates": true, "allowPeerUpdates": false})},
		{name: "saved allow-central-updates applies", saved: &config.RuntimeSettings{AllowCentralUpdates: bp(true)},
			want: wantBools(map[string]bool{"allowCentralUpdates": true, "noCentralUpdates": false})},
		{name: "saved no-central-updates applies", saved: &config.RuntimeSettings{NoCentralUpdates: bp(true)},
			want: wantBools(map[string]bool{"noCentralUpdates": true, "allowCentralUpdates": false})},
		{name: "saved auto-open-browser true applies", saved: &config.RuntimeSettings{AutoOpenBrowser: bp(true)},
			want: wantBools(map[string]bool{"noBrowser": false, "browserEnabledOverride": true})},
		{name: "saved auto-open-browser false applies", saved: &config.RuntimeSettings{AutoOpenBrowser: bp(false)},
			want: wantBools(map[string]bool{"noBrowser": true, "browserEnabledOverride": false})},
		{name: "saved discovery-enabled true applies", saved: &config.RuntimeSettings{DiscoveryEnabled: bp(true)},
			want: wantBools(map[string]bool{"noDiscovery": false, "discoveryEnabledOverride": true})},
		{name: "saved discovery-enabled false applies", saved: &config.RuntimeSettings{DiscoveryEnabled: bp(false)},
			want: wantBools(map[string]bool{"noDiscovery": true, "discoveryEnabledOverride": false})},

		// Explicit flag wins over saved setting.
		{name: "role flag beats saved", saved: &config.RuntimeSettings{Role: sp("node")}, args: []string{"-role", "both"},
			want: wantStrings(map[string]string{"role": "both"})},
		{name: "node-config flag beats saved", saved: &config.RuntimeSettings{NodeConfigPath: sp("saved-node.json")}, args: []string{"-node-config", "flag-node.json"},
			want: wantStrings(map[string]string{"nodeConfigPath": "flag-node.json"})},
		{name: "orchestrator-config flag beats saved", saved: &config.RuntimeSettings{OrchestratorConfigPath: sp("saved-orch.json")}, args: []string{"-orchestrator-config", "flag-orch.json"},
			want: wantStrings(map[string]string{"orchestratorConfigPath": "flag-orch.json"})},
		{name: "node-listen flag beats saved", saved: &config.RuntimeSettings{NodeListenAddr: sp(":7451")}, args: []string{"-node-listen", ":9001"},
			want: wantStrings(map[string]string{"nodeListenAddr": ":9001"})},
		{name: "orchestrator-listen flag beats saved", saved: &config.RuntimeSettings{OrchestratorListenAddr: sp(":7450")}, args: []string{"-orchestrator-listen", ":9002"},
			want: wantStrings(map[string]string{"orchestratorListenAddr": ":9002"})},
		{name: "orchestrator-addr flag beats saved", saved: &config.RuntimeSettings{OrchestratorAddr: sp("10.0.0.5:7450")}, args: []string{"-orchestrator-addr", "10.0.0.9:7450"},
			want: wantStrings(map[string]string{"orchestratorAddr": "10.0.0.9:7450"})},
		{name: "tray-mode flag beats saved", saved: &config.RuntimeSettings{TrayMode: sp("hidden")}, args: []string{"-tray-mode", "taskbar"},
			want: wantStrings(map[string]string{"trayMode": "taskbar"})},
		{name: "harness flag beats saved", saved: &config.RuntimeSettings{Harness: sp("codex")}, args: []string{"-harness", "pi"},
			want: wantStrings(map[string]string{"harness": "pi"})},
		{name: "memory-path flag beats saved", saved: &config.RuntimeSettings{MemoryPath: sp("saved-memory.db")}, args: []string{"-memory-path", "flag-memory.db"},
			want: wantStrings(map[string]string{"memoryPath": "flag-memory.db"})},
		{name: "no-browser flag beats saved auto-open", saved: &config.RuntimeSettings{AutoOpenBrowser: bp(true)}, args: []string{"-no-browser"},
			want: wantBools(map[string]bool{"noBrowser": true, "browserEnabledOverride": false})},
		{name: "auto-open-browser flag beats saved no-browser", saved: &config.RuntimeSettings{AutoOpenBrowser: bp(false)}, args: []string{"-auto-open-browser"},
			want: wantBools(map[string]bool{"noBrowser": false, "autoOpenBrowser": true, "browserEnabledOverride": true})},
		{name: "no-discovery flag beats saved enable", saved: &config.RuntimeSettings{DiscoveryEnabled: bp(true)}, args: []string{"-no-discovery"},
			want: wantBools(map[string]bool{"noDiscovery": true, "discoveryEnabledOverride": false})},
		{name: "enable-discovery flag beats saved disable", saved: &config.RuntimeSettings{DiscoveryEnabled: bp(false)}, args: []string{"-enable-discovery"},
			want: wantBools(map[string]bool{"noDiscovery": false, "enableDiscovery": true, "discoveryEnabledOverride": true})},

		// Conflicting flags: the code's documented resolution when both
		// directions of a pair are passed, and flag-vs-saved for update pairs.
		{name: "no-browser plus auto-open-browser", saved: &config.RuntimeSettings{AutoOpenBrowser: bp(true)}, args: []string{"-no-browser", "-auto-open-browser"},
			want: func(t *testing.T, opts startupOptions) {
				// Both flags explicit: -no-browser sets noBrowser=true, the
				// saved-setting branch is skipped, and the auto-open branch
				// is skipped because no-browser is explicit, so the override
				// stays suppressed.
				wantBools(map[string]bool{"noBrowser": true, "autoOpenBrowser": true, "browserEnabledOverride": false})(t, opts)
			}},
		{name: "no-discovery plus enable-discovery", saved: &config.RuntimeSettings{DiscoveryEnabled: bp(false)}, args: []string{"-no-discovery", "-enable-discovery"},
			want: func(t *testing.T, opts startupOptions) {
				// Both flags explicit: -no-discovery sets noDiscovery=true,
				// the saved-setting and enable-discovery branches are
				// skipped, so the override stays suppressed.
				wantBools(map[string]bool{"noDiscovery": true, "enableDiscovery": true, "discoveryEnabledOverride": false})(t, opts)
			}},
		{name: "allow-peer-updates flag beats saved no-peer-updates", saved: &config.RuntimeSettings{NoPeerUpdates: bp(true)}, args: []string{"-allow-peer-updates"},
			want: wantBools(map[string]bool{"noPeerUpdates": true, "allowPeerUpdates": true})},
		// Update pairs: the merge does not cross-exclude — a saved value for
		// the non-explicit direction still applies while the explicit flag
		// also applies.
		{name: "no-peer-updates flag with saved allow-peer-updates", saved: &config.RuntimeSettings{AllowPeerUpdates: bp(true)}, args: []string{"-no-peer-updates"},
			want: wantBools(map[string]bool{"allowPeerUpdates": true, "noPeerUpdates": true})},
		{name: "allow-central-updates flag beats saved no-central-updates", saved: &config.RuntimeSettings{NoCentralUpdates: bp(true)}, args: []string{"-allow-central-updates"},
			want: wantBools(map[string]bool{"noCentralUpdates": true, "allowCentralUpdates": true})},
		{name: "no-central-updates flag with saved allow-central-updates", saved: &config.RuntimeSettings{AllowCentralUpdates: bp(true)}, args: []string{"-no-central-updates"},
			want: wantBools(map[string]bool{"allowCentralUpdates": true, "noCentralUpdates": true})},
		{name: "allow and no peer-updates both explicit", saved: nil, args: []string{"-allow-peer-updates", "-no-peer-updates"},
			want: wantBools(map[string]bool{"allowPeerUpdates": true, "noPeerUpdates": true})},
		{name: "allow and no central-updates both explicit", saved: nil, args: []string{"-allow-central-updates", "-no-central-updates"},
			want: wantBools(map[string]bool{"allowCentralUpdates": true, "noCentralUpdates": true})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := parseStartupOptionsForTest(t, tc.saved, tc.args...)
			tc.want(t, opts)
		})
	}
}
