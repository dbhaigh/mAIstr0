package selfupdate

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
)

func TestRestartArgsStripsDeferredCleanupFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{name: "no flags", args: []string{"--role", "node"}, want: []string{"--role", "node"}},
		{name: "separate cleanup flag", args: []string{"--role", "-cleanup-peer-update", "staged", "node"}, want: []string{"--role", "node"}},
		{name: "double dash cleanup flag", args: []string{"--cleanup-peer-update", "staged"}, want: []string{}},
		{name: "equals cleanup value", args: []string{"--role", "--cleanup-peer-update=staged", "node"}, want: []string{"--role", "node"}},
		{name: "single dash equals value", args: []string{"-cleanup-peer-update=staged"}, want: []string{}},
		{name: "trailing cleanup flag", args: []string{"node", "-cleanup-peer-update"}, want: []string{"node"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := RestartArgs(test.args)
			if strings.Join(got, " ") != strings.Join(test.want, " ") || (len(got) == 0) != (len(test.want) == 0) {
				t.Fatalf("RestartArgs(%q) = %q, want %q", test.args, got, test.want)
			}
		})
	}
}

func TestCleanupRefusesPathsOutsideStagedImage(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), ".maistr0-update-stranger")
	if err := os.WriteFile(outside, []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		path string
	}{
		{name: "different directory", path: outside},
		{name: "missing staged prefix", path: filepath.Join(filepath.Dir(executable), "stranded-image")},
		{name: "running executable", path: executable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := Cleanup(test.path); err == nil {
				t.Fatal("cleanup outside the staged peer image was accepted")
			}
		})
	}
}

func TestCleanupRemovesStagedImageBesideExecutable(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(filepath.Dir(executable), ".maistr0-update-crashtest")
	if err := os.WriteFile(staged, []byte("stale helper"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Cleanup(staged); err != nil {
		t.Fatalf("staged image cleanup failed: %v", err)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged image still present: %v", err)
	}
	// Cleanup is idempotent for an already-removed staged image.
	if err := Cleanup(staged); err != nil {
		t.Fatalf("second cleanup failed: %v", err)
	}
}

func TestCleanupPendingRecoversStagedJobAfterCrash(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// No marker means there is nothing to recover.
	if err := CleanupPending(executable); err != nil {
		t.Fatalf("missing cleanup marker: %v", err)
	}

	staged := filepath.Join(filepath.Dir(executable), ".maistr0-update-crashed")
	if err := os.WriteFile(staged, []byte("crashed helper"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := writeDeferredCleanup(executable, staged); err != nil {
		t.Fatal(err)
	}
	if err := CleanupPending(executable); err != nil {
		t.Fatalf("crash recovery failed: %v", err)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged image survived recovery: %v", err)
	}
	if _, err := os.Stat(executable + ".peer-update-cleanup"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleanup marker survived recovery: %v", err)
	}

	if err := os.WriteFile(executable+".peer-update-cleanup", []byte("   \n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CleanupPending(executable); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty cleanup marker error = %v, want empty-marker rejection", err)
	}
	if err := os.Remove(executable + ".peer-update-cleanup"); err != nil {
		t.Fatal(err)
	}
}

func TestCentralUpdatePollSkipsWhenOrchestratorIsNotElected(t *testing.T) {
	publicKey, catalog := signedCentralCatalog(t, "9.0.1")
	retired := make(chan struct{})
	coordinator := &centralUpdateTestCoordinator{elected: false, nodesBehind: true, retired: retired}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(retired)
		_ = json.NewEncoder(w).Encode(catalog)
	}))
	defer server.Close()
	options := CentralUpdateOptions{
		ManifestURL:        server.URL + "/latest.json",
		PublisherPublicKey: publicKey,
		Distribution:       Distribution{Executable: filepath.Join(t.TempDir(), "maistr0"), Version: "9.0.0"},
		Client:             server.Client(),
		Coordinator:        func() CentralUpdateCoordinator { return coordinator },
		QueueSelfUpdate: func(context.Context, UpgradeRequest) error {
			t.Error("unelected orchestrator queued a self-update")
			return nil
		},
	}
	if err := pollCentralUpdate(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	if len(coordinator.broadcasts) != 0 {
		t.Fatalf("unelected orchestrator broadcast %+v", coordinator.broadcasts)
	}
	coordinator.elected = true
	if err := pollCentralUpdate(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(options.Distribution.Executable + ".central-update-pending"); !os.IsNotExist(err) {
		t.Fatalf("authority loss during fetch left a pending rollout: %v", err)
	}
}

func TestCentralUpdatePollRejectsTamperedPendingMarker(t *testing.T) {
	trustedKey, _ := signedCentralCatalog(t, "9.0.1")
	_, attackerCatalog := signedCentralCatalog(t, "9.0.1")
	executable := filepath.Join(t.TempDir(), "maistr0")
	pendingPath := executable + ".central-update-pending"
	update := CentralUpdateRequest{
		ManifestURL: "https://updates.example.test/latest.json",
		Catalog:     attackerCatalog,
	}
	if err := writePendingCentralUpdate(pendingPath, update); err != nil {
		t.Fatal(err)
	}
	coordinator := &centralUpdateTestCoordinator{elected: true, nodesBehind: true}
	options := CentralUpdateOptions{
		ManifestURL:        update.ManifestURL,
		PublisherPublicKey: trustedKey,
		Distribution:       Distribution{Executable: executable, Version: "9.0.0"},
		Coordinator:        func() CentralUpdateCoordinator { return coordinator },
		QueueSelfUpdate:    func(context.Context, UpgradeRequest) error { t.Error("tampered pending marker was queued"); return nil },
	}
	err := pollCentralUpdate(context.Background(), options)
	if err == nil || !strings.Contains(err.Error(), "verify pending central update file") {
		t.Fatalf("poll error = %v, want pending signature verification failure", err)
	}
}

func TestCentralUpdatePollDiscardsPendingMarkerForOtherURL(t *testing.T) {
	publicKey, catalog := signedCentralCatalog(t, "9.0.1")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(catalog)
	}))
	defer server.Close()
	executable := filepath.Join(t.TempDir(), "maistr0")
	pendingPath := executable + ".central-update-pending"
	stale := CentralUpdateRequest{
		ManifestURL: "https://previous.example.test/latest.json",
		Catalog:     catalog,
	}
	if err := writePendingCentralUpdate(pendingPath, stale); err != nil {
		t.Fatal(err)
	}
	coordinator := &centralUpdateTestCoordinator{elected: true, nodesBehind: false}
	var queued UpgradeRequest
	options := CentralUpdateOptions{
		ManifestURL:        server.URL + "/latest.json",
		PublisherPublicKey: publicKey,
		Distribution:       Distribution{Executable: executable, Version: "9.0.0"},
		Client:             server.Client(),
		Coordinator:        func() CentralUpdateCoordinator { return coordinator },
		QueueSelfUpdate: func(_ context.Context, request UpgradeRequest) error {
			queued = request
			return nil
		},
	}
	if err := pollCentralUpdate(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	if queued.Central == nil || queued.Central.ManifestURL != server.URL+"/latest.json" {
		t.Fatalf("queued request = %+v, want the current manifest URL", queued)
	}
	data, err := os.ReadFile(pendingPath)
	if err != nil {
		t.Fatal(err)
	}
	var persisted CentralUpdateRequest
	if err := json.Unmarshal(data, &persisted); err != nil || persisted.ManifestURL != server.URL+"/latest.json" {
		t.Fatalf("rewritten pending marker = %s, error %v", data, err)
	}
}

func TestCentralUpdatePollClearsSupersededPendingMarker(t *testing.T) {
	publicKey, catalog := signedCentralCatalog(t, "9.0.1")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(catalog)
	}))
	defer server.Close()
	executable := filepath.Join(t.TempDir(), "maistr0")
	pendingPath := executable + ".central-update-pending"
	stale := CentralUpdateRequest{ManifestURL: server.URL + "/latest.json", Catalog: catalog}
	if err := writePendingCentralUpdate(pendingPath, stale); err != nil {
		t.Fatal(err)
	}
	coordinator := &centralUpdateTestCoordinator{elected: true, nodesBehind: true}
	options := CentralUpdateOptions{
		ManifestURL:        server.URL + "/latest.json",
		PublisherPublicKey: publicKey,
		Distribution:       Distribution{Executable: executable, Version: "9.0.2"},
		Client:             server.Client(),
		Coordinator:        func() CentralUpdateCoordinator { return coordinator },
		QueueSelfUpdate: func(context.Context, UpgradeRequest) error {
			t.Error("superseded rollout queued a self-update")
			return nil
		},
	}
	if err := pollCentralUpdate(context.Background(), options); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(pendingPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("superseded pending marker remains: %v", err)
	}
	if len(coordinator.broadcasts) != 0 {
		t.Fatalf("superseded rollout broadcast %+v", coordinator.broadcasts)
	}
}

func TestPendingCentralUpdateMarkerRoundTripRejections(t *testing.T) {
	trustedKey, catalog := signedCentralCatalog(t, "9.0.1")
	path := filepath.Join(t.TempDir(), "maistr0.central-update-pending")

	if err := removePendingCentralUpdate(path); err != nil {
		t.Fatalf("removing an absent marker failed: %v", err)
	}
	missing, err := readPendingCentralUpdate(path, trustedKey)
	if err != nil || missing != nil {
		t.Fatalf("absent marker = (%v, %v), want (nil, nil)", missing, err)
	}

	if err := writePendingCentralUpdate(path, CentralUpdateRequest{
		ManifestURL: "http://updates.example.test/latest.json",
		Catalog:     catalog,
	}); err == nil {
		t.Fatal("pending marker with an insecure URL was accepted")
	}

	valid := CentralUpdateRequest{ManifestURL: "https://updates.example.test/latest.json", Catalog: catalog}
	if err := writePendingCentralUpdate(path, valid); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(mustJSON(t, valid), []byte(" {}")...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readPendingCentralUpdate(path, trustedKey); err == nil || !strings.Contains(err.Error(), "trailing JSON") {
		t.Fatalf("trailing JSON marker error = %v, want trailing JSON rejection", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRunCentralUpdatesValidatesOptionsAndStopsWithContext(t *testing.T) {
	publicKey, catalog := signedCentralCatalog(t, "9.0.1")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(catalog)
	}))
	defer server.Close()
	coordinator := &centralUpdateTestCoordinator{elected: true, nodesBehind: false}

	tests := []struct {
		name    string
		options CentralUpdateOptions
	}{
		{
			name: "invalid manifest URL",
			options: CentralUpdateOptions{
				ManifestURL:        "http://updates.example.test/latest.json",
				PublisherPublicKey: publicKey,
				Coordinator:        func() CentralUpdateCoordinator { return coordinator },
				QueueSelfUpdate:    func(context.Context, UpgradeRequest) error { t.Error("invalid URL still queued"); return nil },
			},
		},
		{
			name: "missing publisher key",
			options: CentralUpdateOptions{
				ManifestURL:     server.URL + "/latest.json",
				Coordinator:     func() CentralUpdateCoordinator { return coordinator },
				QueueSelfUpdate: func(context.Context, UpgradeRequest) error { t.Error("missing key still queued"); return nil },
			},
		},
		{
			name: "missing coordinator",
			options: CentralUpdateOptions{
				ManifestURL:        server.URL + "/latest.json",
				PublisherPublicKey: publicKey,
				QueueSelfUpdate:    func(context.Context, UpgradeRequest) error { t.Error("missing coordinator still queued"); return nil },
			},
		},
		{
			name: "missing upgrade queue",
			options: CentralUpdateOptions{
				ManifestURL:        server.URL + "/latest.json",
				PublisherPublicKey: publicKey,
				Coordinator:        func() CentralUpdateCoordinator { return coordinator },
			},
		},
		{
			name: "unlocatable installed executable",
			options: CentralUpdateOptions{
				ManifestURL:        server.URL + "/latest.json",
				PublisherPublicKey: publicKey,
				Coordinator:        func() CentralUpdateCoordinator { return coordinator },
				QueueSelfUpdate:    func(context.Context, UpgradeRequest) error { t.Error("missing distribution still queued"); return nil },
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			RunCentralUpdates(context.Background(), test.options)
		})
	}

	t.Run("queues self-update then stops on cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		executable := filepath.Join(t.TempDir(), "maistr0")
		queueCalls := 0
		options := CentralUpdateOptions{
			ManifestURL:        server.URL + "/latest.json",
			PublisherPublicKey: publicKey,
			PollInterval:       time.Hour,
			Distribution:       Distribution{Executable: executable, Version: "9.0.0"},
			Client:             server.Client(),
			Coordinator:        func() CentralUpdateCoordinator { return coordinator },
			QueueSelfUpdate: func(_ context.Context, request UpgradeRequest) error {
				queueCalls++
				if request.Central == nil || request.Central.Catalog.Version != catalog.Version {
					t.Errorf("queued request = %+v, want central release %s", request, catalog.Version)
				}
				cancel()
				return nil
			},
		}
		RunCentralUpdates(ctx, options)
		if queueCalls != 1 {
			t.Fatalf("self-update queue calls = %d, want 1", queueCalls)
		}
		if _, err := os.Stat(executable + ".central-update-pending"); err != nil {
			t.Fatalf("pending rollout marker was not persisted: %v", err)
		}
	})
}

func TestCentralArtifactDigestMismatchLeavesNothingStaged(t *testing.T) {
	if _, ok := centralCatalogFixture("9.0.0").Artifact(runtime.GOOS, runtime.GOARCH); !ok {
		t.Skipf("unsupported test host %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	fixture := buildReleaseFixture(t, "9.0.0")
	fixtureData, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	fixtureManifest, err := Inspect(fixture, "9.0.0")
	if err != nil {
		t.Fatal(err)
	}
	catalog := centralCatalogFixture("9.0.0")
	for i := range catalog.Artifacts {
		if catalog.Artifacts[i].OS == runtime.GOOS && catalog.Artifacts[i].Arch == runtime.GOARCH {
			catalog.Artifacts[i].SHA256 = strings.Repeat("0", 64)
			catalog.Artifacts[i].Size = fixtureManifest.Size
		}
	}
	if err := catalog.Sign(privateKey); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "latest.json") {
			_ = json.NewEncoder(w).Encode(catalog)
			return
		}
		_, _ = w.Write(fixtureData)
	}))
	defer server.Close()

	target := filepath.Join(t.TempDir(), "maistr0"+executableSuffix())
	update := CentralUpdateRequest{ManifestURL: server.URL + "/latest.json", Catalog: catalog}
	_, _, err = DownloadCentralArtifact(context.Background(), server.Client(), update, target, publicKey)
	if err == nil || !strings.Contains(err.Error(), "SHA256 mismatch") {
		t.Fatalf("DownloadCentralArtifact() error = %v, want digest mismatch", err)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".maistr0-central-update-") {
			t.Fatalf("digest mismatch left staged artifact %q", entry.Name())
		}
	}
}

func TestCentralArtifactSignatureFailureNeverDownloads(t *testing.T) {
	trustedKey, _ := signedCentralCatalog(t, "9.0.1")
	_, attackerCatalog := signedCentralCatalog(t, "9.0.1")
	target := filepath.Join(t.TempDir(), "maistr0"+executableSuffix())
	update := CentralUpdateRequest{
		ManifestURL: "https://updates.example.test/latest.json",
		Catalog:     attackerCatalog,
	}
	// The manifest URL is unreachable on purpose: signature verification must
	// fail before any network request is made.
	_, _, err := DownloadCentralArtifact(context.Background(), nil, update, target, trustedKey)
	if err == nil || !strings.Contains(err.Error(), "verify central update manifest") {
		t.Fatalf("DownloadCentralArtifact() error = %v, want signature verification failure", err)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("signature failure left files behind: %v", entries)
	}
}

func TestApplyCentralUpgradeFailsClosedBeforeRejoinAndRestart(t *testing.T) {
	trustedKey, trustedCatalog := signedCentralCatalog(t, "9.0.1")
	_, attackerCatalog := signedCentralCatalog(t, "9.0.1")
	executable := filepath.Join(t.TempDir(), "maistr0"+executableSuffix())
	distribution := Distribution{Executable: executable, Version: "9.0.0"}

	tests := []struct {
		name      string
		catalog   ReleaseCatalog
		keyConfig bool
		wantErr   string
	}{
		{
			name:    "publisher key not configured",
			catalog: trustedCatalog,
			wantErr: "central update publisher public key is not configured",
		},
		{
			name:      "catalog signed by another publisher",
			catalog:   attackerCatalog,
			keyConfig: true,
			wantErr:   "stage central update: verify central update manifest",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			Admission.Thaw()
			t.Cleanup(Admission.Thaw)
			prepareCalls := 0
			var statuses []cluster.UpgradeStatus
			source := func() Source {
				current := Source{
					ReportStatus: func(status cluster.UpgradeStatus) {
						statuses = append(statuses, status)
					},
					PrepareRejoin: func(context.Context) error {
						prepareCalls++
						return nil
					},
				}
				if test.keyConfig {
					current.CentralUpdatePublicKey = trustedKey
				}
				return current
			}
			err := applyRequestedUpgrade(
				context.Background(),
				UpgradeRequest{Central: &CentralUpdateRequest{
					ManifestURL: "https://updates.example.test/latest.json",
					Catalog:     test.catalog,
				}},
				distribution, source,
				func() bool { return true },
				func() { t.Error("central update failure triggered shutdown") },
				ControllerHandoff{},
			)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("applyRequestedUpgrade error = %v, want %q", err, test.wantErr)
			}
			if prepareCalls != 0 {
				t.Fatal("rejoin ticket was requested for a failed central update")
			}
			for _, status := range statuses {
				if status.State == "restarting" {
					t.Fatalf("central update failure began restarting: %+v", statuses)
				}
			}
			if len(statuses) == 0 || statuses[len(statuses)-1].State != "failed" {
				t.Fatalf("final upgrade status = %+v, want failed", statuses)
			}
			if !Admission.Freeze() {
				t.Fatal("central update failure left the admission gate unfrozen")
			}
		})
	}
}

func TestLaunchHelperRejectsVersionMismatchAndBadHandoffs(t *testing.T) {
	if testing.Short() {
		t.Skip("helper probe fixture builds an executable")
	}
	root := t.TempDir()
	staged := buildReleaseFixture(t, "9.0.1")
	target := filepath.Join(root, "maistr0"+executableSuffix())
	manifest := Manifest{Version: "9.0.1", OS: runtime.GOOS, Arch: runtime.GOARCH}

	manifest.Version = "9.0.2"
	err := LaunchHelper(target, staged, manifest, []string{"--role", "node"})
	if err == nil || !strings.Contains(err.Error(), "does not report the offered version") {
		t.Fatalf("LaunchHelper() error = %v, want version mismatch rejection", err)
	}
	manifest.Version = "9.0.1"

	tests := []struct {
		name    string
		handoff ControllerHandoff
		wantErr string
	}{
		{
			name:    "controller without restart arguments",
			handoff: ControllerHandoff{ControllerPID: 71},
			wantErr: "invalid controller update handoff",
		},
		{
			name:    "restart arguments without controller",
			handoff: ControllerHandoff{RestartArgs: []string{"controller", "run"}},
			wantErr: "controller restart details require a controller process",
		},
		{
			name:    "service-managed without controller",
			handoff: ControllerHandoff{ServiceManaged: true},
			wantErr: "controller restart details require a controller process",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := LaunchHelperWithControllerHandoff(target, staged, manifest, nil, test.handoff)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("LaunchHelperWithControllerHandoff() error = %v, want %q", err, test.wantErr)
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), ".maistr0-apply-") {
					t.Fatalf("rejected handoff left job file %q", entry.Name())
				}
			}
		})
	}
}

func TestDistributionServesManifestAndBinaryAndRejectsBadSidecars(t *testing.T) {
	if testing.Short() {
		t.Skip("distribution fixture builds an executable")
	}
	fixture := buildReleaseFixture(t, "9.0.1")
	distribution := Distribution{Executable: fixture, Version: "9.0.1"}
	manifest, err := Inspect(fixture, "9.0.1")
	if err != nil {
		t.Fatal(err)
	}
	sidecar := fixture + ".peer.json"

	t.Run("host platform manifest", func(t *testing.T) {
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest", nil))
		if response.Code != http.StatusOK {
			t.Fatalf("manifest status = %d, want 200", response.Code)
		}
		var served Manifest
		if err := json.Unmarshal(response.Body.Bytes(), &served); err != nil {
			t.Fatal(err)
		}
		if !sameArtifact(manifest, served) {
			t.Fatalf("served manifest = %+v, want %+v", served, manifest)
		}
	})

	t.Run("unsupported platform is not found", func(t *testing.T) {
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest?os=plan9&arch=amd64", nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("unsupported platform status = %d, want 404", response.Code)
		}
	})

	t.Run("missing cross-platform bundle is not found", func(t *testing.T) {
		target := struct{ os, arch string }{"linux", "amd64"}
		if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
			t.Skip("host platform bundle exists")
		}
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest?os="+target.os+"&arch="+target.arch, nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("missing bundle status = %d, want 404", response.Code)
		}
	})

	t.Run("binary download carries version header", func(t *testing.T) {
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
		if response.Code != http.StatusOK {
			t.Fatalf("binary status = %d, want 200", response.Code)
		}
		if got := response.Header().Get("X-Maistr0-Version"); got != "9.0.1" {
			t.Fatalf("X-Maistr0-Version = %q, want 9.0.1", got)
		}
	})

	t.Run("corrupt sidecar is rejected", func(t *testing.T) {
		if err := os.WriteFile(sidecar, []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest", nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("corrupt sidecar status = %d, want 404", response.Code)
		}
	})

	t.Run("mismatched sidecar is rejected", func(t *testing.T) {
		tampered := manifest
		tampered.SHA256 = strings.Repeat("f", 64)
		data, err := json.Marshal(tampered)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(sidecar, data, 0600); err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest", nil))
		if response.Code != http.StatusNotFound {
			t.Fatalf("mismatched sidecar status = %d, want 404", response.Code)
		}
	})

	t.Run("matching sidecar is served", func(t *testing.T) {
		data, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(sidecar, data, 0600); err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		distribution.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/manifest", nil))
		if response.Code != http.StatusOK {
			t.Fatalf("matching sidecar status = %d, want 200", response.Code)
		}
	})
	_ = os.Remove(sidecar)
}

func TestCurrentDistributionFailsForNonMaistr0TestBinary(t *testing.T) {
	// The test binary does not answer "-version" like a maistr0 release does,
	// so locating the installed distribution must fail closed.
	if _, err := CurrentDistribution(); err == nil {
		t.Fatal("CurrentDistribution() succeeded for a non-maistr0 executable")
	}
}

func TestRunUpgradeRequestsReportsLocatingExecutableFailure(t *testing.T) {
	run := func(t *testing.T, serve func(context.Context, func() Source, func() bool, func(), ControllerHandoff, <-chan UpgradeRequest, bool, bool)) {
		t.Helper()
		var statuses []cluster.UpgradeStatus
		source := func() Source {
			return Source{ReportStatus: func(status cluster.UpgradeStatus) {
				statuses = append(statuses, status)
			}}
		}
		serve(context.Background(), source, func() bool { return true }, func() {}, ControllerHandoff{}, make(chan UpgradeRequest), true, true)
		if len(statuses) == 0 {
			t.Fatal("no upgrade status was reported")
		}
		last := statuses[len(statuses)-1]
		if last.State != "failed" || last.Phase != "locating_executable" {
			t.Fatalf("final upgrade status = %+v, want locating_executable failure", last)
		}
	}
	t.Run("internal runner", func(t *testing.T) {
		run(t, runUpgradeRequests)
	})
	t.Run("exported wrapper", func(t *testing.T) {
		run(t, RunWithControllerHandoffAndRequestsAndCentralUpdates)
	})
}

func TestWaitForUpgradeIdleHonoursContextCancellation(t *testing.T) {
	Admission.Thaw()
	t.Cleanup(Admission.Thaw)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := waitForUpgradeIdle(ctx, func() bool { return false })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("waitForUpgradeIdle() error = %v, want context.Canceled", err)
	}
	if !Admission.Freeze() {
		t.Fatal("canceled idle wait left the admission gate frozen")
	}
}

func TestSigningKeyFileHelpersProduceVerifiableSignatures(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	keyPath := filepath.Join(root, "publisher.pem")
	der, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}

	t.Run("peer manifest", func(t *testing.T) {
		manifest := Manifest{Version: "9.0.1", OS: runtime.GOOS, Arch: runtime.GOARCH, SHA256: strings.Repeat("a", 64), Size: 1024}
		data, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(root, "manifest.json")
		if err := os.WriteFile(manifestPath, data, 0600); err != nil {
			t.Fatal(err)
		}
		signedKey, err := SignManifestFile(manifestPath, keyPath)
		if err != nil {
			t.Fatal(err)
		}
		if !signedKey.Equal(publicKey) {
			t.Fatal("SignManifestFile() returned the wrong publisher key")
		}
		signedData, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var signed Manifest
		if err := json.Unmarshal(signedData, &signed); err != nil {
			t.Fatal(err)
		}
		if err := signed.VerifySignature(publicKey); err != nil {
			t.Fatalf("signed manifest rejected: %v", err)
		}
	})

	t.Run("release catalog", func(t *testing.T) {
		catalog := centralCatalogFixture("9.0.1")
		data, err := json.Marshal(catalog)
		if err != nil {
			t.Fatal(err)
		}
		catalogPath := filepath.Join(root, "catalog.json")
		if err := os.WriteFile(catalogPath, data, 0600); err != nil {
			t.Fatal(err)
		}
		signedKey, err := SignReleaseCatalogFile(catalogPath, keyPath)
		if err != nil {
			t.Fatal(err)
		}
		if !signedKey.Equal(publicKey) {
			t.Fatal("SignReleaseCatalogFile() returned the wrong publisher key")
		}
		signedData, err := os.ReadFile(catalogPath)
		if err != nil {
			t.Fatal(err)
		}
		var signed ReleaseCatalog
		if err := json.Unmarshal(signedData, &signed); err != nil {
			t.Fatal(err)
		}
		if err := signed.VerifySignature(publicKey); err != nil {
			t.Fatalf("signed catalog rejected: %v", err)
		}
	})

	t.Run("missing key file", func(t *testing.T) {
		if _, err := SignManifestFile(filepath.Join(root, "manifest.json"), filepath.Join(root, "absent.pem")); err == nil {
			t.Fatal("missing signing key was accepted")
		}
	})

	t.Run("malformed key file", func(t *testing.T) {
		badKey := filepath.Join(root, "bad.pem")
		if err := os.WriteFile(badKey, []byte("not a key"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := SignReleaseCatalogFile(filepath.Join(root, "catalog.json"), badKey); err == nil {
			t.Fatal("malformed signing key was accepted")
		}
		wrongType := filepath.Join(root, "wrong-type.pem")
		if err := os.WriteFile(wrongType, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := SignManifestFile(filepath.Join(root, "manifest.json"), wrongType); err == nil {
			t.Fatal("non-private-key PEM was accepted")
		}
	})

	t.Run("non-ed25519 key", func(t *testing.T) {
		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(ecKey)
		if err != nil {
			t.Fatal(err)
		}
		ecKeyPath := filepath.Join(root, "ecdsa.pem")
		if err := os.WriteFile(ecKeyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		_, err = SignManifestFile(filepath.Join(root, "manifest.json"), ecKeyPath)
		if err == nil || !strings.Contains(err.Error(), "not Ed25519") {
			t.Fatalf("SignManifestFile() error = %v, want non-Ed25519 rejection", err)
		}
	})
}
