package main

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/trayapp"
)

// exitProcess is a variable seam over os.Exit so lifecycle tests can observe
// exit behavior without terminating the test binary.
var exitProcess = os.Exit

// dashboardOpenDelay is the startup grace period before the dashboard is
// auto-opened in the default browser.
const dashboardOpenDelay = 750 * time.Millisecond

// applyDisplayOverrides resolves the tray mode and dashboard auto-open state
// after a role has started. An explicit --tray-mode flag overrides the role's
// resolved mode, and --no-browser always suppresses the dashboard.
func applyDisplayOverrides(rs *roleStartup, trayModeOverride string, noBrowser bool) {
	if trayModeOverride != "" {
		rs.effectiveTrayMode = trayModeOverride
	}
	if noBrowser {
		rs.autoOpen = false
	}
}

// openDashboardAfterDelay opens the dashboard in the default browser once the
// startup grace period elapses, unless the runtime context is cancelled first.
func openDashboardAfterDelay(runCtx context.Context, dashboardURL string) {
	go func() {
		if background.Wait(runCtx, dashboardOpenDelay) {
			openBrowser(dashboardURL)
		}
	}()
}

// runTrayPresence starts the system tray presence for the resolved role and
// blocks until the tray reports quit.
func runTrayPresence(rs *roleStartup, role, logFilePath string, quit func()) {
	trayapp.Run(trayapp.Options{
		Title:        "mAIstr0 (" + role + ")",
		Mode:         rs.effectiveTrayMode,
		DashboardURL: rs.dashboardURL,
		LogFilePath:  logFilePath,
		LogDirectory: filepath.Dir(logFilePath),
		OnQuit:       quit,
	})
}
