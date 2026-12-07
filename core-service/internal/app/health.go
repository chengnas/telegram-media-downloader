package app

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"
)

// handleHealth answers Docker's healthcheck (wget /health, 5s timeout) with
// real checks instead of a constant "ok". Any failed check turns the whole
// endpoint into a 503 so the container is marked unhealthy and autoheal can
// restart it:
//
//   - database: the single writer answers a ping and PRAGMA quick_check
//     passes (a corrupt database must not report healthy);
//   - engine: the monitor controller answers Status (its state is reported
//     as information only — monitoring off is a normal state, not a failure);
//   - downloadsDir: the download volume exists, so a missing bind mount is
//     caught at health-check time instead of at the first download.
func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	checks := map[string]any{}
	healthy := true
	fail := func(name string, err error) {
		healthy = false
		checks[name] = map[string]any{"ok": false, "error": err.Error()}
	}
	if a == nil || a.db == nil || a.db.Writer == nil || a.db.Reader == nil {
		fail("database", errHealthNoDB)
	} else {
		if err := a.db.Writer.PingContext(ctx); err != nil {
			fail("database", err)
		} else if err := a.db.Reader.PingContext(ctx); err != nil {
			fail("database", err)
		} else if err := a.db.Writer.QueryRowContext(ctx, `SELECT 1`).Scan(new(int)); err != nil {
			fail("database", err)
		} else if err := quickCheck(ctx, a.db.Writer); err != nil {
			fail("database", err)
		} else {
			checks["database"] = map[string]any{"ok": true}
		}
	}
	if a != nil && a.monitor != nil {
		if status, err := a.monitor.Status(ctx); err != nil {
			fail("engine", err)
		} else {
			checks["engine"] = map[string]any{"ok": true, "state": status["state"]}
		}
	} else {
		checks["engine"] = map[string]any{"ok": true, "state": "unavailable"}
	}
	if a != nil {
		if info, err := os.Stat(a.downloadsDir); err != nil {
			fail("downloadsDir", err)
		} else if !info.IsDir() {
			fail("downloadsDir", errHealthNotDir)
		} else {
			checks["downloadsDir"] = map[string]any{"ok": true}
		}
	}
	status := http.StatusOK
	if !healthy {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"ok": healthy, "service": "tgdl-server", "checks": checks})
}

var (
	errHealthNoDB   = errors.New("database is not configured")
	errHealthNotDir = errors.New("downloads path is not a directory")
)
