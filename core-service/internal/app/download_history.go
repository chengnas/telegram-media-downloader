package app

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/botnick/telegram-media-downloader/core-service/internal/download"
	"github.com/botnick/telegram-media-downloader/core-service/internal/engine"
)

func rememberDownloadHistory(cfg map[string]any) bool {
	dl, _ := cfg["download"].(map[string]any)
	return dl["rememberHistory"] == true
}

// A successful backfill is required before enabling receipts, including the
// first ingest after restarting with an already enabled configuration. Failures
// are retryable, rather than permanently cached by sync.Once.
func (a *App) ensureDownloadHistory(ctx context.Context, force bool) error {
	a.downloadHistoryMu.Lock()
	defer a.downloadHistoryMu.Unlock()
	if a.downloadHistoryReady && !force {
		return nil
	}
	if _, err := a.library.BackfillHistory(ctx); err != nil {
		return errors.New("download history backfill failed; history has not been enabled")
	}
	a.downloadHistoryReady = true
	return nil
}

// Read the live config rather than a monitor/queue snapshot. Explicit pasted
// URLs (also used by per-message repairs) bypass receipts; scans never do.
func (a *App) prepareDownloadHistory(ctx context.Context, item *download.Item) error {
	a.configMu.Lock()
	defer a.configMu.Unlock()
	cfg, err := a.config.Load(ctx)
	if err != nil {
		return errors.New("download history configuration read failed")
	}
	item.RememberHistory = rememberDownloadHistory(cfg)
	item.BypassHistory = engine.Origin(ctx) == "url"
	if item.RememberHistory {
		return a.ensureDownloadHistory(ctx, false)
	}
	return nil
}

func registerDownloadHistoryRoutes(mux *http.ServeMux, a *App) {
	mux.Handle("GET /api/download-history", a.requireAdmin(http.HandlerFunc(a.handleDownloadHistory)))
	mux.Handle("GET /api/download-history/export", a.requireAdmin(http.HandlerFunc(a.handleExportDownloadHistory)))
	mux.Handle("POST /api/download-history/backfill", a.requireAdmin(http.HandlerFunc(a.handleBackfillDownloadHistory)))
}

func (a *App) writeDownloadHistoryStatus(w http.ResponseWriter, r *http.Request, status download.HistoryStatus) {
	cfg, err := a.config.Load(r.Context())
	if err != nil {
		writeJSONError(w, 500, "config read failed")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, struct {
		Enabled bool `json:"enabled"`
		download.HistoryStatus
	}{rememberDownloadHistory(cfg), status})
}

func (a *App) handleDownloadHistory(w http.ResponseWriter, r *http.Request) {
	status, err := a.library.HistoryStatus(r.Context())
	if err != nil {
		writeJSONError(w, 500, "download history read failed")
		return
	}
	a.writeDownloadHistoryStatus(w, r, status)
}

func (a *App) handleBackfillDownloadHistory(w http.ResponseWriter, r *http.Request) {
	// No client path, import, deletion or download parameters are accepted.
	a.downloadHistoryMu.Lock()
	status, err := a.library.BackfillHistory(r.Context())
	if err == nil {
		a.downloadHistoryReady = true
	}
	a.downloadHistoryMu.Unlock()
	if err != nil {
		writeJSONError(w, 500, "download history backfill failed")
		return
	}
	a.writeDownloadHistoryStatus(w, r, status)
}

func (a *App) handleExportDownloadHistory(w http.ResponseWriter, r *http.Request) {
	// Stage the export so failures cannot produce a successful partial attachment,
	// without holding the entire ledger in RAM. The temporary file is private.
	f, err := os.CreateTemp("", "tgdl-download-history-*.ndjson")
	if err != nil {
		writeJSONError(w, 500, "download history export failed")
		return
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = a.library.ExportHistory(r.Context(), f); err != nil {
		writeJSONError(w, 500, "download history export failed")
		return
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		writeJSONError(w, 500, "download history export failed")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="download-history.ndjson"`)
	w.Header().Set("Cache-Control", "no-store")
	_, _ = io.Copy(w, f)
}
