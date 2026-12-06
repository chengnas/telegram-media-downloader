package app

import (
	"net/http"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
)

// handleAPISpace uses the same catalog accounting as disk rotation when a cap
// is set; without a cap it reports free bytes on the download volume.
func (a *App) handleAPISpace(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	cfg, err := a.config.Load(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "space unavailable")
		return
	}
	dm, _ := effectiveConfig(cfg)["diskManagement"].(map[string]any)
	capBytes := parseDiskSize(dm["maxTotalSize"])
	if capBytes > 0 {
		used, err := a.catalogBytes(r.Context())
		if err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, "space unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"remaining": max(int64(0), capBytes-used), "source": "limit"})
		return
	}
	free, err := backup.FreeBytes(a.downloadsDir)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "space unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"remaining": free, "source": "filesystem"})
}
