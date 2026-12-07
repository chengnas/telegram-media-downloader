package app

import (
	"context"
	"net/http"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
)

// spaceInfo is the single remaining-space accounting used by the space
// endpoint and the stats push, so both report the same number.
//
//   - With a cap, remaining is the lesser of cap remaining and filesystem free.
//   - Without a cap only the filesystem limits the library.
//   - "used" is max(DB catalog total, on-disk scan of the downloads
//     directory), so in-progress .part files and uncatalogued files count
//     against the cap; diskUsageBytes is the raw scan (see usedBytes).
//
// Source identifies whether the figure comes from the cap or filesystem.
type spaceInfo struct {
	Remaining      int64  `json:"remaining"`
	Source         string `json:"source"`
	CapBytes       int64  `json:"capBytes"`
	UsedBytes      int64  `json:"usedBytes"`
	DiskUsageBytes int64  `json:"diskUsageBytes"`
	CapRemaining   int64  `json:"capRemaining"`
	FilesystemFree int64  `json:"filesystemFree"`
}

func (a *App) remainingSpace(ctx context.Context) (spaceInfo, error) {
	cfg, err := a.config.Load(ctx)
	if err != nil {
		return spaceInfo{}, err
	}
	dm, _ := effectiveConfig(cfg)["diskManagement"].(map[string]any)
	capBytes := parseDiskSize(dm["maxTotalSize"])
	free, err := backup.FreeBytes(a.downloadsDir)
	if err != nil {
		return spaceInfo{}, err
	}
	info := spaceInfo{CapBytes: capBytes, FilesystemFree: int64(free), Source: "filesystem", Remaining: int64(free)}
	if capBytes <= 0 {
		return info, nil
	}
	catalog, err := a.catalogBytesContext(ctx)
	if err != nil {
		return spaceInfo{}, err
	}
	onDisk, err := a.diskUsageBytes(ctx)
	if err != nil {
		return spaceInfo{}, err
	}
	used := max(catalog, onDisk)
	info.UsedBytes = used
	info.DiskUsageBytes = onDisk
	info.CapRemaining = max(int64(0), capBytes-used)
	if info.CapRemaining <= info.FilesystemFree {
		info.Remaining = info.CapRemaining
		info.Source = "limit"
	}
	return info, nil
}

// handleAPISpace uses the same catalog accounting as disk rotation when a cap
// is set; without a cap it reports free bytes on the download volume.
func (a *App) handleAPISpace(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	info, err := a.remainingSpace(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "space unavailable")
		return
	}
	writeJSON(w, http.StatusOK, info)
}
