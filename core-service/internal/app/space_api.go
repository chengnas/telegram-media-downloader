package app

import (
	"context"
	"net/http"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
)

// spaceInfo is the single remaining-space accounting used by the space
// endpoint and the stats push, so both report the same number.
//
//   - With a cap, the library must fit both under the cap and on the disk:
//     remaining is min(cap - used, filesystem free). capRemaining and
//     filesystemFree are reported alongside so the dashboard can tell the
//     two limits apart ("cap reached" vs "disk full").
//   - Without a cap only the filesystem limits the library.
//   - "used" is max(DB catalog total, on-disk scan of the downloads
//     directory), so in-progress .part files and uncatalogued files count
//     against the cap; diskUsageBytes is the raw scan (see usedBytes).
//
// Source names the limit that actually binds the remaining figure: "limit"
// only when the cap leaves less room than the disk, "filesystem" whenever
// the disk is the tighter constraint (including the no-cap case). The
// tooltip must never claim "remaining under the configured limit" while
// the number is really the disk's free space.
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
	used, onDisk, err := a.usedBytes(ctx)
	if err != nil {
		return spaceInfo{}, err
	}
	info.UsedBytes = used
	info.DiskUsageBytes = onDisk
	info.CapRemaining = max(int64(0), capBytes-used)
	info.Remaining = min(info.CapRemaining, int64(free))
	// The source is whichever limit binds the remaining figure, not
	// merely "a cap is set": with a generous cap the disk is the real
	// constraint and the tooltip must say so.
	if info.CapRemaining <= int64(free) {
		info.Source = "limit"
	} else {
		info.Source = "filesystem"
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
