package app

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
)

// Daily SQLite snapshot: once a day the server takes a VACUUM INTO snapshot
// of db.sqlite into <dataDir>/backups (label "daily"), verifies it with
// PRAGMA quick_check, and prunes older copies down to the retained count.
//
// The snapshot is never a file copy of the live database: db.sqlite runs in
// WAL mode, so cp/rsync of db.sqlite (and its -wal/-shm sidecars) produces
// an inconsistent image. See the backup package comment.
//
// Config (backup.dailySnapshot): enabled (default true) and retain
// (default 7, clamped to 1..30). The loop re-reads config on every check,
// so toggling it takes effect without a restart.
const (
	dailySnapshotLabel         = "daily"
	dailySnapshotDefaultRetain = 7
	dailySnapshotInterval      = 24 * time.Hour
)

// dailySnapshotFirstDelay is the first check after start; tests shorten it.
var dailySnapshotFirstDelay = time.Minute

type dailySnapshotSettings struct {
	enabled bool
	retain  int
}

func dailySnapshotConfig(cfg map[string]any) dailySnapshotSettings {
	set := dailySnapshotSettings{enabled: true, retain: dailySnapshotDefaultRetain}
	b, _ := cfg["backup"].(map[string]any)
	d, _ := b["dailySnapshot"].(map[string]any)
	if v, ok := d["enabled"]; ok {
		set.enabled = v == true
	}
	if n := int(number(d["retain"], float64(dailySnapshotDefaultRetain))); n >= 1 {
		set.retain = min(n, 30)
	}
	return set
}

func (a *App) runDailySnapshot(ctx context.Context) {
	timer := time.NewTimer(dailySnapshotFirstDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		a.maybeDailySnapshot(ctx)
		timer.Reset(time.Hour)
	}
}

// maybeDailySnapshot takes a snapshot when the newest daily copy is older
// than a day (or there is none). It is a no-op otherwise, so a restart
// never produces a duplicate.
func (a *App) maybeDailySnapshot(ctx context.Context) {
	a.maybeDailySnapshotWithVerify(ctx, backup.Verify)
}

func (a *App) maybeDailySnapshotWithVerify(ctx context.Context, verify func(context.Context, string) error) {
	cfg, err := a.config.Load(ctx)
	if err != nil {
		return
	}
	set := dailySnapshotConfig(effectiveConfig(cfg))
	if !set.enabled {
		return
	}
	dir := filepath.Join(a.dataDir, "backups")
	latest, err := latestDailySnapshot(dir)
	if err != nil {
		return
	}
	if !latest.IsZero() && time.Since(latest) < dailySnapshotInterval {
		return
	}
	started := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	// Keep unverified copies out of the daily namespace: a verification
	// failure (or a crash before verification) must not suppress hourly
	// retries or allow pruning to remove the last known-good backup.
	var result backup.Result
	var runErr error
	verified := false
	pruned := 0
	if runErr = os.MkdirAll(dir, 0o700); runErr == nil {
		var pending string
		pending, runErr = os.MkdirTemp(dir, ".daily-pending-")
		if runErr == nil {
			defer os.RemoveAll(pending)
			result, runErr = backup.Snapshot(runCtx, a.db.Writer, pending, dailySnapshotLabel)
			if runErr == nil {
				runErr = verify(runCtx, result.Path)
			}
			if runErr == nil {
				verified = true
				published := filepath.Join(dir, filepath.Base(result.Path))
				runErr = os.Rename(result.Path, published)
				if runErr == nil {
					result.Path = published
					pruned, runErr = backup.PruneSnapshots(dir, dailySnapshotLabel, set.retain)
				}
			}
		}
	}
	// Low-traffic vacuum: after the snapshot, while the server is already
	// doing maintenance, reclaim freelist pages. A vacuum failure never
	// fails the snapshot itself.
	vacuum, vacuumErr := a.maybeAutoVacuum(runCtx)
	if vacuumErr != nil && a.output != nil {
		fmt.Fprintf(a.output, "Daily incremental vacuum failed: %v\n", vacuumErr)
	}
	a.recordDailySnapshot(set, started, result, verified, pruned, vacuum, runErr)
	if runErr != nil && a.output != nil {
		// A failed snapshot must not fail the boot or the loop; the status
		// endpoint keeps the error until the next hourly retry succeeds.
		fmt.Fprintf(a.output, "Daily snapshot failed: %v\n", runErr)
	}
}

// latestDailySnapshot returns the newest daily snapshot's modification time,
// or the zero time when the directory holds none.
func latestDailySnapshot(dir string) (time.Time, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return time.Time{}, nil
		}
		return time.Time{}, err
	}
	var latest time.Time
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, dailySnapshotLabel+"-") || !strings.HasSuffix(name, ".sqlite") {
			continue
		}
		if info, err := entry.Info(); err == nil && info.ModTime().After(latest) {
			latest = info.ModTime()
		}
	}
	return latest, nil
}

// maybeAutoVacuum reclaims freelist pages with PRAGMA incremental_vacuum
// when the freelist is large (at least 1000 pages, ~4 MiB). It holds the
// single writer connection for one bounded statement and returns the page
// counts so the snapshot status records what was reclaimed. Legacy NONE
// databases are skipped with an explicit maintenance-required status: only an
// operator-scheduled full VACUUM can enable pointer maps, never this loop.
func (a *App) maybeAutoVacuum(ctx context.Context) (map[string]any, error) {
	conn, err := a.db.Writer.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var pageCount, freelist, pageSize int64
	if err := conn.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pageCount); err != nil {
		return nil, err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&freelist); err != nil {
		return nil, err
	}
	if err := conn.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err != nil {
		return nil, err
	}
	var autoVacuum int
	if err := conn.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&autoVacuum); err != nil {
		return nil, err
	}
	if autoVacuum != 2 {
		return map[string]any{"attempted": false, "autoVacuum": autoVacuum, "freelistPages": freelist, "reclaimedPages": 0, "maintenanceRequired": autoVacuum == 0, "reason": "auto_vacuum_not_incremental"}, nil
	}
	if freelist < 1000 {
		return map[string]any{"attempted": false, "autoVacuum": autoVacuum, "reason": "freelist_below_threshold", "freelistPages": freelist, "reclaimedPages": 0}, nil
	}
	// PRAGMA does not accept SQL bind parameters. Use a fixed page budget
	// rather than reclaiming an unbounded legacy freelist in one write lock.
	if _, err := conn.ExecContext(ctx, `PRAGMA incremental_vacuum(1000)`); err != nil {
		return nil, err
	}
	var afterPages int64
	if err := conn.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&afterPages); err != nil {
		return nil, err
	}
	reclaimed := max(int64(0), pageCount-afterPages)
	return map[string]any{"attempted": true, "autoVacuum": autoVacuum, "pageBudget": 1000, "freelistPages": freelist, "beforePages": pageCount, "afterPages": afterPages, "reclaimedPages": reclaimed, "reclaimedBytes": reclaimed * pageSize}, nil
}

func (a *App) recordDailySnapshot(set dailySnapshotSettings, started time.Time, result backup.Result, verified bool, pruned int, vacuum map[string]any, runErr error) {
	a.maintenanceMu.Lock()
	defer a.maintenanceMu.Unlock()
	status := a.dailySnapshotStatus
	if status == nil {
		status = maintenanceIdleStatus("dbDailySnapshot")
	}
	attempts, _ := status["attempts"].(int)
	successes, _ := status["successes"].(int)
	failures, _ := status["failures"].(int)
	status["attempts"] = attempts + 1
	status["enabled"] = set.enabled
	status["retain"] = set.retain
	status["running"] = false
	status["finishedAt"] = time.Now().UnixMilli()
	status["durationMs"] = time.Since(started).Milliseconds()
	status["nextRunAt"] = time.Now().Add(dailySnapshotInterval).UnixMilli()
	if runErr != nil {
		status["nextRunAt"] = time.Now().Add(time.Hour).UnixMilli()
		status["stage"] = "error"
		status["error"] = runErr.Error()
		status["failures"] = failures + 1
		status["result"] = nil
	} else {
		status["stage"] = "done"
		status["error"] = nil
		status["successes"] = successes + 1
		status["result"] = map[string]any{"path": result.Path, "bytes": result.Bytes, "sha256": result.SHA256, "verified": verified, "pruned": pruned, "vacuum": vacuum}
	}
	a.dailySnapshotStatus = cloneConfigValue(status).(map[string]any)
}

func (a *App) handleDailySnapshotStatus(w http.ResponseWriter, r *http.Request) {
	cfg, err := a.config.Load(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "config read failed")
		return
	}
	set := dailySnapshotConfig(effectiveConfig(cfg))
	a.maintenanceMu.Lock()
	status := cloneConfigValue(a.dailySnapshotStatus)
	a.maintenanceMu.Unlock()
	if status == nil {
		status = maintenanceIdleStatus("dbDailySnapshot")
	}
	if m, ok := status.(map[string]any); ok {
		m["enabled"] = set.enabled
		m["retain"] = set.retain
		status = m
	}
	writeJSON(w, http.StatusOK, status)
}
