package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
	"github.com/botnick/telegram-media-downloader/core-service/internal/store"
)

func dailySnapshots(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "daily-") && strings.HasSuffix(entry.Name(), ".sqlite") {
			names = append(names, entry.Name())
		}
	}
	return names
}

func TestDailySnapshotRunsOnceADayAndPrunes(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	cfg, err := a.config.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg["backup"] = map[string]any{"dailySnapshot": map[string]any{"enabled": true, "retain": float64(1)}}
	if err := a.config.Save(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(dir, "daily-20260101T000000.000000000Z.sqlite")
	if err := os.WriteFile(stale, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	a.maybeDailySnapshot(ctx)
	names := dailySnapshots(t, dir)
	if len(names) != 1 || names[0] == "daily-20260101T000000.000000000Z.sqlite" {
		t.Fatalf("snapshots after run = %v", names)
	}
	// A second check inside the same day takes no snapshot.
	a.maybeDailySnapshot(ctx)
	if names := dailySnapshots(t, dir); len(names) != 1 {
		t.Fatalf("snapshots after second check = %v", names)
	}
	w := httptest.NewRecorder()
	a.handleDailySnapshotStatus(w, httptest.NewRequest("GET", "/api/maintenance/db/snapshot/status", nil))
	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	var status map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	result, ok := status["result"].(map[string]any)
	if !ok || result["verified"] != true || result["pruned"] != float64(1) {
		t.Fatalf("status result = %v", status["result"])
	}
}

func TestDailySnapshotVerificationFailureAllowsRetry(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	cfg, err := a.config.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg["backup"] = map[string]any{"dailySnapshot": map[string]any{"retain": float64(1)}}
	if err := a.config.Save(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(a.dataDir, "backups")
	previous, err := backup.Snapshot(ctx, a.db.Writer, dir, dailySnapshotLabel)
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.Verify(ctx, previous.Path); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(previous.Path, old, old); err != nil {
		t.Fatal(err)
	}
	var failedPath string
	a.maybeDailySnapshotWithVerify(ctx, func(ctx context.Context, path string) error {
		failedPath = path
		if filepath.Dir(path) == dir || !strings.HasPrefix(filepath.Base(filepath.Dir(path)), ".daily-pending-") {
			t.Fatalf("unverified snapshot escaped quarantine: %s", path)
		}
		if names := dailySnapshots(t, dir); len(names) != 1 || names[0] != filepath.Base(previous.Path) {
			t.Fatalf("unverified snapshot published before verification: %v", names)
		}
		if err := os.WriteFile(path, []byte("corrupt snapshot"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := backup.Verify(ctx, path); err == nil {
			t.Fatal("corrupt snapshot passed verification")
		}
		return errors.New("injected quick_check failure")
	})
	if failedPath == "" {
		t.Fatal("verification never ran")
	}
	if _, err := os.Stat(failedPath); !os.IsNotExist(err) {
		t.Fatalf("failed snapshot not removed: %v", err)
	}
	if err := backup.Verify(ctx, previous.Path); err != nil {
		t.Fatalf("old valid snapshot damaged: %v", err)
	}
	if names := dailySnapshots(t, dir); len(names) != 1 || names[0] != filepath.Base(previous.Path) {
		t.Fatalf("verification failure changed published snapshots: %v", names)
	}
	if a.dailySnapshotStatus["stage"] != "error" || a.dailySnapshotStatus["failures"] != 1 {
		t.Fatalf("failed status = %v", a.dailySnapshotStatus)
	}
	next := time.UnixMilli(a.dailySnapshotStatus["nextRunAt"].(int64))
	if delay := time.Until(next); delay < 59*time.Minute || delay > time.Hour {
		t.Fatalf("retry delay = %s", delay)
	}
	// The next hourly check must retry, even though the failed attempt was recent.
	a.maybeDailySnapshot(ctx)
	if a.dailySnapshotStatus["stage"] != "done" || a.dailySnapshotStatus["attempts"] != 2 || a.dailySnapshotStatus["successes"] != 1 {
		t.Fatalf("retry status = %v", a.dailySnapshotStatus)
	}
	names := dailySnapshots(t, dir)
	if len(names) != 1 || names[0] == filepath.Base(previous.Path) {
		t.Fatalf("retry did not publish/prune: %v", names)
	}
	if err := backup.Verify(ctx, filepath.Join(dir, names[0])); err != nil {
		t.Fatal(err)
	}
}

func TestDailySnapshotAbandonedPendingDoesNotBlockRetry(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	dir := filepath.Join(a.dataDir, "backups")
	pending := filepath.Join(dir, ".daily-pending-abandoned")
	if err := os.MkdirAll(pending, 0o700); err != nil {
		t.Fatal(err)
	}
	// Model a process crash after Snapshot but before verification/cleanup.
	abandoned, err := backup.Snapshot(ctx, a.db.Writer, pending, dailySnapshotLabel)
	if err != nil {
		t.Fatal(err)
	}
	if latest, err := latestDailySnapshot(dir); err != nil || !latest.IsZero() {
		t.Fatalf("pending snapshot counts as published: %v, %v", latest, err)
	}
	a.maybeDailySnapshot(ctx)
	if a.dailySnapshotStatus["stage"] != "done" || a.dailySnapshotStatus["attempts"] != 1 {
		t.Fatalf("abandoned snapshot blocked retry: %v", a.dailySnapshotStatus)
	}
	names := dailySnapshots(t, dir)
	if len(names) != 1 {
		t.Fatalf("published snapshots = %v", names)
	}
	if err := backup.Verify(ctx, filepath.Join(dir, names[0])); err != nil {
		t.Fatal(err)
	}
	// The loop must not delete another process's pending directory.
	if _, err := os.Stat(abandoned.Path); err != nil {
		t.Fatalf("unrelated pending snapshot removed: %v", err)
	}
}

func TestMaybeAutoVacuumBelowThreshold(t *testing.T) {
	a, _ := socketTestApp(t)
	status, err := a.maybeAutoVacuum(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status["attempted"] != false || status["autoVacuum"] != 2 || status["reason"] != "freelist_below_threshold" || status["reclaimedPages"] != 0 {
		t.Fatalf("small freelist should not trigger vacuum: %v", status)
	}
}

func TestMaybeAutoVacuumReclaimsPagesAndSkipsLegacy(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy_none", true: "incremental"}[incremental], func(t *testing.T) {
			db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "vacuum.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			mode := "NONE"
			if incremental {
				mode = "INCREMENTAL"
			}
			for _, stmt := range []string{
				`PRAGMA page_size=4096`, `PRAGMA auto_vacuum=` + mode,
				`CREATE TABLE payload (data BLOB)`,
				`WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2500) INSERT INTO payload SELECT zeroblob(4096) FROM n`,
				`DELETE FROM payload`,
			} {
				if _, err := db.Exec(stmt); err != nil {
					t.Fatal(err)
				}
			}
			var before int64
			if err := db.QueryRow(`PRAGMA freelist_count`).Scan(&before); err != nil || before < 1000 {
				t.Fatalf("fixture freelist = %d, %v", before, err)
			}
			a := &App{db: &store.DB{Writer: db}}
			status, err := a.maybeAutoVacuum(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			var after int64
			if err := db.QueryRow(`PRAGMA freelist_count`).Scan(&after); err != nil {
				t.Fatal(err)
			}
			if incremental {
				reclaimed, ok := status["reclaimedPages"].(int64)
				if status["attempted"] != true || !ok || reclaimed <= 0 || before-after <= 0 || before-after > 1000 || reclaimed < before-after || reclaimed > before-after+10 {
					t.Fatalf("incremental result = %v, freelist %d -> %d", status, before, after)
				}
			} else if status["attempted"] != false || status["maintenanceRequired"] != true || status["autoVacuum"] != 0 || status["reason"] != "auto_vacuum_not_incremental" || before != after {
				t.Fatalf("legacy vacuum must be safely skipped: %v, freelist %d -> %d", status, before, after)
			}
		})
	}
}

func TestDailySnapshotDisabledTakesNone(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	cfg, err := a.config.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg["backup"] = map[string]any{"dailySnapshot": map[string]any{"enabled": false}}
	if err := a.config.Save(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	a.maybeDailySnapshot(ctx)
	dir := filepath.Join(a.dataDir, "backups")
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("disabled daily snapshot created %s", dir)
	}
}
