package app

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
