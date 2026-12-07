package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/backup"
)

func TestCatalogBytesCacheInvalidatesOnMutation(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	rotationRow(t, a, 1, 1, "one.bin")
	first, err := a.catalogBytes(ctx)
	if err != nil || first != 4 {
		t.Fatalf("first total = %d, %v", first, err)
	}
	rotationRow(t, a, 2, 1, "two.bin")
	if cached, err := a.catalogBytes(ctx); err != nil || cached != first {
		t.Fatalf("cached total = %d, %v (want stale %d)", cached, err, first)
	}
	a.invalidateCatalogBytes()
	if fresh, err := a.catalogBytes(ctx); err != nil || fresh != 8 {
		t.Fatalf("fresh total = %d, %v", fresh, err)
	}
}

func TestSpaceUsedCountsOnDiskFiles(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := os.MkdirAll(a.downloadsDir, 0700); err != nil {
		t.Fatal(err)
	}
	rotationRow(t, a, 1, 1, "one.bin")
	// A 100-byte in-progress .part file and a 50-byte file the catalog
	// never saw: both occupy disk the catalog total misses.
	if err := os.WriteFile(filepath.Join(a.downloadsDir, ".tgdl-one.bin.part"), make([]byte, 100), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.downloadsDir, "stray.bin"), make([]byte, 50), 0600); err != nil {
		t.Fatal(err)
	}
	setDiskRotation(t, a, false, "1000B", nil)
	w := httptest.NewRecorder()
	a.handleAPISpace(w, httptest.NewRequest("GET", "/api/space", nil))
	var v map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	// Catalog says 4 (a row with no file on disk); the disk holds 150
	// (.part + stray), so used is max(4, 150) = 150 — not the sum, which
	// would double-count catalogued files that are on disk — and the
	// remaining under a 1000-byte cap is 850.
	if v["usedBytes"] != float64(150) || v["remaining"] != float64(850) {
		t.Fatalf("used/remaining = %v/%v, want 150/850 (%v)", v["usedBytes"], v["remaining"], v)
	}
	if v["diskUsageBytes"] != float64(150) {
		t.Fatalf("diskUsageBytes = %v, want 150", v["diskUsageBytes"])
	}
}

func TestSpaceRulesAndChanges(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := os.MkdirAll(a.downloadsDir, 0700); err != nil {
		t.Fatal(err)
	}
	get := func() (int, map[string]any) {
		w := httptest.NewRecorder()
		a.handleAPISpace(w, httptest.NewRequest("GET", "/api/space", nil))
		var v map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
			t.Fatal(err)
		}
		return w.Code, v
	}
	setDiskRotation(t, a, false, "", nil)
	free, err := backup.FreeBytes(a.downloadsDir)
	if err != nil {
		t.Fatal(err)
	}
	code, v := get()
	if code != 200 || v["source"] != "filesystem" || v["remaining"] != v["filesystemFree"] {
		t.Fatalf("filesystem: %d %v free=%d", code, v, free)
	}
	rotationRow(t, a, 1, 1, "same.bin")
	rotationRow(t, a, 2, 1, "same.bin")
	setDiskRotation(t, a, false, "10B", nil)
	code, v = get()
	if code != 200 || v["source"] != "limit" || v["remaining"] != float64(6) {
		t.Fatalf("limit: %d %v", code, v)
	}
	setDiskRotation(t, a, false, "3B", nil)
	code, v = get()
	if code != 200 || v["remaining"] != float64(0) {
		t.Fatalf("clamp: %d %v", code, v)
	}
	// A cap larger than the disk is constrained by filesystem free space.
	setDiskRotation(t, a, false, "100TB", nil)
	code, v = get()
	if code != 200 || v["source"] != "filesystem" || v["remaining"] != v["filesystemFree"] || v["capRemaining"].(float64) <= v["remaining"].(float64) {
		t.Fatalf("large cap: %d %v free=%d", code, v, free)
	}
	setDiskRotation(t, a, false, "", nil)
	a.downloadsDir += "/missing"
	code, _ = get()
	if code != 503 {
		t.Fatalf("missing path: %d", code)
	}
}

func TestDiskUsageScanFailureIsNotCached(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := os.MkdirAll(a.downloadsDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.downloadsDir, "file"), make([]byte, 7), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.diskUsageBytes(ctx); err == nil {
		t.Fatal("cancelled scan succeeded")
	}
	if n, err := a.diskUsageBytes(context.Background()); err != nil || n != 7 {
		t.Fatalf("retry = %d, %v", n, err)
	}
}

func TestSpaceIncompleteScanIsConservative(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := os.MkdirAll(a.downloadsDir, 0700); err != nil {
		t.Fatal(err)
	}
	rotationRow(t, a, 1, 1, "one.bin")
	setDiskRotation(t, a, false, "1000B", nil)
	_, _ = a.diskUsageCache.getContextWithErrorTTL(context.Background(), func() (int64, error) {
		return 150, errors.New("unreadable entry")
	}, diskUsageErrorTTL)
	w := httptest.NewRecorder()
	a.handleAPISpace(w, httptest.NewRequest("GET", "/api/space", nil))
	var v map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || v["diskUsageStatus"] != "incomplete" || v["diskUsageBytes"] != float64(150) || v["usedBytes"] != float64(150) || v["remaining"] != float64(0) || v["capRemaining"] != float64(0) {
		t.Fatalf("incomplete: %d %v", w.Code, v)
	}
}

func TestWalkDiskUsageMissingRootAndCancellation(t *testing.T) {
	if _, err := walkDiskUsage(context.Background(), filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing root reported as complete")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := walkDiskUsage(ctx, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
