package app

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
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
	if code != 200 || v["source"] != "filesystem" || v["remaining"] != float64(free) {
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
	setDiskRotation(t, a, false, "", nil)
	a.downloadsDir += "/missing"
	code, _ = get()
	if code != 503 {
		t.Fatalf("missing path: %d", code)
	}
}
