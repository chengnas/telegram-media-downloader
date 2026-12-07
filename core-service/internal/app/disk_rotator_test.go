package app

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/auth"
)

func TestParseDiskSizeErr(t *testing.T) {
	for _, in := range []any{"ten GB", "5 PB", "1e3", "-5GB", float64(-1), true, "10 XB", "GB"} {
		if _, err := parseDiskSizeErr(in); err == nil {
			t.Errorf("parseDiskSizeErr(%v) = nil error", in)
		}
	}
	for _, in := range []any{nil, "", "0", "0B", "10 GB", float64(0), float64(1234)} {
		if _, err := parseDiskSizeErr(in); err != nil {
			t.Errorf("parseDiskSizeErr(%v) = %v", in, err)
		}
	}
}

func TestConfigSaveRejectsInvalidMaxTotalSize(t *testing.T) {
	a, _ := socketTestApp(t)
	token := socketToken(t, a, "admin", time.Hour)
	sess, err := a.sessions.Validate(context.Background(), token)
	if err != nil {
		t.Fatal(err)
	}
	save := func(body string) int {
		t.Helper()
		r := httptest.NewRequest("POST", "/api/config", strings.NewReader(body)).WithContext(auth.WithSession(context.Background(), sess))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		a.handleAPIConfigSave(w, r)
		return w.Code
	}
	if code := save(`{"diskManagement":{"maxTotalSize":"ten GB"}}`); code != 400 {
		t.Fatalf("invalid cap saved: %d", code)
	}
	if code := save(`{"diskManagement":{"maxTotalSize":"50 GB"}}`); code != 200 {
		t.Fatalf("valid cap rejected: %d", code)
	}
	cfg, err := a.config.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if dm, _ := cfg["diskManagement"].(map[string]any); dm["maxTotalSize"] != "50 GB" {
		t.Fatalf("saved cap = %v", dm["maxTotalSize"])
	}
	// A legacy invalid value already in the store stays off and is
	// reported by the status endpoint instead of failing the boot.
	cfg["diskManagement"] = map[string]any{"enabled": true, "maxTotalSize": "ten GB"}
	if err := a.config.Save(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	a.handleDiskRotatorStatus(w, httptest.NewRequest("GET", "/api/maintenance/disk-rotator/status", nil))
	if w.Code != 200 {
		t.Fatalf("status: %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "configError") || strings.Contains(w.Body.String(), `"configError":null`) {
		t.Fatalf("status does not report the invalid cap: %s", w.Body.String())
	}
}

func TestParseDiskSize(t *testing.T) {
	for in, want := range map[any]int64{
		"10 GB": 10 << 30, "500MB": 500 << 20, "1.5 TB": 3 << 39, "2k": 2048, "7": 7, "7 b": 7,
		float64(1234): 1234, "": 0, "ten GB": 0, "-5GB": 0, "5 PB": 0, "1e3": 0, float64(-1): 0, nil: 0, true: 0,
	} {
		if got := parseDiskSize(in); got != want {
			t.Errorf("parseDiskSize(%v) = %d, want %d", in, got, want)
		}
	}
}

func setDiskRotation(t *testing.T, a *App, enabled bool, maxTotal any, adv map[string]any) {
	t.Helper()
	cfg, err := a.config.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cfg["diskManagement"] = map[string]any{"enabled": enabled, "maxTotalSize": maxTotal, "sweepIntervalMin": float64(10)}
	if adv != nil {
		cfg["advanced"] = map[string]any{"diskRotator": adv}
	}
	if err = a.config.Save(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
}

// rotationRow inserts a 4-byte download created `age` hours ago.
func rotationRow(t *testing.T, a *App, id, age int, path string) {
	t.Helper()
	rescueInsert(t, a, id, path, nil, nil, 0)
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET created_at=datetime('now',?) WHERE id=?`, -age*3600, id); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestDiskRotatorOffUnlessEnabledWithCap(t *testing.T) {
	a, _ := socketTestApp(t)
	file := rescueFile(t, a, "old.bin")
	for id := 1; id <= 3; id++ {
		rotationRow(t, a, id, 10-id, "old.bin")
	}
	for _, tc := range []struct {
		enabled bool
		cap     any
	}{{false, "1B"}, {true, nil}, {true, ""}, {true, "0"}, {true, "lots"}} {
		setDiskRotation(t, a, tc.enabled, tc.cap, nil)
		res, active, err := a.sweepDiskRotator(context.Background())
		if err != nil || active || res.Deleted != 0 || rowCount(t, a, "1") != 3 || !exists(file) {
			t.Fatalf("enabled=%v cap=%v rotated: %+v active=%v %v", tc.enabled, tc.cap, res, active, err)
		}
	}
	// Three rows share one 4-byte file: the disk holds 4 bytes, not 12.
	setDiskRotation(t, a, true, "4B", nil) // exactly the total
	if res, active, err := a.sweepDiskRotator(context.Background()); err != nil || !active || res.Deleted != 0 || res.Before != 4 {
		t.Fatalf("at the cap: %+v %v", res, err)
	}
}

func TestDiskRotatorAcceptsCanonicalNestedPath(t *testing.T) {
	a, _ := socketTestApp(t)
	if err := os.MkdirAll(filepath.Join(a.downloadsDir, "group"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.downloadsDir, "group", "file.bin"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	rotationRow(t, a, 1, 1, "group/file.bin")
	setDiskRotation(t, a, true, "2B", nil)
	res, active, err := a.sweepDiskRotator(context.Background())
	if err != nil || !active || res.Deleted != 1 {
		t.Fatalf("nested rotation: %+v active=%v err=%v", res, active, err)
	}
}

func TestDiskRotatorDeletesOldestUnprotectedUntilUnderCap(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	outside := filepath.Join(t.TempDir(), "elsewhere.bin")
	if err := os.WriteFile(outside, []byte("live"), 0o600); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, name := range []string{"pinned.bin", "rescued.bin", "inflight.bin", "shared.bin", "oldest.bin", "old.bin", "newer.bin", "newest.bin"} {
		files[name] = rescueFile(t, a, name)
	}
	rotationRow(t, a, 1, 100, "pinned.bin")
	rotationRow(t, a, 2, 99, "rescued.bin")
	rotationRow(t, a, 3, 98, "inflight.bin")
	rotationRow(t, a, 4, 97, "shared.bin") // shares its file with row 9
	rescueFile(t, a, "five.bin")
	rescueFile(t, a, "six.bin")
	rotationRow(t, a, 5, 96, "five.bin")
	rotationRow(t, a, 6, 95, "six.bin")
	rotationRow(t, a, 7, 94, "oldest.bin")
	rotationRow(t, a, 8, 93, "old.bin")
	rotationRow(t, a, 9, 2, "shared.bin")
	rotationRow(t, a, 10, 1, "newer.bin")
	rotationRow(t, a, 11, 0, "newest.bin")
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET pinned=1 WHERE id=1; UPDATE downloads SET rescued_at=1 WHERE id=2;
		INSERT INTO tgdl_ingest_files(path,item,generation) VALUES('inflight.bin','{}',1)`); err != nil {
		t.Fatal(err)
	}
	client := a.hub.Add("admin")
	defer a.hub.Remove(client)
	// 10 files × 4 bytes = 40 (rows 4 and 9 share one); a 26-byte cap needs
	// 16 bytes gone: row 4 frees nothing while row 9 keeps its file, so the
	// oldest five rows go.
	setDiskRotation(t, a, true, "26B", map[string]any{"sweepBatch": float64(2)})
	res, active, err := a.sweepDiskRotator(ctx)
	if err != nil || !active || res != (diskRotatorResult{Before: 40, Deleted: 5, After: 24, CapBytes: 26}) {
		t.Fatalf("sweep %+v active=%v %v", res, active, err)
	}
	for _, id := range []int{4, 5, 6, 7, 8} {
		if rowCount(t, a, "id=?", id) != 0 {
			t.Fatalf("row %d not rotated", id)
		}
	}
	for _, id := range []int{1, 2, 3, 9, 10, 11} {
		if rowCount(t, a, "id=?", id) != 1 {
			t.Fatalf("row %d rotated", id)
		}
	}
	for name, path := range files {
		gone := name == "oldest.bin" || name == "old.bin"
		if exists(path) == gone {
			t.Fatalf("%s exists=%v after rotation", name, !gone)
		}
	}
	if !exists(outside) {
		t.Fatal("rotation deleted a file outside the downloads root")
	}
	deleted := map[float64]bool{}
	for len(client.Events()) > 0 {
		for _, e := range (<-client.Events()).Frames() {
			if e.Type == "file_deleted" {
				p := e.Payload.(map[string]any)
				if p["source"] != "disk_rotator" {
					t.Fatalf("event %+v", p)
				}
				deleted[float64(p["id"].(int64))] = true
			}
		}
	}
	if len(deleted) != 5 {
		t.Fatalf("file_deleted events for %v", deleted)
	}
	// Everything left above the cap is protected or newer: a second pass
	// keeps deleting oldest-first and never touches the protected rows.
	setDiskRotation(t, a, true, "1B", nil)
	if res, _, err = a.sweepDiskRotator(ctx); err != nil || res.Deleted != 3 || rowCount(t, a, "1") != 3 {
		t.Fatalf("second sweep %+v %v", res, err)
	}
	if !exists(files["pinned.bin"]) || !exists(files["rescued.bin"]) || !exists(files["inflight.bin"]) || exists(files["shared.bin"]) {
		t.Fatal("protected files removed, or the shared file outlived its last row")
	}
}

func TestDiskRotatorSharedPathDeductsCountedSize(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	rescueFile(t, a, "shared.bin")
	rescueFile(t, a, "other.bin")
	rotationRow(t, a, 1, 10, "shared.bin")
	rotationRow(t, a, 2, 9, "shared.bin")
	rotationRow(t, a, 3, 1, "other.bin")
	// Rows sharing one file can record different sizes (a stale row, a
	// per-row integrity fix). The catalog counts the file once at
	// MAX(100,0)=100, plus 4 for other.bin = 104.
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=100 WHERE id=1; UPDATE downloads SET file_size=0 WHERE id=2; UPDATE downloads SET file_size=4 WHERE id=3`); err != nil {
		t.Fatal(err)
	}
	if total, err := a.catalogBytes(ctx); err != nil || total != 104 {
		t.Fatalf("catalogBytes=%d err=%v", total, err)
	}
	// Deleting row 1 changes the catalog maximum to zero, leaving 4 bytes
	// under the cap. The remaining shared reference and file must survive.
	setDiskRotation(t, a, true, "50B", nil)
	res, _, err := a.sweepDiskRotator(ctx)
	if err != nil || res != (diskRotatorResult{Before: 104, Deleted: 1, After: 8, CapBytes: 50}) {
		t.Fatalf("sweep %+v %v", res, err)
	}
	if rowCount(t, a, "id=3") != 1 || !exists(filepath.Join(a.downloadsDir, "other.bin")) {
		t.Fatal("row 3 / other.bin deleted although the sweep was already under the cap")
	}
	if rowCount(t, a, "id=2") != 1 || !exists(filepath.Join(a.downloadsDir, "shared.bin")) {
		t.Fatal("remaining shared reference or file was deleted")
	}
}

func TestDiskRotatorMaxDeletesIsHardCap(t *testing.T) {
	a, _ := socketTestApp(t)
	for id := 1; id <= 6; id++ {
		rescueFile(t, a, "f"+string(rune('0'+id))+".bin")
		rotationRow(t, a, id, 10-id, "f"+string(rune('0'+id))+".bin")
	}
	// 6 files x 4 bytes = 24, cap 1: maxDeletesPerSweep is a hard cap, so
	// one sweep deletes at most the configured 4 and the rest converges
	// on the next sweep (see TestDiskRotatorConvergesOverMultipleSweepsPastMaxDeletes).
	setDiskRotation(t, a, true, "1B", map[string]any{"sweepBatch": float64(50), "maxDeletesPerSweep": float64(4)})
	res, _, err := a.sweepDiskRotator(context.Background())
	if err != nil || res.Deleted != 4 || res.After != 8 || rowCount(t, a, "1") != 2 {
		t.Fatalf("capped sweep %+v %v", res, err)
	}
}

func TestDiskRotatorSmallOverageDeletesOnlyWhatIsNeeded(t *testing.T) {
	a, _ := socketTestApp(t)
	for id := 1; id <= 6; id++ {
		rescueFile(t, a, "f"+string(rune('0'+id))+".bin")
		rotationRow(t, a, id, 10-id, "f"+string(rune('0'+id))+".bin")
	}
	// 24 bytes against a 20-byte cap: one 4-byte file is enough.
	setDiskRotation(t, a, true, "20B", map[string]any{"sweepBatch": float64(50), "maxDeletesPerSweep": float64(4)})
	res, _, err := a.sweepDiskRotator(context.Background())
	if err != nil || res.Deleted != 1 || res.After != 20 || rowCount(t, a, "1") != 5 {
		t.Fatalf("small-overage sweep %+v %v", res, err)
	}
}

func TestDiskRotatorStalledAfterTwoEmptySweeps(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	for id := 1; id <= 2; id++ {
		rescueFile(t, a, "p"+string(rune('0'+id))+".bin")
		rotationRow(t, a, id, 10-id, "p"+string(rune('0'+id))+".bin")
	}
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET pinned=1`); err != nil {
		t.Fatal(err)
	}
	client := a.hub.Add("admin")
	defer a.hub.Remove(client)
	setDiskRotation(t, a, true, "1B", nil)
	drainEvents := func() []string {
		var kinds []string
		for len(client.Events()) > 0 {
			for _, e := range (<-client.Events()).Frames() {
				kinds = append(kinds, e.Type)
			}
		}
		return kinds
	}
	if res, _, err := a.sweepDiskRotator(ctx); err != nil || res.Deleted != 0 {
		t.Fatalf("first sweep %+v %v", res, err)
	}
	if a.diskRotatorStalled {
		t.Fatal("stalled after one empty sweep")
	}
	if kinds := drainEvents(); len(kinds) != 0 {
		t.Fatalf("events after first sweep: %v", kinds)
	}
	if res, _, err := a.sweepDiskRotator(ctx); err != nil || res.Deleted != 0 {
		t.Fatalf("second sweep %+v %v", res, err)
	}
	if !a.diskRotatorStalled || a.diskRotatorStalledSweeps != 2 {
		t.Fatalf("stalled=%v sweeps=%d", a.diskRotatorStalled, a.diskRotatorStalledSweeps)
	}
	found := false
	for _, kind := range drainEvents() {
		if kind == "disk_rotator_stalled" {
			found = true
		}
	}
	if !found {
		t.Fatal("no disk_rotator_stalled event on the second empty sweep")
	}
	// Back under the cap: the stall clears.
	setDiskRotation(t, a, true, "100B", nil)
	if _, _, err := a.sweepDiskRotator(ctx); err != nil {
		t.Fatal(err)
	}
	if a.diskRotatorStalled || a.diskRotatorStalledSweeps != 0 {
		t.Fatalf("stall not cleared: %v %d", a.diskRotatorStalled, a.diskRotatorStalledSweeps)
	}
}

func TestDiskRotatorLoopAppliesSettingsChange(t *testing.T) {
	saved := diskRotatorStartDelay
	diskRotatorStartDelay = 10 * time.Millisecond
	// Registered before socketTestApp: restore only after its cleanup has
	// closed the app and joined the background rotator.
	t.Cleanup(func() { diskRotatorStartDelay = saved })
	a, _ := socketTestApp(t)
	rescueFile(t, a, "a.bin")
	rotationRow(t, a, 1, 1, "a.bin")
	setDiskRotation(t, a, true, "1B", nil)
	a.wakeDiskRotator()
	deadline := time.Now().Add(5 * time.Second)
	for {
		a.maintenanceMu.Lock()
		status := cloneConfigValue(a.diskRotatorStatus).(map[string]any)
		a.maintenanceMu.Unlock()
		if status["lastRotation"] != nil {
			if status["enabled"] != true || rowCount(t, a, "1") != 0 {
				t.Fatalf("status %+v", status)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("enabling rotation did not trigger a sweep")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDiskRotatorConvergesOverMultipleSweepsPastMaxDeletes(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	// 6000 distinct 4-byte files, oldest first, in a single statement.
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(id,group_id,message_id,file_path,file_size,created_at)
		SELECT x,'legacy',x,'bulk'||x||'.bin',4,datetime('now','-'||x||' seconds')
		FROM (WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<6000) SELECT x FROM cnt)`); err != nil {
		t.Fatal(err)
	}
	setDiskRotation(t, a, true, "1B", nil) // defaults: batch 50, max 5000/sweep
	first, active, err := a.sweepDiskRotator(ctx)
	if err != nil || !active || first.Deleted != 5000 || rowCount(t, a, "1") != 1000 {
		t.Fatalf("first sweep %+v active=%v rows=%d %v", first, active, rowCount(t, a, "1"), err)
	}
	second, _, err := a.sweepDiskRotator(ctx)
	if err != nil || second.Deleted != 1000 || rowCount(t, a, "1") != 0 || second.After != 0 {
		t.Fatalf("second sweep %+v rows=%d %v", second, rowCount(t, a, "1"), err)
	}
}

func TestDiskRotatorKeepsEverythingWhenAllRowsAreProtected(t *testing.T) {
	a, _ := socketTestApp(t)
	for id := 1; id <= 3; id++ {
		rescueFile(t, a, "p"+string(rune('0'+id))+".bin")
		rotationRow(t, a, id, 10-id, "p"+string(rune('0'+id))+".bin")
	}
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET pinned=1 WHERE id IN (1,2); UPDATE downloads SET rescued_at=1 WHERE id=3;
		INSERT INTO tgdl_ingest_files(path,item,generation) VALUES('p1.bin','{}',1)`); err != nil {
		t.Fatal(err)
	}
	setDiskRotation(t, a, true, "1B", nil)
	res, active, err := a.sweepDiskRotator(context.Background())
	if err != nil || !active || res.Deleted != 0 || res.Before != res.After || rowCount(t, a, "1") != 3 {
		t.Fatalf("protected sweep %+v active=%v %v", res, active, err)
	}
}

func TestDiskRotatorIgnoresUnparsableCap(t *testing.T) {
	a, _ := socketTestApp(t)
	rescueFile(t, a, "old.bin")
	rotationRow(t, a, 1, 10, "old.bin")
	setDiskRotation(t, a, true, "not-a-size", nil)
	res, active, err := a.sweepDiskRotator(context.Background())
	if err != nil || active || res.Deleted != 0 || rowCount(t, a, "1") != 1 {
		t.Fatalf("unparsable cap sweep %+v active=%v %v", res, active, err)
	}
}

func TestDiskRotatorDropsCrossDiskRowsWithoutTouchingTheirFiles(t *testing.T) {
	a, _ := socketTestApp(t)
	// Another disk: an absolute path outside the downloads root, as with
	// TGDL_DOWNLOADS_DIR on a second mount.
	otherDisk := t.TempDir()
	outside := filepath.Join(otherDisk, "media", "movie.bin")
	if err := os.MkdirAll(filepath.Dir(outside), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outside, []byte("live"), 0o600); err != nil {
		t.Fatal(err)
	}
	rotationRow(t, a, 1, 10, outside)
	rotationRow(t, a, 2, 1, "newest.bin")
	rescueFile(t, a, "newest.bin")
	// An absolute catalog path is ambiguous, so rotation must pause.
	setDiskRotation(t, a, true, "4B", nil)
	res, _, err := a.sweepDiskRotator(context.Background())
	if err == nil || res.Deleted != 0 || rowCount(t, a, "id=1") != 1 || rowCount(t, a, "id=2") != 1 {
		t.Fatalf("cross-disk sweep %+v %v", res, err)
	}
	if !exists(outside) {
		t.Fatal("rotation deleted a file on the other disk; only its catalog row may go")
	}
}

func TestDiskRotatorSharedMaxAcrossAndWithinBatches(t *testing.T) {
	for _, batch := range []int{1, 10} {
		t.Run(fmt.Sprintf("batch_%d", batch), func(t *testing.T) {
			a, _ := socketTestApp(t)
			shared := rescueFile(t, a, "shared.bin")
			other := rescueFile(t, a, "other.bin")
			for id := 1; id <= 3; id++ {
				rotationRow(t, a, id, 10-id, "shared.bin")
			}
			rotationRow(t, a, 4, 1, "other.bin")
			if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 60 WHEN 3 THEN 0 ELSE 4 END`); err != nil {
				t.Fatal(err)
			}
			setDiskRotation(t, a, true, "10B", map[string]any{"sweepBatch": float64(batch)})
			res, active, err := a.sweepDiskRotator(context.Background())
			if err != nil || !active || res != (diskRotatorResult{Before: 104, Deleted: 2, After: 8, CapBytes: 10}) {
				t.Fatalf("sweep %+v active=%v err=%v", res, active, err)
			}
			if rowCount(t, a, "id IN (1,2)") != 0 || rowCount(t, a, "id IN (3,4)") != 2 || !exists(shared) || !exists(other) {
				t.Fatal("wrong rows or files survived")
			}
		})
	}
}

func TestDiskRotatorSharedMaxWithProtectedReferences(t *testing.T) {
	for _, tc := range []struct {
		protection string
		batch      int
	}{{"pinned=1", 1}, {"pinned=1", 10}, {"rescued_at=1", 1}, {"rescued_at=1", 10}} {
		t.Run(fmt.Sprintf("%s_batch_%d", tc.protection, tc.batch), func(t *testing.T) {
			a, _ := socketTestApp(t)
			shared := rescueFile(t, a, "shared.bin")
			other := rescueFile(t, a, "other.bin")
			rotationRow(t, a, 1, 10, "shared.bin")
			rotationRow(t, a, 2, 9, "shared.bin")
			rotationRow(t, a, 3, 8, "other.bin")
			if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 60 ELSE 4 END`); err != nil {
				t.Fatal(err)
			}
			if _, err := a.db.Writer.Exec(`UPDATE downloads SET ` + tc.protection + ` WHERE id=2`); err != nil {
				t.Fatal(err)
			}
			setDiskRotation(t, a, true, "64B", map[string]any{"sweepBatch": float64(tc.batch)})
			res, _, err := a.sweepDiskRotator(context.Background())
			if err != nil || res != (diskRotatorResult{Before: 104, Deleted: 1, After: 64, CapBytes: 64}) {
				t.Fatalf("sweep %+v err=%v", res, err)
			}
			if rowCount(t, a, "id IN (2,3)") != 2 || !exists(shared) || !exists(other) {
				t.Fatal("protected reference or unrelated file removed")
			}
		})
	}
}

func TestDiskRotatorRealSharedFileAcrossBatches(t *testing.T) {
	for _, batch := range []int{1, 10} {
		t.Run(fmt.Sprint(batch), func(t *testing.T) {
			a, _ := socketTestApp(t)
			shared := rescueFile(t, a, "shared.bin")
			if err := os.WriteFile(shared, make([]byte, 100), 0600); err != nil {
				t.Fatal(err)
			}
			other := rescueFile(t, a, "other.bin")
			rotationRow(t, a, 1, 10, "shared.bin")
			rotationRow(t, a, 2, 9, "shared.bin")
			rotationRow(t, a, 3, 8, "other.bin")
			if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 0 ELSE 4 END`); err != nil {
				t.Fatal(err)
			}
			setDiskRotation(t, a, true, "50B", map[string]any{"sweepBatch": float64(batch)})
			res, _, err := a.sweepDiskRotator(context.Background())
			if err != nil || res.Deleted != 2 || exists(shared) || !exists(other) || rowCount(t, a, "id=3") != 1 {
				t.Fatalf("sweep=%+v err=%v", res, err)
			}
		})
	}
}

func TestDiskRotatorSharedFileAcrossSweeps(t *testing.T) {
	for _, scenario := range []string{"delete", "shrink", "missing", "pinned", "rescued", "inflight"} {
		t.Run(scenario, func(t *testing.T) {
			a, _ := socketTestApp(t)
			ctx := context.Background()
			shared := rescueFile(t, a, "shared.bin")
			if err := os.WriteFile(shared, make([]byte, 100), 0600); err != nil {
				t.Fatal(err)
			}
			other := rescueFile(t, a, "other.bin")
			rotationRow(t, a, 1, 10, "shared.bin")
			rotationRow(t, a, 2, 9, "shared.bin")
			rotationRow(t, a, 3, 8, "other.bin")
			if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 0 ELSE 4 END`); err != nil {
				t.Fatal(err)
			}
			setDiskRotation(t, a, true, "50B", map[string]any{"maxDeletesPerSweep": float64(1)})
			first, _, err := a.sweepDiskRotator(ctx)
			if err != nil || first.Deleted != 1 || first.After != 104 || !exists(shared) {
				t.Fatalf("first sweep=%+v err=%v", first, err)
			}
			switch scenario {
			case "shrink":
				err = os.WriteFile(shared, make([]byte, 4), 0600)
			case "missing":
				err = os.Remove(shared)
			case "pinned":
				_, err = a.db.Writer.Exec(`UPDATE downloads SET pinned=1 WHERE id=2`)
			case "rescued":
				_, err = a.db.Writer.Exec(`UPDATE downloads SET rescued_at=1 WHERE id=2`)
			case "inflight":
				_, err = a.db.Writer.Exec(`INSERT INTO tgdl_ingest_files(path,item,generation) VALUES('shared.bin','{}',1)`)
			}
			if err != nil {
				t.Fatal(err)
			}
			second, _, err := a.sweepDiskRotator(ctx)
			if err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "delete":
				if second.Before != 104 || second.Deleted != 1 || second.After != 4 || exists(shared) || !exists(other) || rowCount(t, a, "id=3") != 1 {
					t.Fatalf("second sweep=%+v", second)
				}
			case "shrink", "missing":
				if second.Deleted != 0 || rowCount(t, a, "id IN (2,3)") != 2 || !exists(other) {
					t.Fatalf("second sweep=%+v", second)
				}
			default:
				if rowCount(t, a, "id=2") != 1 || !exists(shared) {
					t.Fatalf("protected reference removed: %+v", second)
				}
			}
		})
	}
}

func TestDiskRotatorMissingSharedFileDoesNotInflateTotal(t *testing.T) {
	a, _ := socketTestApp(t)
	other := rescueFile(t, a, "other.bin")
	rotationRow(t, a, 1, 10, "missing.bin")
	rotationRow(t, a, 2, 9, "missing.bin")
	rotationRow(t, a, 3, 8, "other.bin")
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 0 ELSE 4 END`); err != nil {
		t.Fatal(err)
	}
	setDiskRotation(t, a, true, "50B", map[string]any{"sweepBatch": float64(1)})
	res, _, err := a.sweepDiskRotator(context.Background())
	if err != nil || res.Deleted != 1 || !exists(other) || rowCount(t, a, "id IN (2,3)") != 2 {
		t.Fatalf("sweep=%+v err=%v", res, err)
	}
}

func TestRotateBatchDiscardsChangedCarry(t *testing.T) {
	a, _ := socketTestApp(t)
	shared := rescueFile(t, a, "shared.bin")
	if err := os.WriteFile(shared, make([]byte, 100), 0600); err != nil {
		t.Fatal(err)
	}
	other := rescueFile(t, a, "other.bin")
	rotationRow(t, a, 1, 10, "shared.bin")
	rotationRow(t, a, 2, 9, "shared.bin")
	rotationRow(t, a, 3, 8, "other.bin")
	if _, err := a.db.Writer.Exec(`UPDATE downloads SET file_size=CASE id WHEN 1 THEN 100 WHEN 2 THEN 0 ELSE 4 END`); err != nil {
		t.Fatal(err)
	}
	carry := map[string]carriedPath{}
	total := int64(104)
	rows, err := a.rotateBatchWithCarry(context.Background(), &total, 50, 1, carry)
	if err != nil || len(rows) != 1 || total != 104 {
		t.Fatalf("first batch: rows=%v total=%d err=%v", rows, total, err)
	}
	if _, err := a.db.Writer.Exec(`DELETE FROM downloads WHERE id=2`); err != nil {
		t.Fatal(err)
	}
	rows, err = a.rotateBatchWithCarry(context.Background(), &total, 50, 1, carry)
	if err != nil || len(rows) != 0 || total != 4 || !exists(other) {
		t.Fatalf("second batch: rows=%v total=%d err=%v", rows, total, err)
	}
}

func TestRotationPausesForUnsafePaths(t *testing.T) {
	for _, kind := range []string{"alias", "symlink", "hardlink", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			a, _ := socketTestApp(t)
			file := rescueFile(t, a, "file.bin")
			path := "file.bin"
			switch kind {
			case "alias":
				path = "./file.bin"
			case "symlink":
				path = "link.bin"
				if err := os.Symlink("file.bin", filepath.Join(a.downloadsDir, path)); err != nil {
					t.Skip(err)
				}
			case "hardlink":
				if err := os.Link(file, filepath.Join(a.downloadsDir, "link.bin")); err != nil {
					t.Skip(err)
				}
			case "fifo":
				path = "fifo"
				if err := exec.Command("mkfifo", filepath.Join(a.downloadsDir, path)).Run(); err != nil {
					t.Skip(err)
				}
			}
			rotationRow(t, a, 1, 1, path)
			setDiskRotation(t, a, true, "1B", nil)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			res, _, err := a.sweepDiskRotator(ctx)
			if err == nil || res.Deleted != 0 || rowCount(t, a, "id=1") != 1 || !exists(file) {
				t.Fatalf("unsafe rotation: result=%+v err=%v", res, err)
			}
		})
	}
}

func TestRotateBatchRefreshesTotalInTransaction(t *testing.T) {
	a, _ := socketTestApp(t)
	rotationRow(t, a, 1, 10, "one.bin")
	rotationRow(t, a, 2, 9, "two.bin")
	total := int64(1000) // Deliberately stale caller snapshot.
	rows, err := a.rotateBatch(context.Background(), &total, 4, 10)
	if err != nil || len(rows) != 1 || total != 4 || rowCount(t, a, "id=2") != 1 {
		t.Fatalf("rows=%v total=%d err=%v", rows, total, err)
	}
}
