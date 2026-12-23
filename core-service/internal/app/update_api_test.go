package app

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/version"
)

func TestReleaseUpdateBackupProtectionRequiresAdminAndConfirmation(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := protectUpdateSnapshots(dir); err != nil {
		t.Fatal(err)
	}
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	do := func(auth, confirm bool) int {
		r := httptest.NewRequest("POST", "/api/update/backup-protection/release", nil)
		if auth {
			r.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
		}
		if confirm {
			r.Header.Set("X-Confirm-Update-Stopped", "yes")
		}
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, r)
		return w.Code
	}
	if got := do(false, true); got == 200 {
		t.Fatal("unauthenticated request succeeded")
	}
	if got := do(true, false); got != 400 {
		t.Fatalf("missing confirmation: %d", got)
	}
	if _, err := os.Stat(filepath.Join(dir, updateSnapshotProtection)); err != nil {
		t.Fatal(err)
	}
	if got := do(true, true); got != 200 {
		t.Fatalf("release: %d", got)
	}
	if _, err := os.Stat(filepath.Join(dir, updateSnapshotProtection)); !os.IsNotExist(err) {
		t.Fatalf("marker still exists: %v", err)
	}
}

func TestReleaseUpdateProtectionRestoresUpdateCapacity(t *testing.T) {
	for _, capacity := range []string{"count", "bytes"} {
		t.Run(capacity, func(t *testing.T) {
			t.Setenv("UPDATE_BACKUP_KEEP", "500") // Even excessive retention must leave room for another update.
			var triggers atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					triggers.Add(1)
				}
			}))
			defer server.Close()
			t.Setenv("WATCHTOWER_URL", server.URL)
			t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "token")
			saved := inDocker
			inDocker = func() bool { return true }
			defer func() { inDocker = saved }()
			a, _ := socketTestApp(t)
			backup, err := a.snapshotForUpdate(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			newest := backup["path"].(string)
			dir := filepath.Dir(newest)
			if err := protectUpdateSnapshots(dir); err != nil {
				t.Fatal(err)
			}
			if capacity == "count" {
				for i := 0; i < updateProtectedSnapshotLimit+5; i++ {
					if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("db-pre-update-20000101-000000-%04x.sqlite", i)), []byte("old"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				path := filepath.Join(dir, "db-pre-update-20000101-000000.sqlite")
				f, err := os.Create(path)
				if err != nil {
					t.Fatal(err)
				}
				err = f.Truncate(updateProtectedBytesLimit)
				closeErr := f.Close()
				if err != nil || closeErr != nil {
					t.Fatalf("sparse backup: %v, %v", err, closeErr)
				}
			}
			_, err = a.runAutoUpdate(context.Background())
			var ue *updateError
			if !errors.As(err, &ue) || ue.code != "BACKUP_CAPACITY" {
				t.Fatalf("full capacity: %v", err)
			}
			if triggers.Load() != 0 {
				t.Fatal("triggered while full")
			}
			r := httptest.NewRequest("POST", "/api/update/backup-protection/release", nil)
			r.Header.Set("X-Confirm-Update-Stopped", "yes")
			w := httptest.NewRecorder()
			a.handleReleaseUpdateProtection(w, r)
			if w.Code != 200 {
				t.Fatalf("release: %d %s", w.Code, w.Body.String())
			}
			status, err := updateSnapshotStatus(dir)
			if err != nil || status.Protected || status.Count >= updateProtectedSnapshotLimit || status.Bytes >= updateProtectedBytesLimit {
				t.Fatalf("release capacity: %+v, %v", status, err)
			}
			if err := verifyUpdateSnapshot(context.Background(), newest); err != nil {
				t.Fatalf("newest lost: %v", err)
			}
			if _, err := a.runAutoUpdate(context.Background()); err != nil {
				t.Fatalf("update after release: %v", err)
			}
			if triggers.Load() != 1 {
				t.Fatalf("triggers=%d", triggers.Load())
			}
		})
	}
}

func TestReleaseUpdateProtectionCleanupFailureKeepsProtection(t *testing.T) {
	for _, failure := range []string{"snapshot", "marker"} {
		t.Run(failure, func(t *testing.T) {
			t.Setenv("UPDATE_BACKUP_KEEP", "1")
			a, _ := socketTestApp(t)
			backup, err := a.snapshotForUpdate(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			newest := backup["path"].(string)
			dir := filepath.Dir(newest)
			old := filepath.Join(dir, "db-pre-update-20000101-000000.sqlite")
			if err := os.WriteFile(old, []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := protectUpdateSnapshots(dir); err != nil {
				t.Fatal(err)
			}
			unlock, err := lockUpdateSnapshots(context.Background(), dir)
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			injected := errors.New("injected cleanup failure")
			err = a.releaseUpdateSnapshotsWithRemoveLocked(context.Background(), dir, func(path string) error {
				if _, err := os.Stat(filepath.Join(dir, updateSnapshotProtection)); err != nil {
					t.Fatalf("protection released before cleanup: %v", err)
				}
				if (failure == "snapshot" && path == old) || (failure == "marker" && filepath.Base(path) == updateSnapshotProtection) {
					return injected
				}
				return os.Remove(path)
			})
			if !errors.Is(err, injected) {
				t.Fatalf("cleanup error not returned: %v", err)
			}
			status, err := updateSnapshotStatus(dir)
			if err != nil || !status.Protected {
				t.Fatalf("protection lost: %+v, %v", status, err)
			}
			if err := verifyUpdateSnapshot(context.Background(), newest); err != nil {
				t.Fatalf("newest lost: %v", err)
			}
			if err := pruneUpdateSnapshots(dir); err != nil {
				t.Fatal(err)
			}
			if failure == "snapshot" {
				if _, err := os.Stat(old); err != nil {
					t.Fatalf("automatic prune removed protected backup: %v", err)
				}
			}
			if err := a.releaseUpdateSnapshotsLocked(context.Background(), dir); err != nil {
				t.Fatalf("retry failed: %v", err)
			}
			status, err = updateSnapshotStatus(dir)
			if err != nil || status.Protected || status.Count != 1 {
				t.Fatalf("retry did not complete rotation: %+v, %v", status, err)
			}
		})
	}
}

func TestReleaseUpdateProtectionRefusesUnverifiedNewest(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "1")
	a, _ := socketTestApp(t)
	backup, err := a.snapshotForUpdate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(backup["path"].(string))
	bad := filepath.Join(dir, "db-pre-update-20990101-000000.sqlite")
	if err := os.WriteFile(bad, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := protectUpdateSnapshots(dir); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/api/update/backup-protection/release", nil)
	r.Header.Set("X-Confirm-Update-Stopped", "yes")
	w := httptest.NewRecorder()
	a.handleReleaseUpdateProtection(w, r)
	if w.Code != 500 {
		t.Fatalf("release accepted corrupt newest: %d %s", w.Code, w.Body.String())
	}
	status, err := updateSnapshotStatus(dir)
	if err != nil || !status.Protected || status.Count != 2 {
		t.Fatalf("backups changed: %+v, %v", status, err)
	}
}

func TestOneClickUpdateSnapshotsAndTriggersWatchtower(t *testing.T) {
	var pings, triggers atomic.Int64
	watchtower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer wt-token" {
			w.WriteHeader(401)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/":
			pings.Add(1)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/update":
			triggers.Add(1)
		default:
			t.Errorf("unexpected watchtower call %s %s", r.Method, r.URL.Path)
		}
	}))
	defer watchtower.Close()
	t.Setenv("WATCHTOWER_URL", watchtower.URL)
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "wt-token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()

	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// A 2.32.1 container triggered the update that started this version.
	if _, err := a.db.Writer.Exec(`INSERT INTO update_history(from_version,started_at,status) VALUES('2.32.1',?,'triggered')`, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	do := func(method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader("{}"))
		r.Header.Set("Content-Type", "application/json")
		r.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, r)
		return w
	}
	if w := do("GET", "/api/update/status"); w.Code != 200 || !strings.Contains(w.Body.String(), `"available":true`) {
		t.Fatalf("status=%d %s", w.Code, w.Body.String())
	}
	if w := do("POST", "/api/update"); w.Code != 200 {
		t.Fatalf("update=%d %s", w.Code, w.Body.String())
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if w := do("GET", "/api/auto-update/status"); strings.Contains(w.Body.String(), `"running":false`) && strings.Contains(w.Body.String(), `"stage":"done"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pings.Load() != 1 || triggers.Load() != 1 {
		t.Fatalf("pings=%d triggers=%d", pings.Load(), triggers.Load())
	}
	snaps, _ := filepath.Glob(filepath.Join(a.dataDir, "backups", "db-pre-update-*.sqlite"))
	if len(snaps) != 1 {
		t.Fatalf("snapshots=%v", snaps)
	}
	if info, err := os.Stat(snaps[0]); err != nil || info.Size() == 0 {
		t.Fatalf("empty snapshot: %v", err)
	}
	w := do("GET", "/api/update/history")
	body := w.Body.String()
	if w.Code != 200 || !strings.Contains(body, `"status":"triggered"`) || !strings.Contains(body, `"to_version":"`+version.AppVersion+`"`) || !strings.Contains(body, `"status":"success"`) {
		t.Fatalf("history=%d %s", w.Code, body)
	}
	if !strings.Contains(body, `"protected":true`) || !strings.Contains(body, `"count":1`) || !strings.Contains(body, `"markerPath":`) || !strings.Contains(body, `"recovery":`) {
		t.Fatalf("missing backup protection status: %s", body)
	}
}

func TestAsyncUpdateProtectsSnapshotsUntilManualRecovery(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	var startedOnce sync.Once
	release := make(chan struct{})
	watchtower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			startedOnce.Do(func() { close(started) })
			<-release
		}
	}))
	defer watchtower.Close()
	t.Setenv("WATCHTOWER_URL", watchtower.URL)
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()
	a, _ := socketTestApp(t)
	result := make(chan error, 1)
	go func() { _, err := a.runAutoUpdate(ctx); result <- err }()
	<-started
	cancel() // The client gives up while the server is still processing.
	if err := <-result; err != nil {
		close(release)
		t.Fatal(err)
	}
	dir := filepath.Join(a.dataDir, "backups")
	original, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if err != nil || len(original) != 1 {
		close(release)
		t.Fatalf("original snapshots: %v, %v", original, err)
	}
	for i := 0; i < 3; i++ {
		if _, err := a.snapshotForUpdate(context.Background()); err != nil {
			close(release)
			t.Fatalf("protected snapshot failed: %v", err)
		}
	}
	if snaps, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite")); err != nil || len(snaps) != 4 {
		close(release)
		t.Fatalf("protected snapshots: %v, %v", snaps, err)
	}
	if _, err := os.Stat(original[0]); err != nil {
		close(release)
		t.Fatalf("in-flight update snapshot was removed: %v", err)
	}
	close(release)
	if _, err := a.runAutoUpdate(context.Background()); err != nil {
		t.Fatalf("update after unknown outcome: %v", err)
	}
	if snaps, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite")); err != nil || len(snaps) != 5 {
		t.Fatalf("snapshots after another update: %v, %v", snaps, err)
	}
	// Once the operator has confirmed updates are stopped, removing the marker
	// restores normal retention on the next snapshot.
	if err := os.Remove(filepath.Join(dir, updateSnapshotProtection)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.snapshotForUpdate(context.Background()); err != nil {
		t.Fatal(err)
	}
	remaining, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if err != nil || len(remaining) != 1 {
		t.Fatalf("snapshots after recovery: %v, %v", remaining, err)
	}
}

func TestConsecutiveUpdatesPreserveAllRollbackSnapshots(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "1")
	var triggers atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			triggers.Add(1)
		}
	}))
	defer server.Close()
	t.Setenv("WATCHTOWER_URL", server.URL)
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, "db-pre-update-20000101-000000.sqlite")
	if err := os.WriteFile(old, []byte("rollback"), 0600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := a.runAutoUpdate(context.Background()); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
	}
	if triggers.Load() != 3 {
		t.Fatalf("triggers = %d", triggers.Load())
	}
	snaps, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if err != nil || len(snaps) != 4 {
		t.Fatalf("snapshots = %v, %v", snaps, err)
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "rollback" {
		t.Fatalf("old rollback changed: %q, %v", data, err)
	}
}

func TestUpdateDoesNotTriggerWhenProtectionCannotBeWritten(t *testing.T) {
	var triggers atomic.Int64
	watchtower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			triggers.Add(1)
		}
	}))
	defer watchtower.Close()
	t.Setenv("WATCHTOWER_URL", watchtower.URL)
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(filepath.Join(dir, updateSnapshotProtection), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := a.runAutoUpdate(context.Background())
	var ue *updateError
	if !errors.As(err, &ue) || ue.code != "BACKUP_FAILED" {
		t.Fatalf("expected backup protection failure, got %v", err)
	}
	if err := protectUpdateSnapshots(dir); err == nil {
		t.Fatal("expected marker creation to fail for a directory")
	}
	if triggers.Load() != 0 {
		t.Fatal("triggered Watchtower without durable protection")
	}
}

func TestSnapshotForUpdateKeepsOldSnapshotsUntilVerified(t *testing.T) {
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 6; i++ {
		name := filepath.Join(dir, "db-pre-update-2026010"+string(rune('0'+i))+"-000000.sqlite")
		if err := os.WriteFile(name, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backup, err := a.snapshotForUpdate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyUpdateSnapshot(context.Background(), backup["path"].(string)); err != nil {
		t.Fatal(err)
	}
	snaps, _ := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if len(snaps) != 5 {
		t.Fatalf("snapshots after verified publication = %d, want 5", len(snaps))
	}
	for _, old := range []string{"db-pre-update-20260101-000000.sqlite", "db-pre-update-20260102-000000.sqlite"} {
		if _, err := os.Stat(filepath.Join(dir, old)); !os.IsNotExist(err) {
			t.Fatalf("oldest snapshot %s was not pruned", old)
		}
	}
}

func TestOneClickUpdateRecordsUnreachableWatchtower(t *testing.T) {
	t.Setenv("WATCHTOWER_URL", "http://127.0.0.1:1")
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "wt-token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.runAutoUpdate(context.Background()); err == nil || !strings.Contains(err.Error(), "Watchtower preflight failed") {
		t.Fatalf("err=%v", err)
	}
	var code string
	if err := a.db.Reader.QueryRow(`SELECT error_code FROM update_history WHERE status='failed'`).Scan(&code); err != nil || code != "WATCHTOWER_UNREACHABLE" {
		t.Fatalf("code=%q err=%v", code, err)
	}
}
func TestSnapshotCollisionAndConcurrentPublication(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "20")
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, "db-pre-update-"+time.Now().UTC().Format("20060102-150405")+".sqlite")
	if err := os.WriteFile(old, []byte("existing backup"), 0o600); err != nil {
		t.Fatal(err)
	}
	const count = 4
	paths := make(chan string, count)
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			backup, err := a.snapshotForUpdate(context.Background())
			if err != nil {
				errs <- err
				return
			}
			paths <- backup["path"].(string)
		}()
	}
	wg.Wait()
	close(errs)
	close(paths)
	for err := range errs {
		t.Error(err)
	}
	seen := map[string]bool{}
	for path := range paths {
		if seen[path] {
			t.Errorf("duplicate snapshot path %s", path)
		}
		seen[path] = true
		if err := verifyUpdateSnapshot(context.Background(), path); err != nil {
			t.Error(err)
		}
	}
	if len(seen) != count {
		t.Errorf("got %d snapshots, want %d", len(seen), count)
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "existing backup" {
		t.Fatalf("existing backup changed: %q, %v", data, err)
	}
}

func TestPruneProtectsSnapshotAndReportsRemovalErrors(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "1")
	dir := t.TempDir()
	protected := filepath.Join(dir, "db-pre-update-20000101-000000-aabb.sqlite")
	newer := filepath.Join(dir, "db-pre-update-20990101-000000.sqlite")
	for _, path := range []string{protected, newer} {
		if err := os.WriteFile(path, []byte("backup"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	denied := errors.New("delete denied")
	err := pruneUpdateSnapshotsWithRemove(dir, func(path string) error {
		if path != newer {
			return fmt.Errorf("attempted to remove protected snapshot: %s", path)
		}
		return denied
	}, protected)
	if !errors.Is(err, denied) || !strings.Contains(err.Error(), filepath.Base(newer)) {
		t.Fatalf("prune error = %v", err)
	}
	if err := pruneUpdateSnapshots(dir, protected); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(protected); err != nil {
		t.Fatalf("protected snapshot missing: %v", err)
	}
	if _, err := os.Stat(newer); !os.IsNotExist(err) {
		t.Fatalf("newer snapshot still exists: %v", err)
	}
}

func TestUpdateSnapshotProtectedUntilTriggerCompletes(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "1")
	t.Setenv("WATCHTOWER_HTTP_API_TOKEN", "wt-token")
	saved := inDocker
	inDocker = func() bool { return true }
	defer func() { inDocker = saved }()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			entered <- struct{}{}
			<-release
		}
	}))
	defer server.Close()
	t.Setenv("WATCHTOWER_URL", server.URL)
	a, _ := socketTestApp(t)
	errs := make(chan error, 2)
	go func() { _, err := a.runAutoUpdate(context.Background()); errs <- err }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("first trigger did not start")
	}
	dir := filepath.Join(a.dataDir, "backups")
	snaps, _ := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if len(snaps) != 1 {
		close(release)
		t.Fatalf("first snapshot: %v", snaps)
	}
	go func() { _, err := a.runAutoUpdate(context.Background()); errs <- err }()
	select {
	case <-entered:
		close(release)
		t.Fatal("second trigger started before the first completed")
	case <-time.After(300 * time.Millisecond):
	}
	if _, err := os.Stat(snaps[0]); err != nil {
		close(release)
		t.Fatalf("first snapshot removed during trigger: %v", err)
	}
	close(release)
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("unexpected update result: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("update did not finish")
		}
	}
	snaps, _ = filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if len(snaps) != 2 {
		t.Fatalf("retained snapshots: %v", snaps)
	}
}

func TestUpdateSnapshotLockAcrossProcesses(t *testing.T) {
	if dir := os.Getenv("UPDATE_LOCK_TEST_DIR"); dir != "" {
		fmt.Println("ready")
		unlock, err := lockUpdateSnapshots(context.Background(), dir)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		fmt.Println("acquired")
		return
	}
	dir := t.TempDir()
	unlock, err := lockUpdateSnapshots(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestUpdateSnapshotLockAcrossProcesses$")
	cmd.Env = append(os.Environ(), "UPDATE_LOCK_TEST_DIR="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		unlock()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		unlock()
		t.Fatal(err)
	}
	lines := make(chan string, 4)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
	}()
	select {
	case line := <-lines:
		if line != "ready" {
			unlock()
			t.Fatalf("child: %q", line)
		}
	case <-ctx.Done():
		unlock()
		t.Fatal("child did not start")
	}
	select {
	case line := <-lines:
		unlock()
		t.Fatalf("child acquired lock early: %q", line)
	case <-time.After(300 * time.Millisecond):
	}
	unlock()
	select {
	case line := <-lines:
		if line != "acquired" {
			t.Fatalf("child: %q", line)
		}
	case <-ctx.Done():
		t.Fatal("child did not acquire released lock")
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestPruneOrdersSameSecondSnapshots(t *testing.T) {
	t.Setenv("UPDATE_BACKUP_KEEP", "2")
	dir := t.TempDir()
	names := []string{
		"db-pre-update-20260101-120000.sqlite",
		"db-pre-update-20260101-120000-ffff.sqlite",
		"db-pre-update-20260101-120000-100000000-ffff.sqlite",
		"db-pre-update-20260101-120000-200000000-0000.sqlite",
		"db-pre-update-20260101-120000-300000000-0000.sqlite",
	}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("backup"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := pruneUpdateSnapshots(dir); err != nil {
		t.Fatal(err)
	}
	for i, name := range names {
		_, err := os.Stat(filepath.Join(dir, name))
		if (err == nil) != (i >= 3) {
			t.Errorf("snapshot %s: %v", name, err)
		}
	}
}

func TestFailedSnapshotPreservesExistingBackup(t *testing.T) {
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, "db-pre-update-"+time.Now().UTC().Format("20060102-150405")+".sqlite")
	if err := os.WriteFile(old, []byte("existing backup"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.snapshotForUpdate(ctx); err == nil {
		t.Fatal("expected snapshot failure")
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "existing backup" {
		t.Fatalf("existing backup changed: %q, %v", data, err)
	}
}
func TestVerificationFailurePreservesOldSnapshots(t *testing.T) {
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(dir, "db-pre-update-20990101-000000.sqlite")
	if err := os.WriteFile(old, []byte("existing backup"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`ALTER TABLE downloads RENAME TO snapshot_test_downloads`); err != nil {
		t.Fatal(err)
	}
	_, err := a.snapshotForUpdate(context.Background())
	var updateErr *updateError
	if !errors.As(err, &updateErr) || updateErr.code != "BACKUP_VERIFY_FAILED" {
		t.Fatalf("expected verification failure, got %v", err)
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "existing backup" {
		t.Fatalf("existing backup changed: %q, %v", data, err)
	}
	snaps, err := filepath.Glob(filepath.Join(dir, "db-pre-update-*.sqlite"))
	if err != nil || len(snaps) != 1 || snaps[0] != old {
		t.Fatalf("unexpected snapshots after failed verification: %v, %v", snaps, err)
	}
}

func TestProtectedUpdateBackupCapacity(t *testing.T) {
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := protectUpdateSnapshots(dir); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < updateProtectedSnapshotLimit; i++ {
		name := fmt.Sprintf("db-pre-update-20260101-000000-%04x.sqlite", i)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("backup"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	status, err := updateSnapshotStatus(dir)
	if err != nil || !status.Protected || status.Count != updateProtectedSnapshotLimit || status.Bytes != int64(6*updateProtectedSnapshotLimit) {
		t.Fatalf("status = %+v, %v", status, err)
	}
	_, err = a.snapshotForUpdate(context.Background())
	var ue *updateError
	if !errors.As(err, &ue) || ue.code != "BACKUP_CAPACITY" {
		t.Fatalf("capacity error = %v", err)
	}
	status, err = updateSnapshotStatus(dir)
	if err != nil || status.Count != updateProtectedSnapshotLimit {
		t.Fatalf("backups changed: %+v, %v", status, err)
	}
}

func TestProtectedUpdateBackupByteCapacity(t *testing.T) {
	a, _ := socketTestApp(t)
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := protectUpdateSnapshots(dir); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, "db-pre-update-20260101-000000.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(updateProtectedBytesLimit); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = a.snapshotForUpdate(context.Background())
	var ue *updateError
	if !errors.As(err, &ue) || ue.code != "BACKUP_CAPACITY" {
		t.Fatalf("capacity error = %v", err)
	}
}
