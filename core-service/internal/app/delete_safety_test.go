package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestHTTPDeleteOnlySelectedReferenceAndItsCaches(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	files := []string{
		filepath.Join(a.dataDir, "downloads", "gallery", "photo.jpg"),
		thumbCachePath(filepath.Join(a.dataDir, "thumbs"), 1),
		thumbCachePath(filepath.Join(a.dataDir, "thumbs"), 2),
		filepath.Join(a.dataDir, "seekbar", "1.webp"),
		filepath.Join(a.dataDir, "seekbar", "1.json"),
	}
	for _, file := range files {
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_path) VALUES('1',1,'gallery/photo.jpg'),('2',2,'gallery\photo.jpg')`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO seekbar_sprites(download_id,sprite_path,meta_path,generated_at) VALUES(1,?,?,1)`, files[3], files[4]); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("DELETE", "/api/file?path="+url.QueryEscape("gallery/photo.jpg")+"&id=1", nil)
	w := httptest.NewRecorder()
	a.handleAPIFileDelete(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	for i, file := range files {
		_, err := os.Stat(file)
		if i == 0 || i == 2 {
			if err != nil {
				t.Errorf("remaining owner's file lost: %s: %v", file, err)
			}
		} else if !os.IsNotExist(err) {
			t.Errorf("deleted row's cache remains: %s: %v", file, err)
		}
	}
	var count int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM downloads WHERE id=2`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("other reference removed: count=%d err=%v", count, err)
	}
}

func TestBulkDeleteRejectsOverlappingDuplicateFinderJob(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	a.dedupMu.Lock()
	a.dedupDeleteStatus["running"] = true
	a.dedupMu.Unlock()
	for _, handler := range []http.HandlerFunc{a.handleDedupDelete, a.handleAPIBulkDelete} {
		w := httptest.NewRecorder()
		handler(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"ids":[1]}`)))
		if w.Code != http.StatusConflict {
			t.Fatalf("overlapping delete: %d %s", w.Code, w.Body.String())
		}
	}
	a.dedupMu.Lock()
	a.dedupDeleteStatus["running"] = false
	a.dedupMu.Unlock()
}

func TestDeleteSharedFileKeepsRemainingOwner(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	root := filepath.Join(a.dataDir, "downloads")
	if err := os.MkdirAll(filepath.Join(root, "gallery"), 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "gallery", "photo.jpg")
	if err := os.WriteFile(file, []byte("shared media"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_path) VALUES('1',1,'gallery/photo.jpg'),('2',2,'gallery\photo.jpg')`); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/", nil)
	if _, err := a.deleteRows(r, []int64{1}, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "shared media" {
		t.Fatalf("remaining owner's media lost: %q %v", got, err)
	}
	if _, err := a.deleteRows(r, []int64{2}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("last owner's media remains: %v", err)
	}
}

func TestCleanupRetainsFileWithSymlinkOwner(t *testing.T) {
	a, _ := socketTestApp(t)
	file := rescueFile(t, a, "target.bin")
	if err := os.Symlink("target.bin", filepath.Join(a.downloadsDir, "alias.bin")); err != nil {
		t.Skip(err)
	}
	rotationRow(t, a, 1, 1, "alias.bin")
	if _, err := a.db.Writer.Exec(`INSERT INTO tgdl_file_cleanup(path) VALUES('target.bin')`); err != nil {
		t.Fatal(err)
	}
	if err := a.drainFileCleanup(context.Background()); err != nil {
		t.Fatalf("retaining an ambiguous owner should succeed: %v", err)
	}
	if !exists(file) || rowCount(t, a, "id=1") != 1 {
		t.Fatal("cleanup removed referenced file")
	}
	var pending int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_file_cleanup`).Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("pending=%d err=%v", pending, err)
	}
}

func TestCleanupDirectoryAndSpecialTargets(t *testing.T) {
	for _, kind := range []string{"empty directory", "nonempty directory", "symlink", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			a, _ := socketTestApp(t)
			target := filepath.Join(a.downloadsDir, "target")
			switch kind {
			case "empty directory", "nonempty directory":
				if err := os.Mkdir(target, 0700); err != nil {
					t.Fatal(err)
				}
				if kind == "nonempty directory" {
					if err := os.WriteFile(filepath.Join(target, "child"), []byte("keep"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			case "symlink":
				if err := os.Symlink(t.TempDir(), target); err != nil {
					t.Skip(err)
				}
			case "fifo":
				if err := exec.Command("mkfifo", target).Run(); err != nil {
					t.Skip(err)
				}
			}
			if _, err := a.db.Writer.Exec(`INSERT INTO tgdl_file_cleanup(path) VALUES('target')`); err != nil {
				t.Fatal(err)
			}
			err := a.drainFileCleanup(context.Background())
			_, statErr := os.Lstat(target)
			var pending int
			if queryErr := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_file_cleanup`).Scan(&pending); queryErr != nil {
				t.Fatal(queryErr)
			}
			if kind == "empty directory" {
				if err != nil || !os.IsNotExist(statErr) || pending != 0 {
					t.Fatalf("empty directory: cleanup=%v stat=%v pending=%d", err, statErr, pending)
				}
			} else if err == nil || statErr != nil || pending != 1 {
				t.Fatalf("retained target: cleanup=%v stat=%v pending=%d", err, statErr, pending)
			}
			if kind == "nonempty directory" {
				if _, err := os.Stat(filepath.Join(target, "child")); err != nil {
					t.Fatalf("directory contents lost: %v", err)
				}
			}
		})
	}
}

func TestDeleteBatchBeyondSQLiteExpressionDepth(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id) VALUES('1',1)`); err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, 2000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	deleted, err := a.deleteRows(httptest.NewRequest("POST", "/", nil), ids, nil)
	if err != nil || deleted != 1 {
		t.Fatalf("2000-item batch: deleted %d error %v", deleted, err)
	}
}

func TestMediaReadAndDeleteCannotFollowOutsideSymlink(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	outside := t.TempDir()
	file := filepath.Join(outside, "secret.jpg")
	if err := os.WriteFile(file, []byte("private fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(a.dataDir, "downloads")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Skip(err)
	}
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/files/escape/secret.jpg", nil)
	r.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, r)
	if w.Code == 200 || strings.Contains(w.Body.String(), "private fixture") {
		t.Error("outside file served")
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_path) VALUES('1',1,'escape/secret.jpg')`); err != nil {
		t.Fatal(err)
	}
	_, _ = a.deleteRows(r, []int64{1}, nil)
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("outside file deleted: %v", err)
	}
}

func TestPurgeRequiresExactConfirmation(t *testing.T) {
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id) VALUES('1',1)`); err != nil {
		t.Fatal(err)
	}
	token, err := a.sessions.Create(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"", `{}`, `{"confirm":true}`, `{"confirm":"delete all"}`} {
		r := httptest.NewRequest("DELETE", "/api/purge/all", strings.NewReader(body))
		r.AddCookie(&http.Cookie{Name: a.sessions.CookieName(), Value: token})
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, r)
		if w.Code != 400 {
			t.Errorf("unconfirmed purge status %d", w.Code)
		}
	}
	var count int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM downloads`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("unconfirmed purge mutated rows: %d %v", count, err)
	}
}

func TestCleanupFailureSurvivesRestartAndRetries(t *testing.T) {
	dir := t.TempDir()
	a, err := newConfiguredTestApp(context.Background(), Config{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if a != nil {
			a.Close()
		}
	}()
	file := filepath.Join(dir, "downloads", "blocked.jpg")
	if err := os.MkdirAll(file, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(file, "child"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_path) VALUES('1',1,'blocked.jpg')`); err != nil {
		t.Fatal(err)
	}
	n, err := a.deleteRows(httptest.NewRequest("POST", "/", nil), []int64{1}, nil)
	if n != 1 || err == nil {
		t.Fatalf("delete=%d error=%v; expected cleanup failure", n, err)
	}
	var pending int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_file_cleanup`).Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("lost cleanup task: %d %v", pending, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a = nil
	if err := os.Remove(filepath.Join(file, "child")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("ready to remove"), 0600); err != nil {
		t.Fatal(err)
	}
	a, err = New(context.Background(), Config{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("startup did not retry cleanup: %v", err)
	}
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_file_cleanup`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("completed cleanup remains: %d %v", pending, err)
	}
}
