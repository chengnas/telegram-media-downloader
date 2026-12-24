package download

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

func historyItem() Item {
	return Item{GroupID: "1", MessageID: 1, Name: "sample.bin", Type: "document", Identity: telegram.MediaIdentity{Kind: "document", ID: "123", Size: 4}, RememberHistory: true}
}

func TestHistoryRestartMissingFileAndDeletedCatalog(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	l, db := openTestLibrary(t, dir)
	item := historyItem()
	first, err := l.Ingest(ctx, item, fakeClient{data: []byte("good")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(l.root, first.Path)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`DELETE FROM downloads`); err != nil {
		t.Fatal(err)
	}
	db.Reader.Close()
	db.Writer.Close()
	l, _ = openTestLibrary(t, dir)
	item.GroupID = "elsewhere"
	item.MessageID = 99
	item.Name = "renamed.bin"
	got, err := l.Ingest(ctx, item, nil)
	if err != nil || !got.Skipped || got.SkipReason != "download_history" || got.Path != first.Path || got.SHA256 != first.SHA256 {
		t.Fatalf("history skip %+v: %v", got, err)
	}
	s, err := l.HistoryStatus(ctx)
	if err != nil || s.Entries != 1 || s.WithHash != 1 || s.WithoutHash != 0 {
		t.Fatalf("status %+v: %v", s, err)
	}
	info, err := os.Stat(s.Path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("mode %o", info.Mode().Perm())
	}
}

func TestHistoryDisabledBypassAndChangedSize(t *testing.T) {
	for _, mode := range []string{"disabled", "bypass", "size", "kind", "id"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			l, _ := openTestLibrary(t, t.TempDir())
			item := historyItem()
			var calls atomic.Int64
			client := clientFunc(func(_ context.Context, id telegram.MediaIdentity, w io.Writer) error {
				calls.Add(1)
				_, err := io.WriteString(w, strings.Repeat("x", int(id.Size)))
				return err
			})
			first, err := l.Ingest(ctx, item, client)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(filepath.Join(l.root, first.Path)); err != nil {
				t.Fatal(err)
			}
			item.MessageID = 2
			switch mode {
			case "disabled":
				item.RememberHistory = false
			case "bypass":
				item.BypassHistory = true
			case "size":
				item.Identity.Size = 5
			case "kind":
				item.Identity.Kind = "photo"
			case "id":
				item.Identity.ID = "456"
			}
			got, err := l.Ingest(ctx, item, client)
			if err != nil || got.SkipReason == "download_history" || calls.Load() != 2 {
				t.Fatalf("got=%+v calls=%d err=%v", got, calls.Load(), err)
			}
			s, err := l.HistoryStatus(ctx)
			want := 2
			if mode == "disabled" {
				want = 1
			}
			if err != nil || s.Entries != want {
				t.Fatalf("status %+v want %d err=%v", s, want, err)
			}
		})
	}
}

func TestHistoryBypassDoesNotBypassLiveFileReuse(t *testing.T) {
	ctx := context.Background()
	l, _ := openTestLibrary(t, t.TempDir())
	item := historyItem()
	if _, err := l.Ingest(ctx, item, fakeClient{data: []byte("good")}); err != nil {
		t.Fatal(err)
	}
	item.MessageID = 2
	item.BypassHistory = true
	got, err := l.Ingest(ctx, item, nil)
	if err != nil || !got.Reused || got.Skipped {
		t.Fatalf("bypass altered library semantics: %+v %v", got, err)
	}
	s, err := l.HistoryStatus(ctx)
	if err != nil || s.Entries != 2 {
		t.Fatalf("reuse receipt missing: %+v %v", s, err)
	}
}

func TestHistoryCoalescesConcurrentMedia(t *testing.T) {
	ctx := context.Background()
	l, _ := openTestLibrary(t, t.TempDir())
	var calls atomic.Int64
	client := clientFunc(func(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
		calls.Add(1)
		_, err := io.WriteString(w, "good")
		return err
	})
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	var skipped atomic.Int64
	for i := 1; i <= 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			item := historyItem()
			item.MessageID = int64(i)
			r, err := l.Ingest(ctx, item, client)
			if r.SkipReason == "download_history" {
				skipped.Add(1)
			}
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 || skipped.Load() != 15 {
		t.Fatalf("calls=%d skipped=%d", calls.Load(), skipped.Load())
	}
}

func TestHistoryCorruptionIsExplicitAndLazy(t *testing.T) {
	for _, bad := range []string{"not json\n", `{"schemaVersion":1}` + "\n", `{"schemaVersion":1}`, "\n"} {
		t.Run(fmt.Sprintf("%q", bad), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "download-history.jsonl"), []byte(bad), 0600); err != nil {
				t.Fatal(err)
			}
			l, _ := openTestLibrary(t, dir) // corrupt history must not break disabled startup
			if _, err := l.HistoryStatus(ctx); err == nil || !strings.Contains(err.Error(), "download history") {
				t.Fatalf("corruption status: %v", err)
			}
			var exported bytes.Buffer
			if err := l.ExportHistory(ctx, &exported); err == nil || exported.Len() != 0 {
				t.Fatalf("false valid export: %q %v", exported.String(), err)
			}
			if _, err := l.BackfillHistory(ctx); err == nil {
				t.Fatal("corrupt history backfilled")
			}
			item := historyItem()
			if _, err := l.Ingest(ctx, item, nil); err == nil || !strings.Contains(err.Error(), "download history") {
				t.Fatalf("enabled corrupted history: %v", err)
			}
			item.BypassHistory = true
			if _, err := l.Ingest(ctx, item, nil); err == nil || !strings.Contains(err.Error(), "download history") {
				t.Fatalf("bypass concealed corruption: %v", err)
			}
			item.RememberHistory = false
			if _, err := l.Ingest(ctx, item, fakeClient{data: []byte("good")}); err != nil {
				t.Fatalf("disabled history blocked download: %v", err)
			}
		})
	}
}

func TestHistoryBackfillExportNoMediaReadsAndIdempotent(t *testing.T) {
	ctx := context.Background()
	l, db := openTestLibrary(t, t.TempDir())
	sum := strings.Repeat("a", 64)
	for i := 1; i <= 3; i++ {
		hash := sum
		if i == 2 {
			hash = ""
		}
		status := "completed"
		if i == 3 {
			status = "failed"
		}
		if _, err := db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_name,file_path,file_size,telegram_media_kind,telegram_media_id,telegram_media_size,file_hash,status) VALUES('1',?,'moved.bin','/unmounted/never/open',4,'document',?,4,?,?)`, i, fmt.Sprint(i), hash, status); err != nil {
			t.Fatal(err)
		}
	}
	// Make all media inaccessible; backfill has no reason to touch this root.
	l.root = filepath.Join(l.root, "does-not-exist")
	s, err := l.BackfillHistory(ctx)
	if err != nil || s.Entries != 2 || s.WithHash != 1 || s.WithoutHash != 1 {
		t.Fatalf("backfill %+v: %v", s, err)
	}
	s, err = l.BackfillHistory(ctx)
	if err != nil || s.Entries != 2 {
		t.Fatalf("idempotence %+v %v", s, err)
	}
	var out bytes.Buffer
	if err := l.ExportHistory(ctx, &out); err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
	if len(lines) != 2 {
		t.Fatalf("export=%s", out.String())
	}
	for i, line := range lines {
		var r HistoryReceipt
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatal(err)
		}
		if err := r.validate(); err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(line, &fields); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"schemaVersion", "mediaKind", "mediaId", "size", "groupId", "messageId", "fileName", "path", "sha256", "sourceSha256", "completedAt", "provenance"} {
			if _, ok := fields[k]; !ok {
				t.Fatalf("missing %s: %s", k, line)
			}
		}
		if r.CompletedAt != "" {
			t.Fatal("invented completion time")
		}
		if i == 0 && r.SHA256 != sum {
			t.Fatal("stored hash lost")
		}
		if i == 1 && (r.SHA256 != "" || r.Provenance != "catalog_backfill_no_hash") {
			t.Fatalf("invented hash: %+v", r)
		}
	}
	item := historyItem()
	item.Identity.ID = "2"
	got, err := l.Ingest(ctx, item, nil)
	if err != nil || !got.Skipped || got.SHA256 != "" {
		t.Fatalf("hashless metadata receipt %+v %v", got, err)
	}
}

func TestHistoryBackfillRejectsInvalidHashAndRetainsVersions(t *testing.T) {
	ctx := context.Background()
	l, db := openTestLibrary(t, t.TempDir())
	if _, err := db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_name,file_size,telegram_media_kind,telegram_media_id,telegram_media_size,file_hash,status) VALUES('1',1,'x',4,'document','123',4,'not-a-hash','completed')`); err != nil {
		t.Fatal(err)
	}
	if _, err := l.BackfillHistory(ctx); err == nil || !strings.Contains(err.Error(), "invalid sha256") {
		t.Fatalf("invalid hash accepted: %v", err)
	}
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	if _, err := db.Writer.Exec(`UPDATE downloads SET file_hash=?`, a); err != nil {
		t.Fatal(err)
	}
	if _, err := l.BackfillHistory(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`UPDATE downloads SET file_hash=?`, b); err != nil {
		t.Fatal(err)
	}
	s, err := l.BackfillHistory(ctx)
	if err != nil || s.Entries != 2 {
		t.Fatalf("conflicting version overwritten: %+v %v", s, err)
	}
	var out bytes.Buffer
	if err := l.ExportHistory(ctx, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), a) || !strings.Contains(out.String(), b) {
		t.Fatalf("version evidence lost: %s", out.String())
	}
}

func TestHistoryLockCancellationAndConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	l, _ := openTestLibrary(t, t.TempDir())
	// Distinct Library objects share the same OS-level ledger lock.
	other := &Library{dataDir: l.dataDir}
	f, err := os.OpenFile(l.historyPath(), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := lockHistory(ctx, f); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	_, err = other.HistoryStatus(blocked)
	unlockHistory(f)
	if err == nil || !strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("lock ignored cancellation: %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 1; i <= 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			owner := l
			if i%2 == 0 {
				owner = other
			}
			item := historyItem()
			item.MessageID = int64(i)
			errs <- owner.withHistory(ctx, func(f *os.File, old []HistoryReceipt) error {
				r := HistoryReceipt{SchemaVersion: 1, MediaKind: "document", MediaID: "123", Size: 4, GroupID: "1", MessageID: item.MessageID, Provenance: "test_concurrent_writer"}
				_, err := appendHistory(ctx, f, old, []HistoryReceipt{r})
				return err
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	s, err := other.HistoryStatus(ctx)
	if err != nil || s.Entries != 20 || s.WithoutHash != 20 {
		t.Fatalf("lost concurrent receipts: %+v %v", s, err)
	}
}

func TestHistoryRecordsHashDedupAndExistingSkip(t *testing.T) {
	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprint(skip), func(t *testing.T) {
			ctx := context.Background()
			l, _ := openTestLibrary(t, t.TempDir())
			item := historyItem()
			item.RememberHistory = false
			if _, err := l.Ingest(ctx, item, fakeClient{data: []byte("good")}); err != nil {
				t.Fatal(err)
			}
			item.RememberHistory = true
			item.SkipDuplicates = skip
			item.MessageID = 2
			// Distinct ID exercises post-download hash dedup, identical ID the
			// pre-download existing-skip path. Both need a completion receipt.
			if !skip {
				item.Identity.ID = "456"
			}
			got, err := l.Ingest(ctx, item, fakeClient{data: []byte("good")})
			if err != nil {
				t.Fatal(err)
			}
			if skip && !got.Skipped {
				t.Fatalf("not existing skip %+v", got)
			}
			if !skip && got.SkipReason != "sha256_match" {
				t.Fatalf("not hash match %+v", got)
			}
			s, err := l.HistoryStatus(ctx)
			if err != nil || s.Entries != 1 || s.WithHash != 1 {
				t.Fatalf("successful path not remembered %+v %v", s, err)
			}
		})
	}
}
