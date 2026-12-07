package download

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

func TestRecoverRemovesOrphanPartFilesForStaleGenerations(t *testing.T) {
	dir := t.TempDir()
	library, db := openTestLibrary(t, dir)
	ctx := context.Background()
	root := filepath.Join(dir, "downloads")
	// Generation 2 is current; both journal rows carry stale generation 1.
	if _, err := db.Writer.Exec(`INSERT INTO tgdl_message_generations(group_id,message_id,generation) VALUES('g',1,2),('g',2,2)`); err != nil {
		t.Fatal(err)
	}
	writeFile := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Unowned published file plus its partial: both go.
	writeFile("orphan.bin", "orphan")
	writeFile(".tgdl-orphan.bin.part", "partial")
	// Owned published file plus its partial: the file stays, the part goes.
	writeFile("owned.bin", "owned")
	writeFile(".tgdl-owned.bin.part", "partial")
	if _, err := db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_path,file_size) VALUES('g',2,'owned.bin',5)`); err != nil {
		t.Fatal(err)
	}
	journal := func(path string, message int64) {
		t.Helper()
		payload, err := json.Marshal(Item{GroupID: "g", MessageID: message, Name: path, Type: "photo"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Writer.Exec(`INSERT INTO tgdl_ingest_files(path,item,sha256,generation) VALUES(?,?,?,1)`, path, string(payload), ""); err != nil {
			t.Fatal(err)
		}
	}
	journal("orphan.bin", 1)
	journal("owned.bin", 2)
	if err := library.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"orphan.bin", ".tgdl-orphan.bin.part", ".tgdl-owned.bin.part"} {
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s still exists after recovery: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "owned.bin")); err != nil {
		t.Fatalf("owned published file was removed: %v", err)
	}
	var journalRows int
	if err := db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_ingest_files`).Scan(&journalRows); err != nil {
		t.Fatal(err)
	}
	if journalRows != 0 {
		t.Fatalf("journal has %d rows, want 0", journalRows)
	}
}

func TestRecoverVerifiesPublishedFileAndRemovesItsPart(t *testing.T) {
	dir := t.TempDir()
	library, db := openTestLibrary(t, dir)
	ctx := context.Background()
	root := filepath.Join(dir, "downloads")
	content := "media bytes"
	sum := sha256.Sum256([]byte(content))
	if _, err := db.Writer.Exec(`INSERT INTO tgdl_message_generations(group_id,message_id,generation) VALUES('g',1,1)`); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "photo.jpg"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".tgdl-photo.jpg.part"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	item := Item{GroupID: "g", GroupName: "G", MessageID: 1, Name: "photo.jpg", Type: "photo", Identity: telegram.MediaIdentity{Kind: "photo", ID: "999", Size: int64(len(content))}}
	payload, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`INSERT INTO tgdl_ingest_files(path,item,sha256,generation) VALUES('photo.jpg',?,?,1)`, string(payload), hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if err := library.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "photo.jpg")); err != nil {
		t.Fatalf("verified published file was removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".tgdl-photo.jpg.part")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial file still exists after recovery: %v", err)
	}
	var catalogued int
	if err := db.Reader.QueryRow(`SELECT COUNT(*) FROM downloads WHERE file_path='photo.jpg'`).Scan(&catalogued); err != nil {
		t.Fatal(err)
	}
	if catalogued != 1 {
		t.Fatalf("published file was not catalogued, rows = %d", catalogued)
	}
}
