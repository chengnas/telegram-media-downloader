package download

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

func TestLibraryCompletePartialWithoutOffsetSupport(t *testing.T) {
	library, _ := openTestLibrary(t, t.TempDir())
	item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Identity: telegram.MediaIdentity{Kind: "document", ID: "74", Size: 5}}
	calls := 0
	client := clientFunc(func(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
		calls++
		if calls > 1 {
			return errors.New("complete partial must not use network")
		}
		if _, err := w.Write([]byte("hello")); err != nil {
			return err
		}
		return errors.New("connection reset after final bytes")
	})
	if _, err := library.Ingest(context.Background(), item, client); err == nil {
		t.Fatal("first transfer succeeded")
	}
	record, err := library.Ingest(context.Background(), item, client)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("hello"))
	if record.SHA256 != hex.EncodeToString(sum[:]) || calls != 1 {
		t.Fatalf("whole-file digest=%s calls=%d", record.SHA256, calls)
	}
}

func TestLibraryRetryResumesJournaledTransfer(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, complete := range []bool{false, true} {
			t.Run(map[bool]string{false: "same-process", true: "restart"}[restart]+map[bool]string{false: "-prefix", true: "-complete"}[complete], func(t *testing.T) {
				library, db := openTestLibrary(t, t.TempDir())
				item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Type: "document", Identity: telegram.MediaIdentity{Kind: "document", ID: "70", Size: 5}}
				prefix := 3
				if complete {
					prefix = 5
				}
				client := &resumeClient{data: []byte("hello"), failAfter: prefix}
				if _, err := library.Ingest(context.Background(), item, client); err == nil {
					t.Fatal("first transfer succeeded")
				}
				var path string
				if err := db.Reader.QueryRow(`SELECT path FROM tgdl_ingest_files`).Scan(&path); err != nil {
					t.Fatalf("resume journal lost: %v", err)
				}
				if restart {
					var err error
					library, err = NewLibrary(db.Writer, db.Reader, library.root, 4)
					if err != nil {
						t.Fatal(err)
					}
					if err = library.Recover(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				// Folder/name changes must not sever the durable transfer association.
				item.GroupName, item.Name = "Renamed", "renamed.bin"
				record, err := library.Ingest(context.Background(), item, client)
				if err != nil {
					t.Fatal(err)
				}
				if record.Path != path {
					t.Fatalf("destination changed: %s -> %s", path, record.Path)
				}
				data, err := os.ReadFile(filepath.Join(library.root, record.Path))
				if err != nil || string(data) != "hello" {
					t.Fatalf("data=%q err=%v", data, err)
				}
				sum := sha256.Sum256(data)
				if record.SHA256 != hex.EncodeToString(sum[:]) {
					t.Fatalf("whole-file digest=%s", record.SHA256)
				}
				if complete {
					if len(client.offsets) != 0 {
						t.Fatalf("complete partial requested network: %v", client.offsets)
					}
				} else if len(client.offsets) != 1 || client.offsets[0] != 3 {
					t.Fatalf("resume offsets=%v", client.offsets)
				}
				var pending int
				if err := db.Reader.QueryRow(`SELECT count(*) FROM tgdl_ingest_files`).Scan(&pending); err != nil || pending != 0 {
					t.Fatalf("journal=%d err=%v", pending, err)
				}
			})
		}
	}
}

func TestLibraryRetryWithoutOffsetSupportRestarts(t *testing.T) {
	library, _ := openTestLibrary(t, t.TempDir())
	item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Identity: telegram.MediaIdentity{Kind: "document", ID: "71", Size: 5}}
	calls := 0
	client := clientFunc(func(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
		calls++
		if calls == 1 {
			_, _ = w.Write([]byte("hel"))
			return errors.New("interrupted")
		}
		_, err := w.Write([]byte("hello"))
		return err
	})
	if _, err := library.Ingest(context.Background(), item, client); err == nil {
		t.Fatal("first transfer succeeded")
	}
	if _, err := library.Ingest(context.Background(), item, client); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("calls=%d", calls)
	}
}

func TestLibraryNeverResumesDifferentItem(t *testing.T) {
	for _, change := range []string{"message", "group", "identity", "size"} {
		t.Run(change, func(t *testing.T) {
			library, db := openTestLibrary(t, t.TempDir())
			item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Identity: telegram.MediaIdentity{Kind: "document", ID: "72", Size: 5}}
			failed := &resumeClient{data: []byte("wrong"), failAfter: 3}
			if _, err := library.Ingest(context.Background(), item, failed); err == nil {
				t.Fatal("first transfer succeeded")
			}
			var old string
			if err := db.Reader.QueryRow(`SELECT path FROM tgdl_ingest_files`).Scan(&old); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "message":
				item.MessageID++
			case "group":
				item.GroupID = "2"
			case "identity":
				item.Identity.ID = "73"
			case "size":
				item.Identity.Size = 6
			}
			data := []byte("hello")
			if change == "size" {
				data = []byte("hello!")
			}
			client := &resumeClient{data: data, failAfter: -1}
			record, err := library.Ingest(context.Background(), item, client)
			if err != nil {
				t.Fatal(err)
			}
			if len(client.offsets) != 0 || record.Path == old {
				t.Fatalf("foreign partial reused: offsets=%v path=%s", client.offsets, record.Path)
			}
		})
	}
}
