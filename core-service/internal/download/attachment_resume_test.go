package download

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

type attachmentSourceFunc func(context.Context, telegram.Attachment, io.Writer) error

func (f attachmentSourceFunc) DownloadMedia(ctx context.Context, a telegram.Attachment, w io.Writer) error {
	return f(ctx, a, w)
}

type offsetAttachmentSource struct {
	attachmentSourceFunc
	offsets []int64
	err     error
}

func (s *offsetAttachmentSource) DownloadMediaFrom(_ context.Context, _ telegram.Attachment, offset int64, _ io.Writer) error {
	s.offsets = append(s.offsets, offset)
	return s.err
}

func TestAttachmentOffsetErrorIsNotRetriedAsFullDownload(t *testing.T) {
	for _, useLibrary := range []bool{false, true} {
		name := "manager"
		if useLibrary {
			name = "library"
		}
		t.Run(name, func(t *testing.T) {
			id := telegram.MediaIdentity{Kind: "document", ID: "802", Size: 5}
			networkErr := errors.New("real network failure")
			fullCalls := 0
			source := &offsetAttachmentSource{err: networkErr, attachmentSourceFunc: func(_ context.Context, _ telegram.Attachment, w io.Writer) error {
				fullCalls++
				if _, err := io.WriteString(w, "hel"); err != nil {
					return err
				}
				return networkErr
			}}
			client := telegram.AttachmentClient{Media: telegram.Attachment{Identity: id}, Source: source}
			if !client.SupportsOffset() {
				t.Fatal("offset source not recognized")
			}
			root := t.TempDir()
			manager := NewManager(client, nil)
			download := func() error {
				_, err := manager.Download(context.Background(), id, filepath.Join(root, "media.bin"))
				return err
			}
			if useLibrary {
				library, _ := openTestLibrary(t, root)
				item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Identity: id}
				download = func() error { _, err := library.Ingest(context.Background(), item, client); return err }
			}
			for attempt := 0; attempt < 2; attempt++ {
				if err := download(); !errors.Is(err, networkErr) {
					t.Fatalf("network error swallowed: %v", err)
				}
			}
			if fullCalls != 1 || len(source.offsets) != 1 || source.offsets[0] != 3 {
				t.Fatalf("full calls=%d offsets=%v", fullCalls, source.offsets)
			}
		})
	}
}

type capabilityOnlyClient struct{ Client }

func (capabilityOnlyClient) SupportsOffset() bool { return true }

func TestOffsetCapabilityRequiresOffsetMethod(t *testing.T) {
	client := capabilityOnlyClient{clientFunc(func(context.Context, telegram.MediaIdentity, io.Writer) error { return nil })}
	if supportsOffset(client) {
		t.Fatal("capability query must not invent an offset implementation")
	}
	if (telegram.AttachmentClient{}).SupportsOffset() {
		t.Fatal("nil source cannot resume")
	}
}

// Exercise the actual adapter: its method set includes DownloadFrom even when
// its source only implements full downloads.
func TestAttachmentClientWithoutOffsetRestartsPartial(t *testing.T) {
	for _, useLibrary := range []bool{false, true} {
		name := "manager"
		if useLibrary {
			name = "library"
		}
		t.Run(name, func(t *testing.T) {
			id := telegram.MediaIdentity{Kind: "document", ID: "801", Size: 5}
			calls := 0
			interrupted := errors.New("network interrupted")
			client := telegram.AttachmentClient{Media: telegram.Attachment{Identity: id}, Source: attachmentSourceFunc(func(_ context.Context, _ telegram.Attachment, w io.Writer) error {
				calls++
				if calls == 1 {
					if _, err := io.WriteString(w, "hel"); err != nil {
						return err
					}
					return interrupted
				}
				_, err := io.WriteString(w, "hello")
				return err
			})}
			root := t.TempDir()
			path := filepath.Join(root, "media.bin")
			manager := NewManager(client, nil)
			download := func() error { _, err := manager.Download(context.Background(), id, path); return err }
			if useLibrary {
				library, db := openTestLibrary(t, root)
				item := Item{GroupID: "1", MessageID: 1, Name: "media.bin", Identity: id}
				download = func() error {
					record, err := library.Ingest(context.Background(), item, client)
					if err == nil {
						path = filepath.Join(library.root, record.Path)
					}
					return err
				}
				// The destination is assigned durably by the library on the first attempt.
				original := download
				download = func() error {
					err := original()
					if errors.Is(err, interrupted) {
						var relative string
						if queryErr := db.Reader.QueryRow(`SELECT path FROM tgdl_ingest_files`).Scan(&relative); queryErr != nil {
							t.Fatal(queryErr)
						}
						path = filepath.Join(library.root, relative)
					}
					return err
				}
			}
			if err := download(); !errors.Is(err, interrupted) {
				t.Fatalf("first error = %v", err)
			}
			partial := filepath.Join(filepath.Dir(path), partName(filepath.Base(path)))
			if data, err := os.ReadFile(partial); err != nil || string(data) != "hel" {
				t.Fatalf("partial=%q error=%v", data, err)
			}
			if err := download(); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(path); err != nil || string(data) != "hello" {
				t.Fatalf("published=%q error=%v", data, err)
			}
			if calls != 2 {
				t.Fatalf("full download calls=%d", calls)
			}
		})
	}
}
