package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

type fakeClient struct {
	data []byte
	err  error
}

type clientFunc func(context.Context, telegram.MediaIdentity, io.Writer) error

func (f clientFunc) Download(ctx context.Context, id telegram.MediaIdentity, w io.Writer) error {
	return f(ctx, id, w)
}

func TestReservedDownloadCanOnlyBeClaimedOnce(t *testing.T) {
	id := telegram.MediaIdentity{Kind: "document", ID: "44", Size: 1}
	index := telegram.NewDedupIndex()
	index.Reserve(id)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls atomic.Int64
	m := NewManager(clientFunc(func(ctx context.Context, id telegram.MediaIdentity, w io.Writer) error {
		calls.Add(1)
		entered <- struct{}{}
		<-release
		_, err := w.Write([]byte("x"))
		return err
	}), index)
	dir := t.TempDir()
	results := make(chan error, 2)
	go func() {
		_, err := m.DownloadReserved(context.Background(), id, filepath.Join(dir, "one"))
		results <- err
	}()
	<-entered
	go func() {
		_, err := m.DownloadReserved(context.Background(), id, filepath.Join(dir, "two"))
		results <- err
	}()
	// The second worker must return before the first network request completes.
	finished := 0
	select {
	case err := <-results:
		finished++
		if !errors.Is(err, ErrDuplicate) {
			t.Errorf("second claim=%v", err)
		}
	case <-entered:
		t.Error("second worker reached network for the same reservation")
	}
	close(release)
	for i := finished; i < 2; i++ {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("network requests=%d", calls.Load())
	}
}

func TestPublicationNeverOverwritesFileCreatedDuringDownload(t *testing.T) {
	file := filepath.Join(t.TempDir(), "same.bin")
	m := NewManager(clientFunc(func(ctx context.Context, id telegram.MediaIdentity, w io.Writer) error {
		if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
			return err
		}
		_, err := w.Write([]byte("new"))
		return err
	}), telegram.NewDedupIndex())
	_, err := m.Download(context.Background(), telegram.MediaIdentity{Kind: "document", ID: "9", Size: 3}, file)
	if !errors.Is(err, ErrDuplicate) {
		t.Errorf("collision error=%v", err)
	}
	got, readErr := os.ReadFile(file)
	if readErr != nil || string(got) != "original" {
		t.Fatalf("existing media overwritten: %q %v", got, readErr)
	}
}

func TestWrongSizeAndCancellationCannotPublish(t *testing.T) {
	for _, tc := range []struct {
		name   string
		data   string
		cancel bool
	}{{"short", "a", false}, {"long", "toolong", false}, {"cancel", "four", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := NewManager(clientFunc(func(ctx context.Context, id telegram.MediaIdentity, w io.Writer) error {
				_, err := w.Write([]byte(tc.data))
				if tc.cancel {
					cancel()
				}
				return err
			}), telegram.NewDedupIndex())
			id := telegram.MediaIdentity{Kind: "document", ID: "10", Size: 4}
			dir := t.TempDir()
			if _, err := m.Download(ctx, id, filepath.Join(dir, "media.bin")); err == nil {
				t.Error("invalid download published")
			}
			if m.Index.Has(id) {
				t.Error("failed identity cannot be retried")
			}
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			// The final file must never appear, but the .part file is
			// deliberately kept so the next attempt resumes from the
			// bytes written so far.
			if len(files) != 1 || files[0].Name() != ".tgdl-media.bin.part" {
				t.Fatalf("file residue=%v %v", files, err)
			}
		})
	}
}

func (f fakeClient) Download(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
	if f.err != nil {
		return f.err
	}
	_, err := w.Write(f.data)
	return err
}

func TestManagerReservesIdentityAndAtomicallyPublishes(t *testing.T) {
	root := t.TempDir()
	m := NewManager(fakeClient{data: []byte("telegram")}, telegram.NewDedupIndex())
	identity := telegram.MediaIdentity{Kind: "document", ID: "55", Size: 8}
	path, err := m.Download(context.Background(), identity, filepath.Join(root, "group", "file.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if path == "" {
		t.Fatal("expected final path")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "telegram" {
		t.Fatalf("downloaded data = %q err=%v", data, err)
	}
	if _, err := m.Download(context.Background(), identity, filepath.Join(root, "group", "other.bin")); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate error = %v", err)
	}
}

func TestManagerReleasesIdentityOnFailure(t *testing.T) {
	root := t.TempDir()
	m := NewManager(fakeClient{err: errors.New("network")}, telegram.NewDedupIndex())
	identity := telegram.MediaIdentity{Kind: "photo", ID: "9", Size: 2}
	if _, err := m.Download(context.Background(), identity, filepath.Join(root, "a")); err == nil {
		t.Fatal("expected download failure")
	}
	if m.Index.Has(identity) {
		t.Fatal("failed download kept dedup reservation")
	}
}

func TestRootedDownloadCannotBeRedirectedDuringTransfer(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not allow this ancestor rename with open handles")
	}
	base := t.TempDir()
	outside := t.TempDir()
	dir := filepath.Join(base, "group")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	m := NewManager(clientFunc(func(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
		if err := os.Rename(dir, filepath.Join(base, "moved")); err != nil {
			return err
		}
		if err := os.Symlink(outside, dir); err != nil {
			return err
		}
		_, err := w.Write([]byte("test"))
		return err
	}), nil)
	_, err = m.DownloadInRoot(context.Background(), telegram.MediaIdentity{Kind: "document", ID: "1", Size: 4}, root, "group/test.bin")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(base, "moved/test.bin"))
	if err != nil || string(data) != "test" {
		t.Fatalf("data=%s error=%v", data, err)
	}
	files, err := os.ReadDir(outside)
	if err != nil || len(files) != 0 {
		t.Fatalf("outside changed: %v error=%v", files, err)
	}
}

// resumeClient writes data from the requested offset and fails its first
// full download after failAfter bytes.
type resumeClient struct {
	data      []byte
	failAfter int
	failed    bool
	offsets   []int64
}

func (c *resumeClient) Download(ctx context.Context, id telegram.MediaIdentity, w io.Writer) error {
	return c.writeFrom(ctx, 0, w)
}

func (c *resumeClient) DownloadFrom(ctx context.Context, id telegram.MediaIdentity, offset int64, w io.Writer) error {
	c.offsets = append(c.offsets, offset)
	return c.writeFrom(ctx, offset, w)
}

func (c *resumeClient) writeFrom(_ context.Context, offset int64, w io.Writer) error {
	if !c.failed && c.failAfter >= 0 && offset == 0 {
		c.failed = true
		if _, err := w.Write(c.data[:c.failAfter]); err != nil {
			return err
		}
		return errors.New("connection reset")
	}
	_, err := w.Write(c.data[offset:])
	return err
}

func TestFailedDownloadKeepsPartialFileForResume(t *testing.T) {
	dir := t.TempDir()
	client := &resumeClient{data: []byte("hello"), failAfter: 3}
	m := NewManager(client, telegram.NewDedupIndex())
	id := telegram.MediaIdentity{Kind: "document", ID: "77", Size: 5}
	final := filepath.Join(dir, "media.bin")
	if _, err := m.Download(context.Background(), id, final); err == nil {
		t.Fatal("first attempt unexpectedly succeeded")
	}
	part, err := os.ReadFile(filepath.Join(dir, ".tgdl-media.bin.part"))
	if err != nil || string(part) != "hel" {
		t.Fatalf("partial file = %q, %v", part, err)
	}
	if _, err := m.Download(context.Background(), id, final); err != nil {
		t.Fatalf("resume: %v", err)
	}
	got, err := os.ReadFile(final)
	if err != nil || string(got) != "hello" {
		t.Fatalf("resumed file = %q, %v", got, err)
	}
	if len(client.offsets) != 1 || client.offsets[0] != 3 {
		t.Fatalf("resume offsets = %v", client.offsets)
	}
	if _, err := os.Stat(filepath.Join(dir, ".tgdl-media.bin.part")); !os.IsNotExist(err) {
		t.Fatal("partial file survived publication")
	}
}

func TestPartialFileDiscardedWhenClientCannotResume(t *testing.T) {
	dir := t.TempDir()
	attempts := 0
	m := NewManager(clientFunc(func(_ context.Context, _ telegram.MediaIdentity, w io.Writer) error {
		attempts++
		if attempts == 1 {
			if _, err := w.Write([]byte("hel")); err != nil {
				return err
			}
			return errors.New("connection reset")
		}
		_, err := w.Write([]byte("hello"))
		return err
	}), telegram.NewDedupIndex())
	id := telegram.MediaIdentity{Kind: "document", ID: "78", Size: 5}
	final := filepath.Join(dir, "media.bin")
	if _, err := m.Download(context.Background(), id, final); err == nil {
		t.Fatal("first attempt unexpectedly succeeded")
	}
	if _, err := m.Download(context.Background(), id, final); err != nil {
		t.Fatalf("retry without resume support: %v", err)
	}
	got, err := os.ReadFile(final)
	if err != nil || string(got) != "hello" {
		t.Fatalf("retried file = %q, %v", got, err)
	}
}

func TestCompletePartialFileSkipsDownload(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".tgdl-media.bin.part"), []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	m := NewManager(clientFunc(func(_ context.Context, _ telegram.MediaIdentity, _ io.Writer) error {
		return errors.New("network must not be used")
	}), telegram.NewDedupIndex())
	id := telegram.MediaIdentity{Kind: "document", ID: "79", Size: 5}
	if _, err := m.Download(context.Background(), id, filepath.Join(dir, "media.bin")); err != nil {
		t.Fatalf("complete partial: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "media.bin"))
	if err != nil || string(got) != "hello" {
		t.Fatalf("published file = %q, %v", got, err)
	}
}

// hashingResumeClient records the hash of the whole file across a resume:
// the retained prefix goes through HashPrefix, the suffix through DownloadFrom.
type hashingResumeClient struct {
	*resumeClient
	digest hash.Hash
}

func (c *hashingResumeClient) HashPrefix(r io.Reader) error {
	_, err := io.Copy(c.digest, r)
	return err
}

func (c *hashingResumeClient) DownloadFrom(ctx context.Context, id telegram.MediaIdentity, offset int64, w io.Writer) error {
	return c.resumeClient.DownloadFrom(ctx, id, offset, io.MultiWriter(w, c.digest))
}

func TestResumeHashesRetainedPrefix(t *testing.T) {
	dir := t.TempDir()
	shared := &resumeClient{data: []byte("hello"), failAfter: 3}
	// Production retries with a fresh manager and digest per attempt (the
	// library creates both per ingest); only the .part file survives.
	first := &hashingResumeClient{resumeClient: shared, digest: sha256.New()}
	m := NewManager(first, telegram.NewDedupIndex())
	id := telegram.MediaIdentity{Kind: "document", ID: "80", Size: 5}
	final := filepath.Join(dir, "media.bin")
	if _, err := m.Download(context.Background(), id, final); err == nil {
		t.Fatal("first attempt unexpectedly succeeded")
	}
	second := &hashingResumeClient{resumeClient: shared, digest: sha256.New()}
	m = NewManager(second, telegram.NewDedupIndex())
	if _, err := m.Download(context.Background(), id, final); err != nil {
		t.Fatalf("resume: %v", err)
	}
	want := sha256.Sum256([]byte("hello"))
	if got := second.digest.Sum(nil); !bytes.Equal(got, want[:]) {
		t.Fatalf("digest = %x, want %x", got, want)
	}
}
