// Package download owns the bounded file handoff from Telegram to the local
// library. Identity reservation happens before network I/O, and publication
// publishes a sibling .part file without overwriting an existing destination.
package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

var ErrDuplicate = errors.New("telegram media identity is already queued or downloaded")
var ErrInvalidIdentity = errors.New("invalid Telegram media identity")

type Client interface {
	Download(context.Context, telegram.MediaIdentity, io.Writer) error
}

// OffsetClient is optionally implemented by a Client that can resume a
// transfer from a byte offset (Telegram's upload.getFile takes an offset).
// DownloadFrom must write exactly the bytes from offset to the end of the
// file, in order, and nothing before them.
type OffsetClient interface {
	DownloadFrom(ctx context.Context, id telegram.MediaIdentity, offset int64, w io.Writer) error
}

// OffsetCapability is optionally implemented by adapters whose method set
// includes DownloadFrom but whose underlying transport may not support it.
// False opts out of resuming; true still requires OffsetClient. Clients that
// implement OffsetClient alone retain their existing resume contract.
type OffsetCapability interface {
	SupportsOffset() bool
}

func supportsOffset(client Client) bool {
	if _, ok := client.(OffsetClient); !ok {
		return false
	}
	if capability, ok := client.(OffsetCapability); ok {
		return capability.SupportsOffset()
	}
	return true
}

// PrefixHasher is optionally implemented alongside OffsetClient by a Client
// wrapper that hashes the streamed bytes (library.hashClient): it hashes
// bytes already present in a retained .part file, so a resumed transfer
// still records the hash of the whole file. The digest must be fresh for
// the resumed attempt — the library creates a new digest (and Manager) per
// ingest, so the prefix is hashed exactly once.
type PrefixHasher interface {
	HashPrefix(r io.Reader) error
}

type Manager struct {
	Client Client
	Index  *telegram.DedupIndex
	// prepared records durable recovery metadata after sync, before publication.
	prepared func() error
	// finalize may rewrite the synced partial file in place, keeping its
	// size, before prepared runs and the file is published.
	finalize func(*os.File) error
}

func NewManager(client Client, index *telegram.DedupIndex) *Manager {
	if index == nil {
		index = telegram.NewDedupIndex()
	}
	return &Manager{Client: client, Index: index}
}

func (m *Manager) Download(ctx context.Context, identity telegram.MediaIdentity, finalPath string) (string, error) {
	if m == nil || m.Client == nil || m.Index == nil {
		return "", errors.New("download manager is not configured")
	}
	if !identity.Valid() {
		return "", ErrInvalidIdentity
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !m.Index.Reserve(identity) {
		return "", ErrDuplicate
	}
	return m.DownloadReserved(ctx, identity, finalPath)
}

// DownloadReserved publishes an identity that was reserved by the live
// Telegram monitor before enqueueing. It is the handoff that prevents a live
// update and a history catch-up from both starting network I/O.
func (m *Manager) DownloadReserved(ctx context.Context, identity telegram.MediaIdentity, finalPath string) (string, error) {
	if m == nil || m.Client == nil || m.Index == nil {
		return "", errors.New("download manager is not configured")
	}
	if !identity.Valid() {
		return "", ErrInvalidIdentity
	}
	if !m.Index.Claim(identity) {
		return "", ErrDuplicate
	}
	return m.downloadReserved(ctx, identity, finalPath)
}

func (m *Manager) downloadReserved(ctx context.Context, identity telegram.MediaIdentity, finalPath string) (string, error) {
	committed := false
	defer func() {
		if !committed {
			m.Index.AbortClaim(identity)
		}
	}()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	finalPath = filepath.Clean(finalPath)
	if finalPath == "." || finalPath == string(filepath.Separator) {
		return "", errors.New("invalid final path")
	}
	dir := filepath.Dir(finalPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create media directory: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := m.transfer(ctx, identity, root, filepath.Base(finalPath)); err != nil {
		return "", err
	}
	committed = true
	m.Index.Complete(identity)
	return finalPath, nil
}

// DownloadInRoot keeps creation, cleanup and publication relative to open
// directory handles. The supplied root must outlive the call.
func (m *Manager) DownloadInRoot(ctx context.Context, identity telegram.MediaIdentity, root *os.Root, relative string) (string, error) {
	if m == nil || m.Client == nil || m.Index == nil || root == nil {
		return "", errors.New("download manager is not configured")
	}
	if !identity.Valid() {
		return "", ErrInvalidIdentity
	}
	if !filepath.IsLocal(relative) || filepath.Clean(relative) == "." {
		return "", os.ErrPermission
	}
	if !m.Index.Reserve(identity) || !m.Index.Claim(identity) {
		return "", ErrDuplicate
	}
	committed := false
	defer func() {
		if !committed {
			m.Index.AbortClaim(identity)
		}
	}()
	dir := filepath.Dir(relative)
	if err := root.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	parent, err := root.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer parent.Close()
	if err = m.transfer(ctx, identity, parent, filepath.Base(relative)); err != nil {
		return "", err
	}
	committed = true
	m.Index.Complete(identity)
	return relative, nil
}

func (m *Manager) transfer(ctx context.Context, identity telegram.MediaIdentity, root *os.Root, finalName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tmpName := partName(finalName)
	// Keep a previous attempt's .part file instead of deleting it: opening
	// the file without O_EXCL lets the next attempt resume from the bytes
	// already on disk instead of re-downloading the whole file. Callers must
	// keep a destination associated with exactly one media identity.
	tmp, err := root.OpenFile(tmpName, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("create partial file: %w", err)
	}
	defer tmp.Close()
	var offset int64
	if info, err := tmp.Stat(); err == nil {
		offset = info.Size()
	}
	// Resume only when the retained prefix is shorter than the declared
	// size and the client can fetch from an offset. Otherwise start from a
	// known state — except when the prefix already holds the whole file,
	// in which case the network is skipped entirely below.
	resume := false
	if offset > 0 && offset < identity.Size {
		if supportsOffset(m.Client) {
			resume = true
		}
	}
	if resume || (offset > 0 && offset == identity.Size) {
		// The hash wrapper must see the retained prefix, or the recorded
		// digest would only cover the resumed suffix.
		if hasher, ok := m.Client.(PrefixHasher); ok {
			prefix, err := root.Open(tmpName)
			if err != nil {
				return fmt.Errorf("open partial file for resume: %w", err)
			}
			hashErr := hasher.HashPrefix(prefix)
			if closeErr := prefix.Close(); hashErr == nil {
				hashErr = closeErr
			}
			if hashErr != nil {
				return fmt.Errorf("hash retained partial file: %w", hashErr)
			}
		}
		if _, err := tmp.Seek(0, io.SeekEnd); err != nil {
			return fmt.Errorf("seek partial file: %w", err)
		}
	} else if offset != identity.Size {
		if err := tmp.Truncate(0); err != nil {
			return fmt.Errorf("reset partial file: %w", err)
		}
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("seek partial file: %w", err)
		}
		offset = 0
	}
	writer := &mediaWriter{ctx: ctx, dst: tmp, remaining: identity.Size - offset}
	if offset < identity.Size {
		if resume {
			err = m.Client.(OffsetClient).DownloadFrom(ctx, identity, offset, writer)
		} else {
			err = m.Client.Download(ctx, identity, writer)
		}
		if err != nil {
			// The .part file is deliberately kept: the next attempt
			// resumes from the bytes written so far.
			return fmt.Errorf("download Telegram media: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if writer.remaining != 0 {
		return fmt.Errorf("Telegram media size mismatch: expected %d, received %d", identity.Size, identity.Size-writer.remaining)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync partial file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close partial file: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.finalize != nil {
		f, err := root.OpenFile(tmpName, os.O_RDWR, 0)
		if err != nil {
			return fmt.Errorf("reopen partial file: %w", err)
		}
		err = m.finalize(f)
		if err == nil {
			err = f.Sync()
		}
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return fmt.Errorf("finalize partial file: %w", err)
		}
	}
	if m.prepared != nil {
		if err := m.prepared(); err != nil {
			return err
		}
	}
	// The OS performs an exclusive rename: a competing file must never be
	// replaced, even if it appeared after the initial existence check.
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := publishExclusiveAt(dir, tmpName, finalName); err != nil {
		if errors.Is(err, os.ErrExist) {
			// The final file already exists: the retained .part is
			// redundant, so it goes instead of lingering for a retry
			// that would only hit the same conflict.
			_ = root.Remove(tmpName)
			return fmt.Errorf("final file already exists: %w", ErrDuplicate)
		}
		return fmt.Errorf("publish media file: %w", err)
	}
	return nil
}

type mediaWriter struct {
	ctx       context.Context
	dst       io.Writer
	remaining int64
}

func (w *mediaWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.remaining {
		return 0, errors.New("Telegram media exceeds declared size")
	}
	n, err := w.dst.Write(p)
	w.remaining -= int64(n)
	return n, err
}

func partName(final string) string { return ".tgdl-" + final + ".part" }
