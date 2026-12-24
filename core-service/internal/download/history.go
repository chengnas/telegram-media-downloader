package download

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/telegram"
)

// HistoryStatus counts immutable receipts, not currently present or verified files.
// Enabled is supplied by the application's local configuration.
type HistoryStatus struct {
	Enabled     bool   `json:"enabled"`
	Path        string `json:"path"`
	Entries     int    `json:"entries"`
	WithHash    int    `json:"withHash"`
	WithoutHash int    `json:"withoutHash"`
}

// HistoryReceipt is a local completion receipt, not proof of remote content or
// present-day file integrity. Empty CompletedAt means the completion time is unknown.
// Backfill copies stored metadata and hashes without opening any media file.
type HistoryReceipt struct {
	SchemaVersion int    `json:"schemaVersion"`
	MediaKind     string `json:"mediaKind"`
	MediaID       string `json:"mediaId"`
	Size          int64  `json:"size"`
	GroupID       string `json:"groupId"`
	MessageID     int64  `json:"messageId"`
	FileName      string `json:"fileName"`
	Path          string `json:"path"`
	SHA256        string `json:"sha256"`
	SourceSHA256  string `json:"sourceSha256"`
	CompletedAt   string `json:"completedAt"`
	Provenance    string `json:"provenance"`
}

func validHistoryHash(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (r HistoryReceipt) identity() telegram.MediaIdentity {
	return telegram.MediaIdentity{Kind: r.MediaKind, ID: r.MediaID, Size: r.Size}
}

func (r HistoryReceipt) validate() error {
	if r.SchemaVersion != 1 || !r.identity().Valid() || r.GroupID == "" || r.MessageID <= 0 || r.Provenance == "" {
		return errors.New("invalid receipt schema or media/message identity")
	}
	if r.SHA256 != "" && !validHistoryHash(r.SHA256) {
		return errors.New("invalid sha256 (expected 64 hex characters)")
	}
	if r.SourceSHA256 != "" && !validHistoryHash(r.SourceSHA256) {
		return errors.New("invalid sourceSha256 (expected 64 hex characters)")
	}
	if r.CompletedAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, r.CompletedAt); err != nil {
			return fmt.Errorf("invalid completedAt: %w", err)
		}
	}
	return nil
}

func (l *Library) historyPath() string { return filepath.Join(l.dataDir, "download-history.jsonl") }

// withHistory locks the actual ledger across processes, reloads it on every
// operation and never salvages a corrupt prefix as a complete history. Lazy open
// deliberately keeps a corrupt ledger from breaking startup when history is off.
func (l *Library) withHistory(ctx context.Context, action func(*os.File, []HistoryReceipt) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(l.dataDir, 0700); err != nil {
		return fmt.Errorf("download history directory: %w", err)
	}
	f, err := os.OpenFile(l.historyPath(), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return fmt.Errorf("open download history %s: %w", l.historyPath(), err)
	}
	defer f.Close()
	if err := lockHistory(ctx, f); err != nil {
		return fmt.Errorf("lock download history: %w", err)
	}
	defer unlockHistory(f)
	if err := f.Chmod(0600); err != nil {
		return fmt.Errorf("protect download history: %w", err)
	}
	var receipts []HistoryReceipt
	reader := bufio.NewReader(f)
	for line := 1; ; line++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, readErr := reader.ReadBytes('\n')
		if len(raw) != 0 {
			if readErr == io.EOF {
				return fmt.Errorf("download history %s line %d: incomplete JSONL receipt (missing newline); repair ledger before using history", l.historyPath(), line)
			}
			var r HistoryReceipt
			if err := json.Unmarshal(raw, &r); err != nil {
				return fmt.Errorf("download history %s line %d: corrupt JSON: %w", l.historyPath(), line, err)
			}
			if err := r.validate(); err != nil {
				return fmt.Errorf("download history %s line %d: %w", l.historyPath(), line, err)
			}
			// Preserve different immutable versions, including different hashes. No
			// last-write-wins map may silently erase conflicting evidence.
			receipts = append(receipts, r)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read download history: %w", readErr)
		}
	}
	if err := action(f, receipts); err != nil {
		return fmt.Errorf("download history %s: %w", l.historyPath(), err)
	}
	return nil
}

func historyStatus(path string, receipts []HistoryReceipt) HistoryStatus {
	s := HistoryStatus{Path: path, Entries: len(receipts)}
	for _, r := range receipts {
		if r.SHA256 == "" {
			s.WithoutHash++
		} else {
			s.WithHash++
		}
	}
	return s
}

func (l *Library) HistoryStatus(ctx context.Context) (HistoryStatus, error) {
	s := HistoryStatus{Path: l.historyPath()}
	err := l.withHistory(ctx, func(_ *os.File, receipts []HistoryReceipt) error {
		s = historyStatus(l.historyPath(), receipts)
		return nil
	})
	return s, err
}

func (l *Library) ExportHistory(ctx context.Context, w io.Writer) error {
	if w == nil {
		return errors.New("download history export writer is nil")
	}
	return l.withHistory(ctx, func(_ *os.File, receipts []HistoryReceipt) error {
		enc := json.NewEncoder(w)
		for _, r := range receipts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := enc.Encode(r); err != nil {
				return err
			}
		}
		return nil
	})
}

// appendHistory retains conflicting hashes as separate, explicit versions with
// their own paths, messages and provenance. Idempotency ignores timestamp only.
func appendHistory(ctx context.Context, f *os.File, old []HistoryReceipt, incoming []HistoryReceipt) ([]HistoryReceipt, error) {
	type receiptKey HistoryReceipt
	seen := make(map[receiptKey]bool, len(old))
	key := func(r HistoryReceipt) receiptKey { r.CompletedAt = ""; return receiptKey(r) }
	for _, r := range old {
		seen[key(r)] = true
	}
	// Validate the entire batch before making any change.
	for _, r := range incoming {
		if err := r.validate(); err != nil {
			return old, err
		}
	}
	for _, r := range incoming {
		if err := ctx.Err(); err != nil {
			return old, err
		}
		if seen[key(r)] {
			continue
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return old, err
		}
		raw = append(raw, '\n')
		n, err := f.Write(raw)
		if err != nil {
			return old, fmt.Errorf("append receipt (ledger may need repair): %w", err)
		}
		if n != len(raw) {
			return old, io.ErrShortWrite
		}
		// Each receipt is durable before success is reported. Partial batches on
		// cancellation/error remain valid and are idempotent on retry.
		if err := f.Sync(); err != nil {
			return old, fmt.Errorf("sync receipt: %w", err)
		}
		seen[key(r)] = true
		old = append(old, r)
	}
	return old, nil
}

func (l *Library) rememberReceipt(ctx context.Context, item Item, record Record) error {
	r := HistoryReceipt{SchemaVersion: 1, MediaKind: item.Identity.Kind, MediaID: item.Identity.ID, Size: item.Identity.Size, GroupID: item.GroupID, MessageID: item.MessageID, FileName: item.Name, Path: record.Path, SHA256: strings.ToLower(record.SHA256), CompletedAt: time.Now().UTC().Format(time.RFC3339Nano), Provenance: "ingest_content_sha256"}
	// Read only already stored evidence, never invent a source-content digest.
	var source string
	if record.ID > 0 {
		if err := l.reader.QueryRowContext(ctx, `SELECT COALESCE(source_hash,'') FROM downloads WHERE id=? AND file_hash=?`, record.ID, record.SHA256).Scan(&source); err != nil {
			return fmt.Errorf("read completion receipt source hash: %w", err)
		}
	}
	r.SourceSHA256 = strings.ToLower(source)
	return l.withHistory(ctx, func(f *os.File, old []HistoryReceipt) error {
		_, err := appendHistory(ctx, f, old, []HistoryReceipt{r})
		return err
	})
}

func (l *Library) historyMatch(ctx context.Context, item Item) (Record, bool, error) {
	var match Record
	found := false
	err := l.withHistory(ctx, func(_ *os.File, receipts []HistoryReceipt) error {
		for _, r := range receipts {
			if r.MediaKind == item.Identity.Kind && r.MediaID == item.Identity.ID && r.Size == item.Identity.Size {
				match = Record{Path: r.Path, SHA256: r.SHA256, Skipped: true, SkipReason: "download_history"}
				found = true
			}
		}
		return nil
	})
	return match, found, err
}

// BackfillHistory scans completed catalog metadata only; missing media stays
// eligible, missing hashes remain empty, and unknown completion times stay empty.
// Entries lacking a complete Telegram identity cannot support history dedup.
func (l *Library) BackfillHistory(ctx context.Context) (HistoryStatus, error) {
	s := HistoryStatus{Path: l.historyPath()}
	rows, err := l.reader.QueryContext(ctx, `SELECT COALESCE(telegram_media_kind,''),COALESCE(telegram_media_id,''),COALESCE(telegram_media_size,file_size,0),group_id,message_id,COALESCE(file_name,''),COALESCE(file_path,''),COALESCE(file_hash,''),COALESCE(source_hash,'') FROM downloads WHERE status='completed' ORDER BY id`)
	if err != nil {
		return s, fmt.Errorf("download history backfill catalog: %w", err)
	}
	var incoming []HistoryReceipt
	for rows.Next() {
		r := HistoryReceipt{SchemaVersion: 1, Provenance: "catalog_backfill_stored_hash"}
		if err := rows.Scan(&r.MediaKind, &r.MediaID, &r.Size, &r.GroupID, &r.MessageID, &r.FileName, &r.Path, &r.SHA256, &r.SourceSHA256); err != nil {
			rows.Close()
			return s, err
		}
		if !r.identity().Valid() {
			continue
		}
		r.SHA256 = strings.ToLower(r.SHA256)
		r.SourceSHA256 = strings.ToLower(r.SourceSHA256)
		if r.SHA256 == "" {
			r.Provenance = "catalog_backfill_no_hash"
		}
		if err := r.validate(); err != nil {
			rows.Close()
			return s, fmt.Errorf("download history backfill %s/%d: %w", r.GroupID, r.MessageID, err)
		}
		incoming = append(incoming, r)
	}
	err = rows.Err()
	closeErr := rows.Close()
	if err != nil {
		return s, err
	}
	if closeErr != nil {
		return s, closeErr
	}
	err = l.withHistory(ctx, func(f *os.File, old []HistoryReceipt) error {
		all, err := appendHistory(ctx, f, old, incoming)
		s = historyStatus(l.historyPath(), all)
		return err
	})
	return s, err
}
