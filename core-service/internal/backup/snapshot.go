// Package backup implements restart-safe SQLite snapshots without involving a
// second runtime. SQLite's VACUUM INTO gives a consistent copy while readers
// continue to use WAL.
//
// Never back up the live database by copying db.sqlite (or its -wal/-shm
// sidecars) with cp/rsync: in WAL mode the main file alone is an
// inconsistent, possibly corrupt image of the database. VACUUM INTO is the
// only supported way to copy it; Snapshot and the daily snapshot loop below
// are the code paths that do it.
package backup

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/sqliteuri"
)

type Result struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

func Snapshot(ctx context.Context, db *sql.DB, destination, label string) (Result, error) {
	if db == nil {
		return Result{}, errors.New("database is nil")
	}
	if strings.TrimSpace(destination) == "" {
		return Result{}, errors.New("backup destination is required")
	}
	label = sanitizeLabel(label)
	if err := os.MkdirAll(destination, 0o700); err != nil {
		return Result{}, fmt.Errorf("create backup destination: %w", err)
	}
	timestamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	finalPath := filepath.Join(destination, fmt.Sprintf("%s-%s.sqlite", label, timestamp))
	tmp, err := os.CreateTemp(destination, ".tgdl-backup-*.sqlite")
	if err != nil {
		return Result{}, fmt.Errorf("create backup temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return Result{}, err
	}
	defer os.Remove(tmpPath)
	// VACUUM INTO — not a file copy: the live database runs in WAL mode,
	// so copying db.sqlite directly would produce an inconsistent image.
	if _, err := db.ExecContext(ctx, `VACUUM INTO ?`, tmpPath); err != nil {
		return Result{}, fmt.Errorf("snapshot SQLite database: %w", err)
	}
	if err := syncFile(tmpPath); err != nil {
		return Result{}, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return Result{}, fmt.Errorf("publish backup: %w", err)
	}
	result, err := checksum(finalPath)
	if err != nil {
		return Result{}, err
	}
	result.Path = finalPath
	return result, nil
}

// Verify opens a snapshot read-only and runs PRAGMA quick_check on it, so a
// snapshot that VACUUM INTO produced but the disk corrupted is caught
// before it is the only copy anyone trusts.
func Verify(ctx context.Context, path string) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("snapshot path is required")
	}
	db, err := sql.Open("sqlite", sqliteuri.File(path, url.Values{"mode": {"ro"}}))
	if err != nil {
		return fmt.Errorf("open snapshot: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	rows, err := db.QueryContext(ctx, `PRAGMA quick_check`)
	if err != nil {
		return fmt.Errorf("verify snapshot: %w", err)
	}
	defer rows.Close()
	var results []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return fmt.Errorf("verify snapshot: %w", err)
		}
		results = append(results, line)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("verify snapshot: %w", err)
	}
	if len(results) != 1 || results[0] != "ok" {
		return fmt.Errorf("snapshot %s failed quick_check: %s", path, strings.Join(results[:min(len(results), 5)], "; "))
	}
	return nil
}

// PruneSnapshots keeps the newest retain snapshots with the given label in
// dir and removes the rest. It returns how many files were removed.
func PruneSnapshots(dir, label string, retain int) (int, error) {
	if retain < 1 {
		retain = 1
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("list snapshots: %w", err)
	}
	prefix := sanitizeLabel(label) + "-"
	suffix := ".sqlite"
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix) {
			names = append(names, name)
		}
	}
	// Snapshot names embed a UTC timestamp, so lexical order is age order.
	sort.Strings(names)
	removed := 0
	for _, name := range names[:max(0, len(names)-retain)] {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			return removed, fmt.Errorf("prune snapshot %s: %w", name, err)
		}
		removed++
	}
	return removed, nil
}

func sanitizeLabel(label string) string {
	label = strings.TrimSpace(label)
	if label == "" {
		return "backup"
	}
	var b strings.Builder
	for _, r := range label {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "backup"
	}
	return b.String()
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open backup for sync: %w", err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync backup: %w", err)
	}
	return nil
}

func checksum(path string) (Result, error) {
	f, err := os.Open(path)
	if err != nil {
		return Result{}, fmt.Errorf("open backup: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return Result{}, fmt.Errorf("hash backup: %w", err)
	}
	return Result{Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}
