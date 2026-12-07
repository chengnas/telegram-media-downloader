package backup

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func insertBackupJob(t *testing.T, m *Manager, destID int64, attempts, max int) int64 {
	t.Helper()
	res, err := m.opts.Writer.Exec(`INSERT INTO backup_jobs(destination_id,status,attempts,max_attempts) VALUES(?,'uploading',?,?)`, destID, attempts, max)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func readBackupJob(t *testing.T, m *Manager, id int64) (status string, next, finished sql.NullInt64) {
	t.Helper()
	if err := m.opts.Reader.QueryRow(`SELECT status,next_retry_at,finished_at FROM backup_jobs WHERE id=?`, id).Scan(&status, &next, &finished); err != nil {
		t.Fatal(err)
	}
	return status, next, finished
}

func TestFailedJobRetriesTransientFailuresWithBackoff(t *testing.T) {
	m, _, dir := fixtureManager(t, nil)
	dest := addLocal(t, m, dir, "mirror")
	id := insertBackupJob(t, m, dest, 1, 3)
	before := time.Now()
	m.failed(context.Background(), destination{ID: dest}, job{ID: id, Attempts: 1, Max: 3, Version: 0}, errors.New("connection reset"), false)
	status, next, finished := readBackupJob(t, m, id)
	if status != "pending" {
		t.Fatalf("status = %q, want pending (retry)", status)
	}
	if finished.Valid {
		t.Fatalf("finished_at = %d, want NULL while a retry is pending", finished.Int64)
	}
	// Attempts=1 backs off 1<<1 = 2 seconds.
	if !next.Valid || next.Int64 < before.Add(time.Second).UnixMilli() || next.Int64 > before.Add(3*time.Second).UnixMilli() {
		t.Fatalf("next_retry_at = %v, want ~2s from now", next)
	}
	var lastErr sql.NullString
	if err := m.opts.Reader.QueryRow(`SELECT last_error FROM backup_destinations WHERE id=?`, dest).Scan(&lastErr); err != nil {
		t.Fatal(err)
	}
	if !lastErr.Valid || lastErr.String != "connection reset" {
		t.Fatalf("destination last_error = %q, want the failure", lastErr.String)
	}
}

func TestFailedJobStopsAfterMaxAttempts(t *testing.T) {
	m, _, dir := fixtureManager(t, nil)
	dest := addLocal(t, m, dir, "mirror")
	id := insertBackupJob(t, m, dest, 3, 3)
	m.failed(context.Background(), destination{ID: dest}, job{ID: id, Attempts: 3, Max: 3, Version: 0}, errors.New("gone"), false)
	status, next, finished := readBackupJob(t, m, id)
	if status != "failed" || next.Valid || !finished.Valid {
		t.Fatalf("status=%q next=%v finished=%v, want failed/NULL/set", status, next, finished)
	}
}

func TestFailedJobPermanentFailureFinishesImmediately(t *testing.T) {
	m, _, dir := fixtureManager(t, nil)
	dest := addLocal(t, m, dir, "mirror")
	id := insertBackupJob(t, m, dest, 1, 3)
	m.failed(context.Background(), destination{ID: dest}, job{ID: id, Attempts: 1, Max: 3, Version: 0}, errors.New("access denied"), true)
	status, next, finished := readBackupJob(t, m, id)
	if status != "failed" || next.Valid || !finished.Valid {
		t.Fatalf("status=%q next=%v finished=%v, want failed/NULL/set", status, next, finished)
	}
	// A permanent failure is terminal, not a destination outage: last_error
	// stays untouched.
	var lastErr sql.NullString
	if err := m.opts.Reader.QueryRow(`SELECT last_error FROM backup_destinations WHERE id=?`, dest).Scan(&lastErr); err != nil {
		t.Fatal(err)
	}
	if lastErr.Valid {
		t.Fatalf("destination last_error = %q, want NULL for a permanent failure", lastErr.String)
	}
}

func TestRetentionKeepsNewestSnapshots(t *testing.T) {
	m, _, dir := fixtureManager(t, nil)
	root := filepath.Join(dir, "remote")
	snapshots := filepath.Join(root, "snapshots")
	if err := os.MkdirAll(snapshots, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"snapshot-20260101-000000.tar.gz", "snapshot-20260102-000000.tar.gz", "snapshot-20260103-000000.tar.gz"} {
		if err := os.WriteFile(filepath.Join(snapshots, name), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(snapshots, "readme.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := newLocal(map[string]any{"rootPath": root})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	dest := addLocal(t, m, dir, "mirror")
	d := destination{ID: dest, Mode: "snapshot", Retain: 2}
	if err := m.retention(context.Background(), d, job{}, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(snapshots, "snapshot-20260101-000000.tar.gz")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oldest snapshot was not pruned: %v", err)
	}
	for _, name := range []string{"snapshot-20260102-000000.tar.gz", "snapshot-20260103-000000.tar.gz", "readme.txt"} {
		if _, err := os.Stat(filepath.Join(snapshots, name)); err != nil {
			t.Fatalf("kept file %s missing: %v", name, err)
		}
	}
	var files, bytes int64
	if err := m.opts.Reader.QueryRow(`SELECT total_files,total_bytes FROM backup_destinations WHERE id=?`, dest).Scan(&files, &bytes); err != nil {
		t.Fatal(err)
	}
	if files != 2 || bytes != 8 {
		t.Fatalf("destination totals = %d files, %d bytes; want 2 files, 8 bytes", files, bytes)
	}
}

type failingDeleteProvider struct {
	objects []Object
}

func (p *failingDeleteProvider) Test(context.Context) (string, error) { return "ok", nil }
func (p *failingDeleteProvider) Upload(context.Context, string, io.ReadSeeker, int64, func(int64)) (UploadResult, error) {
	return UploadResult{}, errors.New("unused")
}
func (p *failingDeleteProvider) List(context.Context, string) ([]Object, error) {
	return p.objects, nil
}
func (p *failingDeleteProvider) Delete(context.Context, string) error {
	return errors.New("remote delete refused")
}
func (p *failingDeleteProvider) Close() error { return nil }

func TestRetentionReportsDeleteFailures(t *testing.T) {
	m, _, dir := fixtureManager(t, nil)
	dest := addLocal(t, m, dir, "mirror")
	p := &failingDeleteProvider{objects: []Object{
		{Path: "snapshots/snapshot-20260103-000000.tar.gz", Size: 4},
		{Path: "snapshots/snapshot-20260102-000000.tar.gz", Size: 4},
		{Path: "snapshots/snapshot-20260101-000000.tar.gz", Size: 4},
	}}
	d := destination{ID: dest, Mode: "snapshot", Retain: 2}
	if err := m.retention(context.Background(), d, job{}, p); err == nil {
		t.Fatal("retention succeeded while the delete failed")
	}
	// A failed delete leaves the file in place, so the kept totals still
	// record it; only the error reports the prune failure.
	var files, bytes int64
	if err := m.opts.Reader.QueryRow(`SELECT total_files,total_bytes FROM backup_destinations WHERE id=?`, dest).Scan(&files, &bytes); err != nil {
		t.Fatal(err)
	}
	if files != 3 || bytes != 12 {
		t.Fatalf("destination totals = %d files, %d bytes; want 3 files, 12 bytes", files, bytes)
	}
}
