package backup

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestVerifyAcceptsGoodSnapshotAndRejectsCorruptCopy(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO items(value) VALUES ('ok')`); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	result, err := Snapshot(context.Background(), db, dir, "daily")
	if err != nil {
		t.Fatal(err)
	}
	if err := Verify(context.Background(), result.Path); err != nil {
		t.Fatalf("verify good snapshot: %v", err)
	}
	// Corrupt a copy of the snapshot: the checksum still passes (it is
	// just bytes), but quick_check must catch the damage.
	raw, err := os.ReadFile(result.Path)
	if err != nil {
		t.Fatal(err)
	}
	raw[100] ^= 0xff
	bad := filepath.Join(dir, "daily-corrupt.sqlite")
	if err := os.WriteFile(bad, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(context.Background(), bad); err == nil {
		t.Fatal("verify accepted a corrupt snapshot")
	}
}

func TestPruneSnapshotsKeepsNewest(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"daily-20260101T000000.000000000Z.sqlite", "daily-20260102T000000.000000000Z.sqlite", "daily-20260103T000000.000000000Z.sqlite", "manual-20260103T000000.000000000Z.sqlite"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	removed, err := PruneSnapshots(dir, "daily", 2)
	if err != nil || removed != 1 {
		t.Fatalf("prune = %d, %v", removed, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "daily-20260101T000000.000000000Z.sqlite")); !os.IsNotExist(err) {
		t.Fatal("oldest daily snapshot was not pruned")
	}
	if _, err := os.Stat(filepath.Join(dir, "manual-20260103T000000.000000000Z.sqlite")); err != nil {
		t.Fatal("prune removed a snapshot with another label")
	}
}

func TestSnapshotUsesSQLiteConsistentBackupAndChecksum(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO items(value) VALUES ('ok')`); err != nil {
		t.Fatal(err)
	}
	result, err := Snapshot(context.Background(), db, t.TempDir(), "nightly")
	if err != nil {
		t.Fatal(err)
	}
	if result.Path == "" || result.Bytes == 0 || result.SHA256 == "" {
		t.Fatalf("snapshot result = %+v", result)
	}
	if _, err := os.Stat(result.Path); err != nil {
		t.Fatal(err)
	}
	copyDB, err := sql.Open("sqlite", result.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	var value string
	if err := copyDB.QueryRow(`SELECT value FROM items`).Scan(&value); err != nil || value != "ok" {
		t.Fatalf("backup value = %q err=%v", value, err)
	}
}
