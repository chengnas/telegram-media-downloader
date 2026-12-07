package app

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func TestForwardPendingCountCountsQueuedAndRunning(t *testing.T) {
	// A bare queue table, not the live app: the app's background workers
	// claim pending rows, so a count against the fixture would race them.
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "fwd.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE tgdl_forward_queue (id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, status := range []string{"pending", "processing", "processing", "failed", "forwarded"} {
		if _, err := db.Exec(`INSERT INTO tgdl_forward_queue(status) VALUES(?)`, status); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := forwardPendingCount(ctx, db); err != nil || got != 3 {
		t.Fatalf("forwardPendingCount = %d, %v; want 3", got, err)
	}
	// The same helper serves a writer transaction.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if got, err := forwardPendingCount(ctx, tx); err != nil || got != 3 {
		t.Fatalf("forwardPendingCount(tx) = %d, %v; want 3", got, err)
	}
}

func TestSelfPeerIDCachesWithinTTL(t *testing.T) {
	a, _ := socketTestApp(t)
	ctx := context.Background()
	// The fixture's cluster init already generated a peer id; clear it so
	// the missing-row case is real. It is generated once at startup and
	// nothing re-creates it during the test.
	if _, err := a.db.Writer.Exec(`DELETE FROM kv WHERE key='peer_id'`); err != nil {
		t.Fatal(err)
	}
	setPeer := func(value string) {
		t.Helper()
		if _, err := a.db.Writer.Exec(`INSERT INTO kv(key,value,updated_at) VALUES('peer_id',?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at`, value, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := a.selfPeerID(ctx); err != nil || got != "" {
		t.Fatalf("selfPeerID without a row = %q, %v; want empty", got, err)
	}
	setPeer(`"peer-1"`)
	// The empty result was cached; expire it so the new row is read.
	a.peerIDCacheAt = time.Now().Add(-2 * selfPeerIDCacheTTL)
	if got, err := a.selfPeerID(ctx); err != nil || got != "peer-1" {
		t.Fatalf("selfPeerID = %q, %v; want peer-1", got, err)
	}
	setPeer(`"peer-2"`)
	if got, err := a.selfPeerID(ctx); err != nil || got != "peer-1" {
		t.Fatalf("selfPeerID within TTL = %q, %v; want the cached peer-1", got, err)
	}
	a.peerIDCacheAt = time.Now().Add(-2 * selfPeerIDCacheTTL)
	if got, err := a.selfPeerID(ctx); err != nil || got != "peer-2" {
		t.Fatalf("selfPeerID after TTL = %q, %v; want peer-2", got, err)
	}
	setPeer(`not-json`)
	a.peerIDCacheAt = time.Now().Add(-2 * selfPeerIDCacheTTL)
	if _, err := a.selfPeerID(ctx); err == nil {
		t.Fatal("selfPeerID accepted a corrupt value")
	}
}
