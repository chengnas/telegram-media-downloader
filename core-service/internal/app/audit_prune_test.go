package app

import (
	"context"
	"testing"
	"time"
)

func seedAuditRows(t *testing.T, a *App, old, recent int64) {
	t.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := a.db.Writer.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO tgdl_forward_queue_audit(job_id,action,created_at,detail) VALUES(1,'confirm',?,'')`, old)
	exec(`INSERT INTO tgdl_forward_queue_audit(job_id,action,created_at,detail) VALUES(2,'confirm',?,'')`, recent)
	exec(`INSERT INTO cluster_audit(ts,peer_id,kind,detail,ok) VALUES(?,'p','sync','',1)`, old)
	exec(`INSERT INTO cluster_audit(ts,peer_id,kind,detail,ok) VALUES(?,'p','sync','',1)`, recent)
	exec(`INSERT INTO tgdl_mcp_audit(occurred_at,actor_type,actor_id,action,outcome) VALUES(?,'agent','a','read','ok')`, old)
	exec(`INSERT INTO tgdl_mcp_audit(occurred_at,actor_type,actor_id,action,outcome) VALUES(?,'agent','a','read','ok')`, recent)
	exec(`INSERT INTO tgdl_chat_messages(group_id,message_id,account_id,date,archived_at) VALUES('g',1,'a',1,?)`, old)
	exec(`INSERT INTO tgdl_chat_messages(group_id,message_id,account_id,date,archived_at) VALUES('g',2,'a',1,?)`, recent)
}

func TestAuditPrunerDropsOldAuditRowsButKeepsTheArchive(t *testing.T) {
	a, _ := socketTestApp(t)
	now := time.Now()
	old := now.Add(-31 * 24 * time.Hour).UnixMilli()
	recent := now.Add(-time.Hour).UnixMilli()
	seedAuditRows(t, a, old, recent)
	removed, err := a.pruneAuditTables(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 3 {
		t.Fatalf("pruned %d rows, want 3 (one per audit table)", removed)
	}
	for table, want := range map[string]int{
		"tgdl_forward_queue_audit": 1, "cluster_audit": 1, "tgdl_mcp_audit": 1,
		"tgdl_chat_messages": 2,
	} {
		var count int
		if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != want {
			t.Fatalf("%s has %d rows, want %d", table, count, want)
		}
	}
	// The surviving chat messages are still in the FTS index.
	var fts int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_chat_messages_fts`).Scan(&fts); err != nil {
		t.Fatal(err)
	}
	if fts != 2 {
		t.Fatalf("tgdl_chat_messages_fts has %d rows, want 2", fts)
	}
}

func TestAuditPrunerPrunesChatMessagesOnlyWhenOptedIn(t *testing.T) {
	a, _ := socketTestApp(t)
	cfg, err := a.config.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cfg["advanced"] = map[string]any{"audit": map[string]any{"chatMessagesRetentionDays": float64(30)}}
	if err := a.config.Save(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	old := now.Add(-31 * 24 * time.Hour).UnixMilli()
	recent := now.Add(-time.Hour).UnixMilli()
	seedAuditRows(t, a, old, recent)
	if removed, err := a.pruneAuditTables(context.Background(), now); err != nil || removed != 4 {
		t.Fatalf("pruned %d rows, want 4: %v", removed, err)
	}
	var count int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_chat_messages`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("tgdl_chat_messages has %d rows, want 1", count)
	}
	// The deleted row left the FTS index through its DELETE trigger.
	var fts int
	if err := a.db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_chat_messages_fts`).Scan(&fts); err != nil {
		t.Fatal(err)
	}
	if fts != 1 {
		t.Fatalf("tgdl_chat_messages_fts has %d rows, want 1", fts)
	}
}
