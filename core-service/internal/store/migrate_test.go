package store

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/botnick/telegram-media-downloader/core-service/internal/sqliteuri"
)

func TestRunMigrationsIsIdempotentAndPreservesSeedSchema(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	first, err := RunMigrations(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	second, err := RunMigrations(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if first == 0 || second != first {
		t.Fatalf("schema versions = %d then %d", first, second)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='downloads'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("downloads table count = %d", n)
	}
}

func TestRunMigrationsRecordsAppliedSteps(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	want := []string{"base_schema", "aux_tables", "forward_queue", "derived_and_engine", "work_columns", "download_columns", "message_archive", "story_message_ids"}
	for run := 0; run < 2; run++ {
		version, err := RunMigrations(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		if version != 1 {
			t.Fatalf("run %d: schema version = %d, want 1", run, version)
		}
		rows, err := db.QueryContext(ctx, `SELECT name, applied_at FROM tgdl_schema_migrations ORDER BY rowid`)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var name string
			var appliedAt int64
			if err := rows.Scan(&name, &appliedAt); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if appliedAt <= 0 {
				t.Fatalf("step %s recorded without an applied_at timestamp", name)
			}
			got = append(got, name)
		}
		rows.Close()
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("run %d: recorded steps = %v, want %v", run, got, want)
		}
	}
}

func TestStoryKeyMigrationPreservesRowsAndRejectsCollision(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "preserve", true: "collision"}[conflict], func(t *testing.T) {
			ctx := context.Background()
			db, err := Open(ctx, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Reader.Close()
			defer db.Writer.Close()
			if _, err = db.Writer.Exec(`INSERT INTO downloads(id,group_id,message_id,file_type,file_path,file_hash,pinned) VALUES(10,'42',7,'stories','kept.mp4','sha',1),(11,'42',8,'video','message.mp4','other',0)`); err != nil {
				t.Fatal(err)
			}
			if conflict {
				if _, err = db.Writer.Exec(`INSERT INTO downloads(group_id,message_id,file_type) VALUES('42',4294967303,'document')`); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				_, err = RunMigrations(ctx, db.Writer)
				if (err != nil) != conflict {
					t.Fatalf("conflict=%v %v", conflict, err)
				}
			}
			var id int64
			var path, hash string
			var pinned int
			if err = db.Reader.QueryRow(`SELECT message_id,file_path,file_hash,pinned FROM downloads WHERE id=10`).Scan(&id, &path, &hash, &pinned); err != nil {
				t.Fatal(err)
			}
			want := int64(4294967303)
			if conflict {
				want = 7
			}
			if id != want || path != "kept.mp4" || hash != "sha" || pinned != 1 {
				t.Fatalf("changed metadata %d %s %s %d", id, path, hash, pinned)
			}
			if err = db.Reader.QueryRow(`SELECT message_id FROM downloads WHERE id=11`).Scan(&id); err != nil || id != 8 {
				t.Fatalf("message moved %d %v", id, err)
			}
		})
	}
}

func TestOpenCreatesMissingDataDirectory(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "nested", "data")
	db, err := Open(context.Background(), dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
}

func TestOpenLegacyNoneDoesNotRebuildDatabase(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	legacy, err := sql.Open("sqlite", filepath.Join(dir, "db.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`PRAGMA auto_vacuum=NONE`,
		`CREATE TABLE legacy_payload (data BLOB)`,
		`WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2500) INSERT INTO legacy_payload SELECT zeroblob(4096) FROM n`,
		`DELETE FROM legacy_payload`,
		`INSERT INTO legacy_payload VALUES ('keep me')`,
	} {
		if _, err := legacy.Exec(stmt); err != nil {
			legacy.Close()
			t.Fatal(err)
		}
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		db, err := Open(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		var mode, free int
		var kept string
		if err := db.Writer.QueryRow(`PRAGMA auto_vacuum`).Scan(&mode); err != nil {
			t.Fatal(err)
		}
		if err := db.Writer.QueryRow(`PRAGMA freelist_count`).Scan(&free); err != nil {
			t.Fatal(err)
		}
		if err := db.Reader.QueryRow(`SELECT data FROM legacy_payload`).Scan(&kept); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if mode != 0 || free < 1000 || kept != "keep me" {
			t.Fatalf("startup rebuilt/changed legacy DB: mode=%d freelist=%d data=%q", mode, free, kept)
		}
	}
}

func TestEveryPooledConnectionHasRequiredSettings(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "data % # with spaces"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	for _, pool := range []*sql.DB{db.Writer, db.Reader} {
		pool.SetMaxIdleConns(0)
		for range 3 {
			conn, err := pool.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for setting, want := range map[string]int{"foreign_keys": 1, "busy_timeout": 5000, "synchronous": 1, "cache_size": -64000, "wal_autocheckpoint": 1000, "journal_size_limit": 67108864, "auto_vacuum": 2} {
				var value int
				err = conn.QueryRowContext(ctx, "PRAGMA "+setting).Scan(&value)
				if err != nil || value != want {
					conn.Close()
					t.Fatalf("%s=%d want=%d err=%v", setting, value, want, err)
				}
			}
			var journalMode string
			if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil || journalMode != "wal" {
				conn.Close()
				t.Fatalf("journal_mode=%q err=%v", journalMode, err)
			}
			conn.Close()
		}
	}
}

// TestWriterTransactionHoldsWriteLockFromBegin guards the _txlock=immediate
// writer DSN: a read-then-write transaction must hold the reserved lock from
// BEGIN, so a commit from another connection cannot land between its SELECT
// and UPDATE and fail the upgrade with SQLITE_BUSY/BUSY_SNAPSHOT (the race
// mode failures in archiveOne, markSeen and resync).
func TestWriterTransactionHoldsWriteLockFromBegin(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Writer.ExecContext(ctx, `INSERT INTO kv(key,value,updated_at) VALUES('probe','0',0)`); err != nil {
		t.Fatal(err)
	}
	// A second handle on the same file, like an ambient sweeper or a backup
	// connection, with a short busy timeout so the test stays fast.
	other, err := sql.Open("sqlite", sqliteuri.File(filepath.Join(dir, "db.sqlite"),
		url.Values{"_pragma": {"busy_timeout(100)"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	other.SetMaxOpenConns(1)

	tx, err := db.Writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var value string
	if err := tx.QueryRowContext(ctx, `SELECT value FROM kv WHERE key='probe'`).Scan(&value); err != nil {
		t.Fatal(err)
	}
	if _, err := other.ExecContext(ctx, `UPDATE kv SET value='other' WHERE key='probe'`); err == nil {
		t.Fatal("another connection committed inside a writer read-then-write transaction; BEGIN is not IMMEDIATE")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE kv SET value='writer' WHERE key='probe'`); err != nil {
		t.Fatalf("writer upgrade after SELECT: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := other.ExecContext(ctx, `UPDATE kv SET value='other' WHERE key='probe'`); err != nil {
		t.Fatalf("other connection still blocked after commit: %v", err)
	}
}

// TestRotatorPartialIndexExists verifies the disk rotator's candidate scan
// has a partial index (pinned=0, rescued_at IS NULL, created_at, id).
func TestRotatorPartialIndexExists(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var sql string
	if err := db.Reader.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_downloads_rotator'`).Scan(&sql); err != nil {
		t.Fatalf("rotator index missing: %v", err)
	}
	if !strings.Contains(sql, "pinned=0") || !strings.Contains(sql, "rescued_at IS NULL") || !strings.Contains(sql, "created_at") {
		t.Fatalf("rotator index definition = %q", sql)
	}
}

// TestCloseCheckpointsWALAndReopens verifies DB.Close checkpoints the WAL
// and leaves a database that opens again with its rows intact.
func TestCloseCheckpointsWALAndReopens(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.ExecContext(ctx, `INSERT INTO kv(key,value,updated_at) VALUES('close-check','yes',0)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if info, err := os.Stat(filepath.Join(dir, "db.sqlite-wal")); err == nil && info.Size() != 0 {
		t.Fatalf("wal file is %d bytes after checkpointed close", info.Size())
	}
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var value string
	if err := reopened.Reader.QueryRowContext(ctx, `SELECT value FROM kv WHERE key='close-check'`).Scan(&value); err != nil || value != "yes" {
		t.Fatalf("value after reopen = %q, %v", value, err)
	}
}

func TestOriginMigrationPreservesExistingPendingWork(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	if _, err = db.Writer.Exec(`DROP INDEX idx_tgdl_work_priority; ALTER TABLE tgdl_work DROP COLUMN origin;
INSERT INTO tgdl_work(account_id,group_id,group_name,message_id,version,identity,media_type,file_name,file_size,body,created_at,updated_at) VALUES('one','42','Media',1,1,'document:1','document','file',4,X'01',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
	var origin, state string
	if err = db.Reader.QueryRow(`SELECT origin,status FROM tgdl_work WHERE message_id=1`).Scan(&origin, &state); err != nil || origin != "live" || state != "pending" {
		t.Fatalf("migrated=%s/%s %v", origin, state, err)
	}
}

func TestRunMigrationsAddsDurableQueuePauseState(t *testing.T) {
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	var paused, queueState int
	if err = db.Reader.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('tgdl_work') WHERE name='paused'`).Scan(&paused); err != nil {
		t.Fatal(err)
	}
	if err = db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_queue_state WHERE id=1`).Scan(&queueState); err != nil {
		t.Fatal(err)
	}
	if paused != 1 || queueState != 1 {
		t.Fatalf("queue schema paused=%d state=%d", paused, queueState)
	}
}

func TestForwardQueueMigrationPreservesProcessingAsUncertain(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Writer.Exec(`INSERT INTO tgdl_forward_queue(group_id,message_id,status,stage,destinations_json,created_at,updated_at) VALUES('-1001',44,'processing','native_forward','[{"settings":{"destination":"@a"},"status":"processing"}]',1,1),('-1001',46,'processing','native_forward','[{"settings":{"destination":"@a"},"status":"pending"}]',1,1)`); err != nil {
		t.Fatal(err)
	}
	_ = db.Reader.Close()
	_ = db.Writer.Close()
	db, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Reader.Close()
	defer db.Writer.Close()
	var status, reason string
	if err = db.Reader.QueryRow(`SELECT status,reason FROM tgdl_forward_queue WHERE group_id='-1001' AND message_id=44`).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || !strings.Contains(reason, "outcome was unknown") {
		t.Fatalf("recovered job status=%q reason=%q", status, reason)
	}
	// A job that never started sending is safe to run again.
	if err = db.Reader.QueryRow(`SELECT status FROM tgdl_forward_queue WHERE group_id='-1001' AND message_id=46`).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("job stopped before sending status=%q err=%v", status, err)
	}
	var paused int
	if err = db.Reader.QueryRow(`SELECT paused FROM tgdl_forward_queue_state WHERE id=1`).Scan(&paused); err != nil || paused != 0 {
		t.Fatalf("forward pause state=%d err=%v", paused, err)
	}
}

func TestForwardQueueMigrationKeepsCompletedScanDedupeAndHistory(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Reader.Close()
	defer db.Writer.Close()
	if _, err = db.Writer.Exec(`DROP INDEX idx_tgdl_forward_scan_once;
		ALTER TABLE tgdl_forward_queue DROP COLUMN source_kind;
		CREATE UNIQUE INDEX idx_tgdl_forward_scan_once ON tgdl_forward_queue(group_id,message_id) WHERE stage='scan_direct';
		INSERT INTO tgdl_forward_queue(group_id,message_id,status,stage,created_at,updated_at) VALUES('-1001',44,'forwarded','complete',1,2),('-1001',44,'forwarded','complete',3,4),('-1001',45,'pending','scan_direct',5,6)`); err != nil {
		t.Fatal(err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
	var rows, marked, completed int
	if err = db.Reader.QueryRow(`SELECT COUNT(*),SUM(source_kind='scan_direct'),SUM(stage='complete') FROM tgdl_forward_queue`).Scan(&rows, &marked, &completed); err != nil {
		t.Fatal(err)
	}
	if rows != 3 || marked != 2 || completed != 2 {
		t.Fatalf("migration changed legacy history: rows=%d marked=%d completed=%d", rows, marked, completed)
	}
	result, err := db.Writer.Exec(`INSERT INTO tgdl_forward_queue(group_id,message_id,status,stage,source_kind,created_at,updated_at) VALUES('-1001',44,'pending','scan_direct','scan_direct',7,7) ON CONFLICT(group_id,message_id) WHERE source_kind='scan_direct' DO NOTHING`)
	if err != nil {
		t.Fatal(err)
	}
	if inserted, err := result.RowsAffected(); err != nil || inserted != 0 {
		t.Fatalf("completed legacy scan was not deduped: inserted=%d err=%v", inserted, err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
	if err = db.Reader.QueryRow(`SELECT COUNT(*) FROM tgdl_forward_queue`).Scan(&rows); err != nil || rows != 3 {
		t.Fatalf("repeated migration changed queue history: rows=%d err=%v", rows, err)
	}
}

func TestRunMigrationsPreservesQueueWhenAddingRefreshRequirement(t *testing.T) {
	db, err := Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	if _, err := db.Writer.Exec(`ALTER TABLE tgdl_work DROP COLUMN refresh_required;
INSERT INTO tgdl_work(account_id,group_id,group_name,message_id,version,identity,media_type,file_name,file_size,body,created_at,updated_at) VALUES('one','42','Media',1,1,'document:1','document','file',4,X'01',1,1)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := RunMigrations(context.Background(), db.Writer); err != nil {
			t.Fatal(err)
		}
	}
	var account string
	var refresh int
	if err := db.Reader.QueryRow(`SELECT account_id,refresh_required FROM tgdl_work`).Scan(&account, &refresh); err != nil {
		t.Fatal(err)
	}
	if account != "one" || refresh != 0 {
		t.Fatalf("migration changed existing work: %q %d", account, refresh)
	}
}

func TestTTLMigrationAddsQueueLaneAndRebuildsPriorityIndex(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	if _, err = db.Writer.Exec(`DROP INDEX idx_tgdl_work_priority; ALTER TABLE tgdl_work DROP COLUMN ttl_seconds;
CREATE INDEX idx_tgdl_work_priority ON tgdl_work(status,paused,CASE origin WHEN 'history' THEN 1 ELSE 0 END,id);
INSERT INTO tgdl_work(account_id,group_id,group_name,message_id,version,identity,media_type,file_name,file_size,body,created_at,updated_at) VALUES('one','42','Media',1,1,'document:1','document','file',4,X'01',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
	var ttl int
	var index string
	if err = db.Reader.QueryRow(`SELECT ttl_seconds FROM tgdl_work WHERE message_id=1`).Scan(&ttl); err != nil || ttl != 0 {
		t.Fatalf("ttl=%d %v", ttl, err)
	}
	if err = db.Reader.QueryRow(`SELECT sql FROM sqlite_master WHERE name='idx_tgdl_work_priority'`).Scan(&index); err != nil || !strings.Contains(index, "ttl_seconds>0") {
		t.Fatalf("index=%s %v", index, err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
}

// A 3.14 database has no priority column and the old claim index (#140).
func TestPriorityMigrationRebuildsTheClaimIndex(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Writer.Close()
	defer db.Reader.Close()
	if _, err = db.Writer.Exec(`DROP INDEX idx_tgdl_work_priority; ALTER TABLE tgdl_work DROP COLUMN priority;
CREATE INDEX idx_tgdl_work_priority ON tgdl_work(status,paused,CASE WHEN ttl_seconds>0 THEN 0 WHEN origin='history' THEN 2 ELSE 1 END,id);
INSERT INTO tgdl_work(account_id,group_id,group_name,message_id,version,identity,media_type,file_name,file_size,body,created_at,updated_at) VALUES('one','42','Media',1,1,'document:1','document','file',4,X'01',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatal(err)
	}
	var priority int
	var state, index string
	if err = db.Reader.QueryRow(`SELECT priority,status FROM tgdl_work WHERE message_id=1`).Scan(&priority, &state); err != nil || priority != 0 || state != "pending" {
		t.Fatalf("migrated=%d/%s %v", priority, state, err)
	}
	if err = db.Reader.QueryRow(`SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_tgdl_work_priority'`).Scan(&index); err != nil || !strings.Contains(index, "priority>0") {
		t.Fatalf("claim index not rebuilt: %q %v", index, err)
	}
	if _, err = RunMigrations(ctx, db.Writer); err != nil {
		t.Fatalf("second run: %v", err)
	}
}
