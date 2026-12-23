package engine

import (
	"context"
	"testing"
	"time"
)

func TestManualRetriesGiveFreshFloodWaitBudget(t *testing.T) {
	for _, mode := range []string{"batch", "stopped-single", "active-single", "active-all"} {
		t.Run(mode, func(t *testing.T) {
			s := testStore(t)
			ctx := context.Background()
			if _, _, err := enqueueWork(ctx, s.writer, "one", Target{}, testMessage(10, 0, 10), 10, "live"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.writer.Exec(`UPDATE tgdl_work SET status='failed',paused=1,claim_generation=1,attempts=3,retry_at=99,flood_wait_ms=1800000,error='budget exhausted'`); err != nil {
				t.Fatal(err)
			}
			var group string
			if err := s.reader.QueryRow(`SELECT group_id FROM tgdl_work WHERE message_id=10`).Scan(&group); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "batch":
				tx, err := s.writer.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if n, err := RequeueFailedTx(ctx, tx, group); err != nil || n != 1 {
					t.Fatalf("retry=%d err=%v", n, err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "stopped-single":
				if ok, err := RetryFailed(ctx, s.writer, group, 10); err != nil || !ok {
					t.Fatalf("retry=%v err=%v", ok, err)
				}
			case "active-single":
				if ok, err := s.RetryJob(ctx, group+"_10"); err != nil || !ok {
					t.Fatalf("retry=%v err=%v", ok, err)
				}
			case "active-all":
				if n, err := s.RetryAll(ctx); err != nil || n != 1 {
					t.Fatalf("retry=%d err=%v", n, err)
				}
			}
			work, err := s.Claim(ctx, []string{"one"}, time.Now())
			if err != nil || work == nil {
				t.Fatalf("claim=%+v err=%v", work, err)
			}
			if total, err := s.AddFloodWait(ctx, work.ID, work.Generation, time.Second); err != nil || total != time.Second {
				t.Fatalf("fresh FloodWait total=%v err=%v", total, err)
			}
		})
	}
}

func TestRequeueFailedTxOnlyTouchesFailedRowsWithABody(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	for _, id := range []int{10, 11, 12, 13} {
		if _, _, err := enqueueWork(ctx, s.writer, "one", Target{}, testMessage(id, 0, int64(id)), id, "live"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.writer.Exec(`UPDATE tgdl_work SET status='failed',attempts=3,retry_at=99,flood_wait_ms=1800000,error='boom' WHERE message_id=10;
		UPDATE tgdl_work SET status='completed',body=X'' WHERE message_id=11;
		UPDATE tgdl_work SET status='failed',body=X'' WHERE message_id=12;
		INSERT INTO tgdl_work(account_id,group_id,group_name,message_id,version,source_pts,identity,media_type,file_name,file_size,body,created_at,updated_at,origin,status)
		SELECT account_id,'-100other',group_name,10,version,source_pts,identity,media_type,file_name,file_size,body,created_at,updated_at,origin,'failed' FROM tgdl_work WHERE message_id=13`); err != nil {
		t.Fatal(err)
	}
	var group string
	if err := s.reader.QueryRow(`SELECT group_id FROM tgdl_work WHERE message_id=10 AND group_id<>'-100other'`).Scan(&group); err != nil {
		t.Fatal(err)
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for id, want := range map[int64]bool{10: true, 11: false, 12: true, 13: false, 99: false} {
		if got, err := FailedTx(ctx, tx, group, id); err != nil || got != want {
			t.Fatalf("FailedTx(%d)=%t %v want %t", id, got, err, want)
		}
	}
	n, err := RequeueFailedTx(ctx, tx, group)
	if err != nil || n != 1 {
		t.Fatalf("requeued=%d %v", n, err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var status, origin string
	var attempts, retryAt, floodWait int
	var detail any
	if err = s.reader.QueryRow(`SELECT status,origin,attempts,retry_at,flood_wait_ms,error FROM tgdl_work WHERE group_id=? AND message_id=10`, group).Scan(&status, &origin, &attempts, &retryAt, &floodWait, &detail); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || origin != "history" || attempts != 0 || retryAt != 0 || floodWait != 0 || detail != nil {
		t.Fatalf("requeued row status=%s origin=%s attempts=%d retry=%d flood_wait_ms=%d error=%v", status, origin, attempts, retryAt, floodWait, detail)
	}
	for _, check := range []struct {
		group string
		id    int
		want  string
	}{{group, 11, "completed"}, {group, 12, "failed"}, {"-100other", 10, "failed"}} {
		if err = s.reader.QueryRow(`SELECT status FROM tgdl_work WHERE group_id=? AND message_id=?`, check.group, check.id).Scan(&status); err != nil || status != check.want {
			t.Fatalf("%s/%d status=%s %v want %s", check.group, check.id, status, err, check.want)
		}
	}
}
