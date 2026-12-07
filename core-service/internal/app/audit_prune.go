package app

import (
	"context"
	"fmt"
	"time"
)

// Audit tables are diagnostic logs, not the library: the forward-queue,
// cluster and MCP audit trails keep the processing-history window (30 days)
// by default, and the audit pruner deletes older rows in small batches so
// the single writer is never held for long.
//
// The message archive (tgdl_chat_messages) is different: it is a deliberate
// long-term store — "kept after Telegram deletes it" — so its retention is
// off (0, keep forever) unless an operator sets
// advanced.audit.chatMessagesRetentionDays. Deleting the FTS rows goes
// through the archive's own DELETE triggers, so search stays consistent.
const (
	auditRetentionDefaultDays = 30
	auditPruneBatch           = 5000
)

func auditRetentionDays(cfg map[string]any) int64 {
	audit := objectAt(cfg, "advanced", "audit")
	return max(1, min(3650, int64(number(audit["retentionDays"], auditRetentionDefaultDays))))
}

func chatMessagesRetentionDays(cfg map[string]any) int64 {
	audit := objectAt(cfg, "advanced", "audit")
	return max(0, min(3650, int64(number(audit["chatMessagesRetentionDays"], 0))))
}

func (a *App) runAuditPruner(ctx context.Context) {
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if _, err := a.pruneAuditTables(ctx, time.Now()); err != nil && ctx.Err() == nil && a.output != nil {
			fmt.Fprintf(a.output, "Audit retention cleanup failed: %v\n", err)
		}
		timer.Reset(6 * time.Hour)
	}
}

func (a *App) pruneAuditTables(ctx context.Context, now time.Time) (int64, error) {
	cfg, err := a.config.Load(ctx)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-time.Duration(auditRetentionDays(cfg)) * 24 * time.Hour).UnixMilli()
	var removed int64
	for _, table := range []struct{ name, column, key string }{
		{"tgdl_forward_queue_audit", "created_at", "id"},
		{"cluster_audit", "ts", "id"},
		{"tgdl_mcp_audit", "occurred_at", "id"},
	} {
		n, err := a.pruneAuditTable(ctx, table.name, table.column, table.key, cutoff)
		removed += n
		if err != nil {
			return removed, err
		}
	}
	if days := chatMessagesRetentionDays(cfg); days > 0 {
		chatCutoff := now.Add(-time.Duration(days) * 24 * time.Hour).UnixMilli()
		n, err := a.pruneAuditTable(ctx, "tgdl_chat_messages", "archived_at", "rowid", chatCutoff)
		removed += n
		if err != nil {
			return removed, err
		}
	}
	return removed, ctx.Err()
}

// pruneAuditTable deletes rows older than cutoff in small batches. Table,
// column and key are internal constants, never operator input.
func (a *App) pruneAuditTable(ctx context.Context, table, column, key string, cutoff int64) (int64, error) {
	var removed int64
	for ctx.Err() == nil {
		result, err := a.db.Writer.ExecContext(ctx, `DELETE FROM `+table+` WHERE `+key+` IN (SELECT `+key+` FROM `+table+` WHERE `+column+`<? ORDER BY `+key+` LIMIT ?)`, cutoff, auditPruneBatch)
		if err != nil {
			return removed, err
		}
		n, _ := result.RowsAffected()
		removed += n
		if n < auditPruneBatch {
			break
		}
	}
	return removed, ctx.Err()
}
