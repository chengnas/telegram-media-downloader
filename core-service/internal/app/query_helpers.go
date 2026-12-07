package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// rowQuerier is the QueryRowContext surface shared by *sql.DB, *sql.Tx and
// *sql.Conn, so one helper serves reader queries and writer transactions.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// forwardPendingCount counts forward jobs that are queued or running.
func forwardPendingCount(ctx context.Context, q rowQuerier) (int, error) {
	var count int
	err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM tgdl_forward_queue WHERE status IN ('pending','processing')`).Scan(&count)
	return count, err
}

// selfPeerIDCacheTTL bounds how stale the cached cluster peer id can be:
// the id is generated once and kept in kv, and the owner checks that read
// it run on the hot message path.
const selfPeerIDCacheTTL = time.Minute

// selfPeerID returns this instance's cluster peer id ("" when the cluster
// was never initialised). A corrupt value is an error, like the inline
// reads it replaces.
func (a *App) selfPeerID(ctx context.Context) (string, error) {
	a.peerIDMu.Lock()
	if !a.peerIDCacheAt.IsZero() && time.Since(a.peerIDCacheAt) < selfPeerIDCacheTTL {
		defer a.peerIDMu.Unlock()
		return a.peerIDCache, nil
	}
	a.peerIDMu.Unlock()
	var raw string
	err := a.db.Reader.QueryRowContext(ctx, `SELECT value FROM kv WHERE key='peer_id'`).Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	var self string
	if err == nil {
		if err = json.Unmarshal([]byte(raw), &self); err != nil {
			return "", err
		}
	}
	a.peerIDMu.Lock()
	a.peerIDCache, a.peerIDCacheAt = self, time.Now()
	a.peerIDMu.Unlock()
	return self, nil
}
