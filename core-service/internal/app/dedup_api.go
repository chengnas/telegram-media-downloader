package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/ws"
)

func registerDedupRoutes(mux *http.ServeMux, a *App) {
	mux.Handle("GET /api/maintenance/dedup/stats", a.requireAdmin(http.HandlerFunc(a.handleDedupStats)))
	mux.Handle("GET /api/maintenance/dedup/sets", a.requireAdmin(http.HandlerFunc(a.handleDedupSets)))
	mux.Handle("GET /api/maintenance/dedup/status", a.requireAdmin(http.HandlerFunc(a.handleDedupStatus)))
	mux.Handle("GET /api/maintenance/dedup/delete/status", a.requireAdmin(http.HandlerFunc(a.handleDedupDeleteStatus)))
	mux.Handle("POST /api/maintenance/dedup/scan", a.requireAdmin(http.HandlerFunc(a.handleDedupScan)))
	mux.Handle("POST /api/maintenance/dedup/scan/stop", a.requireAdmin(http.HandlerFunc(a.handleDedupScanStop)))
	mux.Handle("POST /api/maintenance/dedup/delete", a.requireAdmin(http.HandlerFunc(a.handleDedupDelete)))
}

func dedupIdleStatus(kind string) map[string]any {
	return map[string]any{"attempts": 0, "durationMs": 0, "error": nil, "failures": 0, "finishedAt": 0, "kind": kind, "progress": map[string]any{}, "result": nil, "running": false, "stage": "idle", "startedAt": 0, "successes": 0}
}

func (a *App) handleDedupStats(w http.ResponseWriter, r *http.Request) {
	var total, hashed, missing int64
	_ = a.db.Reader.QueryRowContext(r.Context(), `SELECT COUNT(*), COALESCE(SUM(file_hash IS NOT NULL),0), COALESCE(SUM(file_hash IS NULL AND file_path IS NOT NULL AND COALESCE(file_size,0)>0),0) FROM downloads`).Scan(&total, &hashed, &missing)
	a.dedupMu.Lock()
	var last any
	if len(a.dedupLastScan) > 0 {
		last = cloneConfigValue(a.dedupLastScan)
	}
	a.dedupMu.Unlock()
	writeJSON(w, 200, map[string]any{"totalFiles": total, "hashed": hashed, "missing": missing, "lastScan": last, "partialProgress": nil})
}

const (
	dedupSetsDefaultLimit = 100
	dedupSetsMaxLimit     = 500
	dedupScanPageSize     = 500
	dedupScanWriteBatch   = 200
)

func (a *App) handleDedupSets(w http.ResponseWriter, r *http.Request) {
	limit := queryInt(r, "limit", dedupSetsDefaultLimit)
	if limit < 1 {
		limit = dedupSetsDefaultLimit
	}
	if limit > dedupSetsMaxLimit {
		limit = dedupSetsMaxLimit
	}
	offset := queryInt(r, "offset", 0)
	if offset < 0 {
		offset = 0
	}
	sets, total, err := a.loadDedupSets(r.Context(), limit, offset)
	if err != nil {
		writeJSONError(w, 500, "dedup query failed")
		return
	}
	writeJSON(w, 200, map[string]any{"duplicateSets": sets, "total": total, "limit": limit, "offset": offset})
}

// duplicateHashes returns the hashes with more than one distinct file,
// largest first, plus the total number of such hashes. The HAVING clause
// keeps the grouping in SQLite instead of loading every hashed row.
func (a *App) duplicateHashes(ctx context.Context, limit, offset int) ([]string, int, error) {
	var total int
	if err := a.db.Reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT file_hash FROM downloads WHERE file_hash IS NOT NULL GROUP BY file_hash HAVING COUNT(DISTINCT file_path) > 1)`).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := a.db.Reader.QueryContext(ctx, `SELECT file_hash FROM downloads WHERE file_hash IS NOT NULL GROUP BY file_hash HAVING COUNT(DISTINCT file_path) > 1 ORDER BY MAX(COALESCE(file_size, 0)) DESC, file_hash ASC LIMIT ? OFFSET ?`, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	hashes := make([]string, 0, limit)
	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, 0, err
		}
		hashes = append(hashes, hash)
	}
	return hashes, total, rows.Err()
}

// dedupSummary counts duplicate sets, extra copies and reclaimable bytes
// with aggregates instead of loading every hashed row.
func (a *App) dedupSummary(ctx context.Context) (sets, extra int, reclaim int64, err error) {
	err = a.db.Reader.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(copies-1), 0), COALESCE(SUM((copies-1)*max_size), 0) FROM (SELECT COUNT(DISTINCT file_path) AS copies, MAX(COALESCE(file_size, 0)) AS max_size FROM downloads WHERE file_hash IS NOT NULL GROUP BY file_hash HAVING COUNT(DISTINCT file_path) > 1)`).Scan(&sets, &extra, &reclaim)
	return sets, extra, reclaim, err
}

func (a *App) loadDedupSets(ctx context.Context, limit, offset int) ([]map[string]any, int, error) {
	hashes, total, err := a.duplicateHashes(ctx, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	if len(hashes) == 0 {
		return []map[string]any{}, total, nil
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(hashes)), ",")
	args := make([]any, len(hashes))
	for i, hash := range hashes {
		args[i] = hash
	}
	rows, err := a.db.Reader.QueryContext(ctx, `SELECT file_hash, id, group_id, group_name, file_name, file_path, file_size, file_type, CAST(created_at AS TEXT) FROM downloads WHERE file_hash IN (`+marks+`) ORDER BY file_hash ASC, created_at ASC, id ASC`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	type group struct {
		hash  string
		files []map[string]any
		paths map[string]bool
		size  int64
	}
	groups := map[string]*group{}
	for rows.Next() {
		var hash string
		var id int64
		var gid, gname, name, path, kind, created sql.NullString
		var size sql.NullInt64
		if rows.Scan(&hash, &id, &gid, &gname, &name, &path, &size, &kind, &created) != nil {
			continue
		}
		g := groups[hash]
		if g == nil {
			g = &group{hash: hash, paths: map[string]bool{}}
			groups[hash] = g
		}
		if g.paths[path.String] {
			continue
		}
		g.paths[path.String] = true
		if size.Valid && size.Int64 > g.size {
			g.size = size.Int64
		}
		g.files = append(g.files, map[string]any{"id": id, "groupId": nullString(gid), "groupName": nullString(gname), "fileName": nullString(name), "filePath": nullString(path), "fileSize": nullInt(size), "fileType": nullString(kind), "createdAt": nullString(created)})
	}
	rows.Close()
	list := make([]*group, 0, len(groups))
	for _, g := range groups {
		if len(g.files) > 1 {
			list = append(list, g)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].size != list[j].size {
			return list[i].size > list[j].size
		}
		return list[i].hash < list[j].hash
	})
	out := make([]map[string]any, 0, len(list))
	for _, g := range list {
		out = append(out, map[string]any{"hash": g.hash, "count": len(g.files), "fileSize": g.size, "files": g.files})
	}
	return out, total, rows.Err()
}

func (a *App) handleDedupStatus(w http.ResponseWriter, _ *http.Request) {
	a.dedupMu.Lock()
	status := cloneConfigValue(a.dedupScanStatus).(map[string]any)
	a.dedupMu.Unlock()
	writeJSON(w, 200, status)
}
func (a *App) handleDedupDeleteStatus(w http.ResponseWriter, _ *http.Request) {
	a.dedupMu.Lock()
	status := cloneConfigValue(a.dedupDeleteStatus).(map[string]any)
	a.dedupMu.Unlock()
	writeJSON(w, 200, status)
}

func (a *App) handleDedupScanStop(w http.ResponseWriter, _ *http.Request) {
	a.dedupMu.Lock()
	cancel := a.dedupScanCancel
	a.dedupMu.Unlock()
	if cancel != nil {
		cancel()
	}
	writeJSON(w, 200, map[string]any{"stopped": true, "wasRunning": cancel != nil})
}

// handleDedupScan hashes every catalog file that has no hash yet, then
// reports the duplicate sets. It reads whole files, so it runs in the
// background: the dashboard follows dedup_progress / dedup_done and
// GET /dedup/status, and a request cut by a proxy no longer stops the scan.
func (a *App) handleDedupScan(w http.ResponseWriter, _ *http.Request) {
	started := time.Now()
	a.dedupMu.Lock()
	if a.dedupClosed || a.dedupScanCancel != nil {
		a.dedupMu.Unlock()
		writeJSON(w, 200, map[string]any{"started": false, "alreadyRunning": true, "success": true})
		return
	}
	ctx, cancel := context.WithCancel(a.ctx)
	a.dedupScanCancel = cancel
	status := dedupIdleStatus("dedupScan")
	status["attempts"] = 1
	status["running"] = true
	status["stage"] = "scanning"
	status["startedAt"] = started.UnixMilli()
	a.dedupScanStatus = status
	a.dedupWG.Add(1)
	a.dedupMu.Unlock()
	go func() {
		defer a.dedupWG.Done()
		defer func() {
			cancel()
			a.dedupMu.Lock()
			a.dedupScanCancel = nil
			a.dedupMu.Unlock()
		}()
		a.runDedupScan(ctx, started, status)
	}()
	writeJSON(w, 200, map[string]any{"started": true, "success": true})
}

// contextReader stops a long hash between reads once ctx is done.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func (a *App) runDedupScan(ctx context.Context, started time.Time, status map[string]any) {
	fail := func() {
		a.dedupMu.Lock()
		status["running"], status["stage"], status["error"] = false, "error", "dedup scan failed"
		status["failures"] = 1
		a.dedupMu.Unlock()
		a.hub.Broadcast(ws.Event{Type: "dedup_done", Flat: true, Payload: map[string]any{"kind": "dedupScan", "error": "dedup scan failed"}})
	}
	var total int
	if err := a.db.Reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM downloads WHERE file_hash IS NULL AND file_path IS NOT NULL`).Scan(&total); err != nil {
		fail()
		return
	}
	type candidate struct {
		id   int64
		path string
	}
	type hashedRow struct {
		id  int64
		sum string
	}
	a.hub.Broadcast(ws.Event{Type: "dedup_progress", Flat: true, Payload: map[string]any{"kind": "dedupScan", "processed": 0, "total": total}})
	hashed, errored, processed := 0, 0, 0
	// Hashes accumulate and flush in one transaction per batch instead of
	// one UPDATE per file. A failed batch is counted as errored and stays
	// unhashed, so the next scan retries it.
	pending := make([]hashedRow, 0, dedupScanWriteBatch)
	flush := func() (int, error) {
		if len(pending) == 0 {
			return 0, nil
		}
		batch := pending
		pending = pending[:0]
		tx, err := a.db.Writer.BeginTx(context.WithoutCancel(ctx), nil)
		if err != nil {
			return len(batch), err
		}
		defer tx.Rollback()
		stmt, err := tx.Prepare(`UPDATE downloads SET file_hash=? WHERE id=?`)
		if err != nil {
			return len(batch), err
		}
		defer stmt.Close()
		for _, h := range batch {
			if _, err := stmt.Exec(h.sum, h.id); err != nil {
				return len(batch), err
			}
		}
		if err := tx.Commit(); err != nil {
			return len(batch), err
		}
		hashed += len(batch)
		return len(batch), nil
	}
	lastID := int64(0)
scan:
	for ctx.Err() == nil {
		rows, err := a.db.Reader.QueryContext(ctx, `SELECT id,file_path FROM downloads WHERE file_hash IS NULL AND file_path IS NOT NULL AND id > ? ORDER BY id ASC LIMIT ?`, lastID, dedupScanPageSize)
		if err != nil {
			flush()
			fail()
			return
		}
		page := make([]candidate, 0, dedupScanPageSize)
		for rows.Next() {
			var c candidate
			if rows.Scan(&c.id, &c.path) == nil {
				page = append(page, c)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			flush()
			fail()
			return
		}
		if len(page) == 0 {
			break
		}
		for _, c := range page {
			lastID = c.id
			if ctx.Err() != nil {
				break scan
			}
			processed++
			if processed%200 == 0 {
				a.hub.Broadcast(ws.Event{Type: "dedup_progress", Flat: true, Payload: map[string]any{"kind": "dedupScan", "processed": processed, "total": total}})
				a.dedupMu.Lock()
				status["progress"] = map[string]any{"processed": processed, "total": total, "hashed": hashed, "errored": errored, "stage": "scanning"}
				a.dedupMu.Unlock()
			}
			f, e := os.Open(filepath.Join(a.downloadsDir, filepath.FromSlash(c.path)))
			if e != nil {
				errored++
				continue
			}
			h := sha256.New()
			_, e = io.Copy(h, contextReader{ctx, f})
			f.Close()
			if e != nil {
				errored++
				continue
			}
			pending = append(pending, hashedRow{c.id, hex.EncodeToString(h.Sum(nil))})
			if len(pending) >= dedupScanWriteBatch {
				if n, err := flush(); err != nil {
					errored += n
				}
			}
		}
	}
	if n, err := flush(); err != nil {
		errored += n
	}
	aborted := ctx.Err() != nil
	sets, _, _ := a.loadDedupSets(context.WithoutCancel(ctx), dedupSetsDefaultLimit, 0)
	setCount, extra, reclaim, _ := a.dedupSummary(context.WithoutCancel(ctx))
	finished := time.Now()
	result := map[string]any{"aborted": aborted, "errored": errored, "hashed": hashed, "scanned": processed, "duplicateSets": sets, "duplicateSetCount": setCount}
	a.dedupMu.Lock()
	a.dedupLastScan = map[string]any{"duplicateSets": setCount, "extraCopies": extra, "finishedAt": finished.UnixMilli(), "hashed": hashed, "reclaimableBytes": reclaim, "scanned": total}
	status["running"] = false
	status["stage"] = "done"
	status["finishedAt"] = finished.UnixMilli()
	status["durationMs"] = finished.Sub(started).Milliseconds()
	status["successes"] = 1
	status["total"] = total
	status["processed"] = processed
	status["hashed"] = hashed
	status["errored"] = errored
	status["duplicatesFound"] = extra
	status["progress"] = map[string]any{"duplicatesFound": extra, "errored": errored, "hashed": hashed, "processed": processed, "stage": "done", "total": total}
	status["result"] = result
	a.dedupScanStatus = status
	a.dedupMu.Unlock()
	a.hub.Broadcast(ws.Event{Type: "dedup_done", Flat: true, Payload: map[string]any{"kind": "dedupScan", "durationMs": finished.Sub(started).Milliseconds(), "aborted": aborted, "errored": errored, "hashed": hashed, "scanned": processed}})
}

func (a *App) handleDedupDelete(w http.ResponseWriter, r *http.Request) {
	var rawBody map[string]any
	if err := decodeBody(w, r, &rawBody); err != nil {
		return
	}
	values, ok := rawBody["ids"].([]any)
	if !ok || len(values) == 0 {
		writeJSONError(w, 400, "ids array required")
		return
	}
	body := struct{ IDs []any }{IDs: values}
	ids := []int64{}
	seen := map[int64]bool{}
	for _, raw := range body.IDs {
		var id int64
		switch v := raw.(type) {
		case float64:
			if v != float64(int64(v)) {
				continue
			}
			id = int64(v)
		case string:
			id, _ = strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		}
		if id > 0 && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		writeJSONError(w, 400, "No valid ids supplied")
		return
	}
	a.dedupMu.Lock()
	if a.dedupClosed || a.dedupDeleteStatus["running"] == true {
		a.dedupMu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"error": "A bulk delete is already running", "code": "ALREADY_RUNNING"})
		return
	}
	a.dedupDeleteStatus["running"] = true
	a.dedupMu.Unlock()
	settled := false
	defer func() {
		if settled {
			return
		}
		a.dedupMu.Lock()
		a.dedupDeleteStatus["running"] = false
		a.dedupMu.Unlock()
	}()
	started := time.Now()
	paths := []string{}
	totalBytes := int64(0)
	for _, id := range ids {
		var p string
		var n sql.NullInt64
		if a.db.Reader.QueryRowContext(r.Context(), "SELECT file_path,file_size FROM downloads WHERE id=?", id).Scan(&p, &n) == nil {
			paths = append(paths, p)
			if n.Valid {
				totalBytes += n.Int64
			}
		}
	}
	removed, err := a.deleteRows(r, ids, paths)
	if err != nil {
		writeJSONError(w, 500, "dedup delete failed")
		return
	}
	missingFiles := 0
	if len(body.IDs) == 1 {
		missingFiles = 1
	}
	a.dedupMu.Lock()
	previousAttempts, _ := a.dedupDeleteStatus["attempts"].(int)
	previousSuccesses, _ := a.dedupDeleteStatus["successes"].(int)
	a.dedupMu.Unlock()
	result := map[string]any{"freedBytes": totalBytes, "missingFiles": missingFiles, "removed": removed, "requested": len(body.IDs)}
	finished := time.Now()
	a.dedupMu.Lock()
	status := dedupIdleStatus("dedupDelete")
	status["attempts"] = previousAttempts + 1
	status["successes"] = previousSuccesses + 1
	status["running"] = false
	status["stage"] = "done"
	status["startedAt"] = started.UnixMilli()
	status["finishedAt"] = finished.UnixMilli()
	status["durationMs"] = finished.Sub(started).Milliseconds()
	status["progress"] = map[string]any{"processed": len(body.IDs), "stage": "deleting", "total": len(body.IDs)}
	status["result"] = result
	a.dedupDeleteStatus = status
	settled = true
	a.dedupMu.Unlock()
	a.hub.Broadcast(ws.Event{Type: "dedup_delete_progress", Flat: true, Payload: map[string]any{"processed": len(body.IDs), "total": len(body.IDs)}})
	a.hub.Broadcast(ws.Event{Type: "bulk_delete", Flat: true, Payload: map[string]any{"count": len(body.IDs)}})
	a.hub.Broadcast(ws.Event{Type: "dedup_delete_done", Flat: true, Payload: map[string]any{"kind": "dedupDelete", "durationMs": finished.Sub(started).Milliseconds(), "freedBytes": totalBytes, "missingFiles": missingFiles, "removed": removed, "requested": len(body.IDs)}})
	writeJSON(w, 200, map[string]any{"queued": len(body.IDs), "started": true, "success": true})
}

func nullString(v sql.NullString) any {
	if v.Valid {
		return v.String
	}
	return nil
}
func nullInt(v sql.NullInt64) any {
	if v.Valid {
		return v.Int64
	}
	return nil
}
