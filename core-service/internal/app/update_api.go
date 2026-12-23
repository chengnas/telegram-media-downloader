package app

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/sqliteuri"
	"github.com/botnick/telegram-media-downloader/core-service/internal/version"
	"github.com/botnick/telegram-media-downloader/core-service/internal/ws"
)

// One-click update through the watchtower sidecar, the same flow as 2.x:
// ping watchtower → check the live DB → snapshot it to data/backups →
// verify the snapshot → POST /v1/update. The audit rows in update_history
// are promoted to success when the recreated container boots a new version.

const (
	updatePingTimeout    = 5 * time.Second
	updateTriggerTimeout = 15 * time.Second
)

var updateSnapshotName = regexp.MustCompile(`^db-pre-update-(\d{8}-\d{6})(?:-(?:\d{9}-)?[0-9a-f]+)?\.sqlite$`)
var updateOrderedSnapshotName = regexp.MustCompile(`^db-pre-update-(\d{8}-\d{6})-(\d{9})-[0-9a-f]+\.sqlite$`)

type updateError struct {
	code, msg string
	backup    map[string]any
}

func (e *updateError) Error() string { return e.msg }

func registerUpdateRoutes(mux *http.ServeMux, a *App) {
	mux.Handle("GET /api/update/status", a.requireSession(http.HandlerFunc(a.handleUpdateStatus)))
	mux.Handle("POST /api/update", a.requireAdmin(http.HandlerFunc(a.handleUpdateRun)))
	mux.Handle("GET /api/auto-update/status", a.requireAdmin(http.HandlerFunc(a.handleAutoUpdateJob)))
	mux.Handle("GET /api/update/history", a.requireAdmin(http.HandlerFunc(a.handleUpdateHistory)))
	mux.Handle("POST /api/update/backup-protection/release", a.requireAdmin(http.HandlerFunc(a.handleReleaseUpdateProtection)))
}

func (a *App) handleReleaseUpdateProtection(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Confirm-Update-Stopped") != "yes" {
		writeJSONError(w, http.StatusBadRequest, "Confirm all updates have stopped before releasing backup protection")
		return
	}
	dir := filepath.Join(a.dataDir, "backups")
	unlock, err := lockUpdateSnapshots(r.Context(), dir)
	if err != nil {
		writeJSONError(w, http.StatusConflict, "Cannot acquire backup lock: "+err.Error())
		return
	}
	defer unlock()
	if err := a.releaseUpdateSnapshotsLocked(r.Context(), dir); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "Cannot release backup protection: "+err.Error())
		return
	}
	a.logf("WARNING: administrator manually released update backup protection and rotated old backups after confirming updates stopped")
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

func envInt(name string, fallback int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(name))); err == nil && n > 0 {
		return n
	}
	return fallback
}

// watchtowerToken prefers WATCHTOWER_HTTP_API_TOKEN, else the token the
// app generates once in data/watchtower/api-token for the bundled sidecar.
func (a *App) watchtowerToken() string {
	if token := strings.TrimSpace(os.Getenv("WATCHTOWER_HTTP_API_TOKEN")); token != "" {
		return token
	}
	file := filepath.Join(a.dataDir, "watchtower", "api-token")
	if raw, err := os.ReadFile(file); err == nil {
		return strings.TrimSpace(string(raw))
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err == nil {
		_ = os.MkdirAll(filepath.Dir(file), 0o755)
		if f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); err == nil {
			_, _ = f.WriteString(hex.EncodeToString(buf))
			_ = f.Close()
		}
	}
	if raw, err := os.ReadFile(file); err == nil {
		return strings.TrimSpace(string(raw))
	}
	return ""
}

// ensureWatchtowerToken creates data/watchtower/ at boot when the sidecar is
// wired, so Synology's Docker can bind-mount the token folder.
func (a *App) ensureWatchtowerToken() {
	if os.Getenv("WATCHTOWER_URL") != "" {
		_ = a.watchtowerToken()
	}
}

func (a *App) watchtowerEndpoint() (string, string, bool) {
	raw := strings.TrimRight(strings.TrimSpace(os.Getenv("WATCHTOWER_URL")), "/")
	if raw == "" {
		return "", "", false
	}
	if u, err := url.Parse(raw); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", "", false
	}
	token := a.watchtowerToken()
	if token == "" {
		return "", "", false
	}
	return raw, token, true
}

var inDocker = func() bool {
	_, err := os.Stat("/.dockerenv")
	return err == nil
}

func (a *App) autoUpdateStatus() map[string]any {
	endpoint, _, ok := a.watchtowerEndpoint()
	docker := inDocker()
	var shown any
	if ok {
		shown = endpoint
	}
	return map[string]any{"available": docker && ok, "inDocker": docker, "watchtowerConfigured": ok, "watchtowerUrl": shown, "overlayStallMs": envInt("UPDATE_OVERLAY_STALL_MS", 120000)}
}

func (a *App) handleUpdateStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, a.autoUpdateStatus())
}

func (a *App) handleAutoUpdateJob(w http.ResponseWriter, _ *http.Request) {
	a.updateMu.Lock()
	status := cloneConfigValue(a.updateStatus)
	a.updateMu.Unlock()
	writeJSON(w, 200, status)
}

func (a *App) handleUpdateHistory(w http.ResponseWriter, r *http.Request) {
	_ = a.finalisePendingUpdates(r.Context())
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 {
		limit = 25
	}
	limit = min(limit, 200)
	rows, err := a.db.Reader.QueryContext(r.Context(), `SELECT id, from_version, to_version, from_instance_id, started_at, finished_at,
		status, error_code, error_msg, backup_path, backup_bytes FROM update_history ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		writeJSONError(w, 500, "Failed to read update history")
		return
	}
	defer rows.Close()
	history := []map[string]any{}
	for rows.Next() {
		var id, started int64
		var status string
		var from, to, instance, code, msg, path sql.NullString
		var finished, bytes sql.NullInt64
		if err := rows.Scan(&id, &from, &to, &instance, &started, &finished, &status, &code, &msg, &path, &bytes); err != nil {
			writeJSONError(w, 500, "Failed to read update history")
			return
		}
		history = append(history, map[string]any{"id": id, "from_version": updateNullString(from), "to_version": updateNullString(to), "from_instance_id": updateNullString(instance),
			"started_at": started, "finished_at": updateNullInt(finished), "status": status, "error_code": updateNullString(code), "error_msg": updateNullString(msg),
			"backup_path": updateNullString(path), "backup_bytes": updateNullInt(bytes)})
	}
	protection, err := updateSnapshotStatus(filepath.Join(a.dataDir, "backups"))
	if err != nil {
		writeJSONError(w, 500, "Failed to read update backup protection: "+err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"history": history, "backupProtection": protection})
}

func updateNullString(v sql.NullString) any {
	if v.Valid {
		return v.String
	}
	return nil
}

func updateNullInt(v sql.NullInt64) any {
	if v.Valid {
		return v.Int64
	}
	return nil
}

// finalisePendingUpdates promotes rows a previous container triggered (2.x
// or 3.x) once this process runs a different version, and marks rows older
// than UPDATE_STALL_AFTER_MS that never swapped as stalled.
func (a *App) finalisePendingUpdates(ctx context.Context) error {
	now := time.Now().UnixMilli()
	stall := int64(envInt("UPDATE_STALL_AFTER_MS", 10*60*1000))
	if _, err := a.db.Writer.ExecContext(ctx, `UPDATE update_history SET status='success', finished_at=?, to_version=?
		WHERE status='triggered' AND from_version IS NOT NULL AND from_version<>?`, now, version.AppVersion, version.AppVersion); err != nil {
		return err
	}
	_, err := a.db.Writer.ExecContext(ctx, `UPDATE update_history SET status='stalled', finished_at=?, error_code='STALL_TIMEOUT', error_msg=?
		WHERE status='triggered' AND ?-started_at>?`, now, fmt.Sprintf("Container did not recreate within %d min; watchtower swap likely never completed.", stall/60000), now, stall)
	return err
}

func (a *App) handleUpdateRun(w http.ResponseWriter, _ *http.Request) {
	a.updateMu.Lock()
	if a.updateStatus["running"] == true {
		a.updateMu.Unlock()
		writeJSON(w, 409, map[string]any{"error": "An update is already in progress", "code": "ALREADY_RUNNING"})
		return
	}
	done, ok := a.beginMaintenance()
	if !ok {
		a.updateMu.Unlock()
		writeJSONError(w, 503, "Server is stopping")
		return
	}
	started := time.Now()
	status := a.updateStatus
	status["attempts"] = jobCount(status["attempts"]) + 1
	status["running"], status["stage"], status["error"], status["result"] = true, "starting", nil, nil
	status["startedAt"], status["finishedAt"], status["durationMs"] = started.UnixMilli(), 0, 0
	a.updateMu.Unlock()
	go func() {
		defer done()
		result, err := a.runAutoUpdate(a.ctx)
		a.updateMu.Lock()
		status := a.updateStatus
		status["running"], status["finishedAt"], status["durationMs"] = false, time.Now().UnixMilli(), time.Since(started).Milliseconds()
		payload := map[string]any{"kind": "autoUpdate"}
		if err != nil {
			status["stage"], status["error"] = "error", err.Error()
			status["failures"] = jobCount(status["failures"]) + 1
			payload["error"] = err.Error()
		} else {
			status["stage"], status["result"] = "done", result
			status["successes"] = jobCount(status["successes"]) + 1
		}
		a.updateMu.Unlock()
		if err != nil {
			a.hub.Broadcast(ws.Event{Type: "update_done", Flat: true, Payload: payload})
		}
	}()
	writeJSON(w, 200, map[string]any{"success": true, "started": true})
}

func (a *App) runAutoUpdate(ctx context.Context) (map[string]any, error) {
	from := version.AppVersion
	fail := func(err error) (map[string]any, error) {
		code, msg := "UNKNOWN", err.Error()
		var backupPath, backupBytes any
		var ue *updateError
		if errors.As(err, &ue) {
			code = ue.code
			if ue.backup != nil {
				backupPath, backupBytes = ue.backup["path"], ue.backup["sizeBytes"]
			}
		}
		now := time.Now().UnixMilli()
		if _, err := a.db.Writer.ExecContext(context.WithoutCancel(ctx), `INSERT INTO update_history(from_version,started_at,finished_at,status,error_code,error_msg,backup_path,backup_bytes)
			VALUES(?,?,?,'failed',?,?,?,?)`, from, now, now, code, msg, backupPath, backupBytes); err != nil {
			a.logf("update history record failed (%s): %v", code, err)
		}
		return nil, err
	}
	status := a.autoUpdateStatus()
	if status["available"] != true {
		why := "Watchtower sidecar is not configured. Use the bundled docker-compose.yml (it includes the watchtower service) and set WATCHTOWER_HTTP_API_TOKEN in .env."
		if status["inDocker"] != true {
			why = "Auto-update only works inside Docker (the dashboard process is not running in a container)."
		}
		return fail(&updateError{code: "AUTO_UPDATE_UNAVAILABLE", msg: why})
	}
	unlock, err := lockUpdateSnapshots(ctx, filepath.Join(a.dataDir, "backups"))
	if err != nil {
		return fail(&updateError{code: "BACKUP_FAILED", msg: "Pre-update DB snapshot failed: " + err.Error()})
	}
	defer unlock()
	endpoint, token, _ := a.watchtowerEndpoint()
	if err := pingWatchtower(ctx, endpoint, token); err != nil {
		return fail(err)
	}
	if err := quickCheck(ctx, a.db.Writer); err != nil {
		return fail(&updateError{code: "DB_CORRUPT", msg: "Live DB integrity check failed — " + err.Error() + ". Refusing to snapshot a corrupt DB; run \"Maintenance → DB integrity\" and recover before retrying."})
	}
	// Existing backups may already be needed for a rollback, including after an
	// older process crashed. Protect them before any snapshot can be pruned.
	if err := protectUpdateSnapshots(filepath.Join(a.dataDir, "backups")); err != nil {
		return fail(&updateError{code: "BACKUP_FAILED", msg: "Could not protect update snapshots: " + err.Error()})
	}
	a.logf("WARNING: %s", updateSnapshotProtectionMessage(filepath.Join(a.dataDir, "backups")))
	backup, err := a.snapshotForUpdateLocked(ctx)
	if err != nil {
		var ue *updateError
		if errors.As(err, &ue) {
			return fail(err)
		}
		return fail(&updateError{code: "BACKUP_FAILED", msg: "Pre-update DB snapshot failed: " + err.Error()})
	}
	// Record and announce before watchtower stops this container.
	if _, err := a.db.Writer.ExecContext(ctx, `INSERT INTO update_history(from_version,started_at,status,backup_path,backup_bytes) VALUES(?,?,'triggered',?,?)`,
		from, time.Now().UnixMilli(), backup["path"], backup["sizeBytes"]); err != nil {
		a.logf("update history trigger record failed: %v", err)
	}
	a.hub.Broadcast(ws.Event{Type: "update_started", Flat: true, Payload: map[string]any{"backup": backup}})
	if err := triggerWatchtower(ctx, endpoint, token); err != nil {
		if errors.Is(err, errUpdateTriggerUnknown) {
			a.logf("WARNING: Watchtower trigger outcome is unknown; update may still be running: %v", err)
			return map[string]any{"backup": backup, "triggerOutcome": "unknown"}, nil
		}
		if _, err := a.db.Writer.ExecContext(context.WithoutCancel(ctx), `UPDATE update_history SET status='failed', finished_at=?, error_code='TRIGGER_FAILED', error_msg=?
			WHERE id=(SELECT max(id) FROM update_history WHERE status='triggered')`, time.Now().UnixMilli(), "Watchtower trigger failed: "+err.Error()); err != nil {
			a.logf("update history trigger failure record failed: %v", err)
		}
		return nil, &updateError{code: "TRIGGER_FAILED", msg: "Watchtower trigger failed: " + err.Error(), backup: backup}
	}
	return map[string]any{"backup": backup}, nil
}

func pingWatchtower(ctx context.Context, endpoint, token string) error {
	ctx, cancel := context.WithTimeout(ctx, updatePingTimeout)
	defer cancel()
	// GET / — `HEAD /v1/update` would make watchtower start pulling.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/", nil)
	if err != nil {
		return &updateError{code: "WATCHTOWER_UNREACHABLE", msg: "Watchtower preflight failed — " + err.Error()}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		reason := "unreachable: " + err.Error()
		if ctx.Err() != nil {
			reason = fmt.Sprintf("ping timed out after %dms", updatePingTimeout.Milliseconds())
		}
		return &updateError{code: "WATCHTOWER_UNREACHABLE", msg: "Watchtower preflight failed — " + reason + ". The sidecar may be down or the WATCHTOWER_URL / token is wrong."}
	}
	res.Body.Close()
	switch {
	case res.StatusCode == 401 || res.StatusCode == 403:
		return &updateError{code: "WATCHTOWER_UNAUTHENTICATED", msg: fmt.Sprintf("Watchtower preflight failed — watchtower returned HTTP %d — token rejected. Re-generate WATCHTOWER_HTTP_API_TOKEN in .env (it must match the watchtower sidecar) and recreate the watchtower service.", res.StatusCode)}
	case res.StatusCode >= 500:
		return &updateError{code: "WATCHTOWER_UNREACHABLE", msg: fmt.Sprintf("Watchtower preflight failed — watchtower returned HTTP %d. The sidecar may be down or the WATCHTOWER_URL / token is wrong.", res.StatusCode)}
	}
	return nil
}

var errUpdateTriggerUnknown = errors.New("Watchtower trigger outcome unknown")

func triggerWatchtower(ctx context.Context, endpoint, token string) error {
	ctx, cancel := context.WithTimeout(ctx, updateTriggerTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v1/update", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		// The request outcome is unknown; the durable protection must remain.
		return fmt.Errorf("%w: %v", errUpdateTriggerUnknown, err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		buf := make([]byte, 200)
		n, _ := res.Body.Read(buf)
		return fmt.Errorf("watchtower /v1/update returned %d %s", res.StatusCode, strings.TrimSpace(string(buf[:n])))
	}
	return nil
}

func quickCheck(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA quick_check`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var results []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return err
		}
		results = append(results, line)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(results) != 1 || results[0] != "ok" {
		return fmt.Errorf("quick_check failed — %s", strings.Join(results[:min(len(results), 5)], "; "))
	}
	return nil
}

// lockUpdateSnapshots holds a cross-process lock until the update trigger ends.
func lockUpdateSnapshots(ctx context.Context, dir string) (func(), error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lockDB, err := sql.Open("sqlite", sqliteuri.File(filepath.Join(dir, ".update-snapshot-lock.sqlite"), url.Values{"_pragma": {"busy_timeout(60000)"}}))
	if err != nil {
		return nil, err
	}
	conn, err := lockDB.Conn(ctx)
	if err != nil {
		lockDB.Close()
		return nil, err
	}
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		conn.Close()
		lockDB.Close()
		return nil, fmt.Errorf("lock snapshot directory: %w", err)
	}
	return func() {
		_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		_ = conn.Close()
		_ = lockDB.Close()
	}, nil
}

func (a *App) snapshotForUpdate(ctx context.Context) (map[string]any, error) {
	unlock, err := lockUpdateSnapshots(ctx, filepath.Join(a.dataDir, "backups"))
	if err != nil {
		return nil, err
	}
	defer unlock()
	return a.snapshotForUpdateLocked(ctx)
}

// snapshotForUpdateLocked verifies a private snapshot before publishing it.
// The caller must hold the backup directory lock.
func (a *App) snapshotForUpdateLocked(ctx context.Context) (backup map[string]any, resultErr error) {
	dir := filepath.Join(a.dataDir, "backups")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	status, err := updateSnapshotStatus(dir)
	if err != nil {
		return nil, fmt.Errorf("check update backup capacity: %w", err)
	}
	if status.Protected {
		var pages, pageSize int64
		if err := a.db.Writer.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pages); err != nil {
			return nil, err
		}
		if err := a.db.Writer.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err != nil {
			return nil, err
		}
		if pageSize <= 0 || status.Count >= updateProtectedSnapshotLimit || pages > (updateProtectedBytesLimit-status.Bytes)/pageSize {
			return nil, &updateError{code: "BACKUP_CAPACITY", msg: "Protected update backups have reached their capacity limit. " + updateSnapshotProtectionMessage(dir)}
		}
		free, err := updateBackupFreeBytes(dir)
		if err != nil {
			return nil, fmt.Errorf("check update backup free space: %w", err)
		}
		if free < updateBackupFreeReserve || pages > (free-updateBackupFreeReserve)/pageSize {
			return nil, &updateError{code: "BACKUP_CAPACITY", msg: "Not enough free disk space for the snapshot while retaining a 512 MiB reserve. Free disk space and retry. " + updateSnapshotProtectionMessage(dir)}
		}
	}
	tmp, err := os.MkdirTemp(dir, ".update-snapshot-")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := os.RemoveAll(tmp); err != nil {
			cleanupErr := fmt.Errorf("remove temporary snapshot %s: %w", tmp, err)
			if resultErr != nil {
				var ue *updateError
				if errors.As(resultErr, &ue) {
					resultErr = &updateError{code: ue.code, msg: ue.msg + "; " + cleanupErr.Error()}
				} else {
					resultErr = errors.Join(resultErr, cleanupErr)
				}
			} else {
				a.logf("update snapshot cleanup failed: %v", cleanupErr)
			}
		}
	}()
	path := filepath.Join(tmp, "snapshot.sqlite")
	ctx, cancel := context.WithTimeout(ctx, time.Duration(envInt("UPDATE_SNAPSHOT_TIMEOUT_MS", 15*60*1000))*time.Millisecond)
	defer cancel()
	if _, err := a.db.Writer.ExecContext(ctx, `VACUUM INTO ?`, path); err != nil {
		return nil, err
	}
	if err := verifyUpdateSnapshot(ctx, path); err != nil {
		return nil, &updateError{code: "BACKUP_VERIFY_FAILED", msg: "Pre-update snapshot verification failed: " + err.Error()}
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if status.Protected && info.Size() > updateProtectedBytesLimit-status.Bytes {
		return nil, &updateError{code: "BACKUP_CAPACITY", msg: "Protected update backups have reached their capacity limit. " + updateSnapshotProtectionMessage(dir)}
	}

	// Advance beyond previously published timestamps even if the clock moves back.
	stamp := time.Now().UTC()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		match := updateOrderedSnapshotName.FindStringSubmatch(entry.Name())
		if match == nil {
			continue
		}
		previous, err := time.Parse("20060102-150405.000000000", match[1]+"."+match[2])
		if err == nil && !previous.Before(stamp) {
			stamp = previous.Add(time.Nanosecond)
		}
	}
	// Link is atomic and refuses to replace an existing file.
	for {
		random := make([]byte, 16)
		if _, err := rand.Read(random); err != nil {
			return nil, err
		}
		dst := filepath.Join(dir, fmt.Sprintf("db-pre-update-%s-%09d-%s.sqlite", stamp.Format("20060102-150405"), stamp.Nanosecond(), hex.EncodeToString(random)))
		if err := os.Link(path, dst); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return nil, fmt.Errorf("publish snapshot: %w", err)
		}
		backup = map[string]any{"path": dst, "sizeBytes": info.Size()}
		if err := pruneUpdateSnapshots(dir, dst); err != nil {
			a.logf("update snapshot prune failed: %v", err)
		}
		return backup, nil
	}
}

// updateSnapshotProtection disables pruning until an operator has confirmed all
// Watchtower updates have stopped and removes this file from data/backups.
// Neither a timeout, an HTTP response, a restart, nor a stalled history entry
// proves that an asynchronous update has finished. The marker deliberately
// survives all of them. Capacity limits bound further protected snapshots.
const updateSnapshotProtection = ".update-snapshots-protected"
const updateProtectedSnapshotLimit = 50
const updateProtectedBytesLimit int64 = 10 * 1024 * 1024 * 1024
const updateBackupFreeReserve int64 = 512 * 1024 * 1024

type updateBackupProtectionStatus struct {
	Protected  bool   `json:"protected"`
	Count      int    `json:"count"`
	Bytes      int64  `json:"bytes"`
	CountLimit int    `json:"countLimit"`
	BytesLimit int64  `json:"bytesLimit"`
	MarkerPath string `json:"markerPath"`
	Recovery   string `json:"recovery"`
}

func updateSnapshotStatus(dir string) (updateBackupProtectionStatus, error) {
	s := updateBackupProtectionStatus{CountLimit: updateProtectedSnapshotLimit, BytesLimit: updateProtectedBytesLimit, MarkerPath: filepath.Join(dir, updateSnapshotProtection), Recovery: updateSnapshotProtectionMessage(dir)}
	if _, err := os.Lstat(s.MarkerPath); err == nil {
		s.Protected = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return s, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	for _, entry := range entries {
		if !updateSnapshotName.MatchString(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return s, err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		s.Count++
		if info.Size() > math.MaxInt64-s.Bytes {
			s.Bytes = math.MaxInt64
		} else {
			s.Bytes += info.Size()
		}
	}
	return s, nil
}

func updateSnapshotProtectionMessage(dir string) string {
	return fmt.Sprintf("Update state may be unknown; automatic snapshot pruning is skipped to preserve rollback files (protection marker %q). Updates can continue until the protected backup capacity limit is reached. To resume retention, stop Watchtower and all other dashboard instances, confirm no update is running and older snapshots are no longer needed for rollback, then as administrator POST /api/update/backup-protection/release with X-Confirm-Update-Stopped: yes. This verifies the newest backup and rotates old backups under lock before removing protection; deleting the marker alone does not restore capacity.", filepath.Join(dir, updateSnapshotProtection))
}

// The caller holds the snapshot directory lock. Sync both the marker and its
// directory before triggering Watchtower so a crash cannot silently lose it.
func protectUpdateSnapshots(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, updateSnapshotProtection), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// releaseUpdateSnapshotsLocked is only called after an administrator confirms
// that all updates have stopped. Keep the durable marker until rotation succeeds:
// a failed cleanup must never silently re-enable automatic pruning.
func (a *App) releaseUpdateSnapshotsLocked(ctx context.Context, dir string) error {
	return a.releaseUpdateSnapshotsWithRemoveLocked(ctx, dir, os.Remove)
}

func (a *App) releaseUpdateSnapshotsWithRemoveLocked(ctx context.Context, dir string, remove func(string) error) error {
	if err := protectUpdateSnapshots(dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	sizes := make(map[string]int64)
	for _, entry := range entries {
		if !updateSnapshotName.MatchString(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		names = append(names, entry.Name())
		sizes[entry.Name()] = info.Size()
	}
	sortUpdateSnapshotNames(names)
	if len(names) > 0 {
		if err := verifyUpdateSnapshot(ctx, filepath.Join(dir, names[0])); err != nil {
			return fmt.Errorf("verify newest retained snapshot: %w", err)
		}
	}
	// Reserve both a count slot and enough bytes for the next live DB snapshot,
	// even when UPDATE_BACKUP_KEEP is configured above the protected limits.
	var pages, pageSize int64
	if err := a.db.Writer.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pages); err != nil {
		return err
	}
	if err := a.db.Writer.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err != nil {
		return err
	}
	if pages < 0 || pageSize <= 0 || pages > updateProtectedBytesLimit/pageSize {
		return errors.New("live database exceeds update backup capacity")
	}
	budget := updateProtectedBytesLimit - pages*pageSize
	if len(names) > 0 && sizes[names[0]] > budget {
		return errors.New("newest snapshot leaves insufficient capacity for the next update")
	}
	keep := min(envInt("UPDATE_BACKUP_KEEP", 5), updateProtectedSnapshotLimit-1)
	var removeErrs []error
	for _, name := range names {
		if keep > 0 && sizes[name] <= budget {
			keep--
			budget -= sizes[name]
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErrs = append(removeErrs, fmt.Errorf("remove snapshot %s: %w", name, err))
		}
	}
	if err := errors.Join(removeErrs...); err != nil {
		return err
	}
	// Persist deletions before releasing protection. On any failure the caller
	// receives an error and can retry explicit recovery safely.
	if err := syncUpdateSnapshotDir(dir); err != nil {
		return err
	}
	if err := remove(filepath.Join(dir, updateSnapshotProtection)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncUpdateSnapshotDir(dir); err != nil {
		return errors.Join(err, protectUpdateSnapshots(dir))
	}
	return nil
}

func syncUpdateSnapshotDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func sortUpdateSnapshotNames(names []string) {
	sort.Slice(names, func(i, j int) bool {
		const prefix = "db-pre-update-"
		si, sj := names[i][len(prefix):len(prefix)+15], names[j][len(prefix):len(prefix)+15]
		if si != sj {
			return si > sj
		}
		oi, oj := updateOrderedSnapshotName.MatchString(names[i]), updateOrderedSnapshotName.MatchString(names[j])
		if oi != oj {
			return oi
		}
		return names[i] > names[j]
	})
}

// pruneUpdateSnapshots retains the newest backups and any explicitly protected
// snapshot, even if its timestamp sorts behind existing files.
func pruneUpdateSnapshots(dir string, protected ...string) error {
	return pruneUpdateSnapshotsWithRemove(dir, os.Remove, protected...)
}

func pruneUpdateSnapshotsWithRemove(dir string, remove func(string) error, protected ...string) error {
	if _, err := os.Lstat(filepath.Join(dir, updateSnapshotProtection)); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check snapshot protection: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() && updateSnapshotName.MatchString(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	sortUpdateSnapshotNames(names)
	keep := envInt("UPDATE_BACKUP_KEEP", 5)
	protectedNames := make(map[string]bool)
	for _, path := range protected {
		protectedNames[filepath.Base(path)] = true
	}
	// Protected snapshots count toward the retention limit.
	for _, name := range names {
		if protectedNames[name] {
			keep--
		}
	}
	var removeErrs []error
	for _, name := range names {
		if protectedNames[name] {
			continue
		}
		if keep > 0 {
			keep--
			continue
		}
		if err := remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErrs = append(removeErrs, fmt.Errorf("remove snapshot %s: %w", name, err))
		}
	}
	return errors.Join(removeErrs...)
}

func verifyUpdateSnapshot(ctx context.Context, path string) error {
	if _, err := os.Stat(path); err != nil {
		return errors.New("snapshot file missing")
	}
	db, err := sql.Open("sqlite", sqliteuri.File(path, url.Values{"mode": {"ro"}}))
	if err != nil {
		return err
	}
	defer db.Close()
	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='downloads'`).Scan(&name); err != nil {
		return errors.New("snapshot missing downloads table")
	}
	if err := quickCheck(ctx, db); err != nil {
		return fmt.Errorf("snapshot %w", err)
	}
	return nil
}
