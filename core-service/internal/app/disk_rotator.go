package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/botnick/telegram-media-downloader/core-service/internal/ws"
)

// The disk rotator enforces diskManagement.maxTotalSize the way 2.x did.
// While diskManagement.enabled is true, every sweepIntervalMin minutes it
// compares the bytes of the files on disk (each shared file once) with the
// cap and, above it,
// deletes the oldest rows (created_at, then id) until the total is back
// under the cap, at most advanced.diskRotator.maxDeletesPerSweep per sweep,
// advanced.diskRotator.sweepBatch rows per transaction.
//
// maxDeletesPerSweep stays a hard per-sweep cap: a large overage
// converges over several sweeps instead of deleting everything at once.
// When two consecutive sweeps delete
// nothing while still over the cap (everything left is protected), the
// rotator is stalled: a disk_rotator_stalled event is broadcast and the
// status page flags it, instead of sweeping forever in silence.
//
// Never rotated: pinned rows, rescued rows (their source was deleted on
// Telegram, so this copy is the only one), and rows whose file is still
// being published by a download. Deleting a row goes through the durable
// file-cleanup outbox, which removes the file only when no other row still
// references it and only inside the downloads root.
const (
	diskRotatorDefaultInterval = 10 // minutes
	diskRotatorDefaultBatch    = 50
	diskRotatorDefaultMax      = 5000
)

// diskRotatorStartDelay is the first pass after start or a settings change,
// so a freshly enabled cap does not wait a whole interval.
var diskRotatorStartDelay = 5 * time.Second

type diskRotatorSettings struct {
	enabled    bool
	capBytes   int64
	interval   time.Duration
	batch      int
	maxDeletes int
	// configErr reports a diskManagement.maxTotalSize that was saved before
	// validation existed (or written out of band): the value cannot be read,
	// so rotation stays off instead of silently treating it as "no cap".
	// Saving a new invalid value is rejected by handleAPIConfigSave.
	configErr error
}

type diskRotatorResult struct {
	Before   int64 `json:"before"`
	Deleted  int   `json:"deleted"`
	After    int64 `json:"after"`
	CapBytes int64 `json:"capBytes"`
}

var diskSizePattern = regexp.MustCompile(`(?i)^(\d+(?:\.\d+)?)\s*([KMGT]?B?)$`)

// parseDiskSize reads "10 GB", "500MB", "1.5 TB" or a byte count (binary
// units, as the settings page and 2.x use). Anything unparsable is 0, which
// means no cap: the rotator never deletes on a value it cannot read.
// Callers that accept a new value must use parseDiskSizeErr instead, so an
// invalid cap is rejected at save time rather than silently disabling
// rotation.
func parseDiskSize(value any) int64 {
	n, _ := parseDiskSizeErr(value)
	return n
}

// parseDiskSizeErr is parseDiskSize with the failure kept. Empty, nil and
// "0" mean "no cap" and are valid; any other value that does not parse is an
// error the caller must surface instead of treating as 0.
func parseDiskSizeErr(value any) (int64, error) {
	switch v := value.(type) {
	case nil:
		return 0, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > math.MaxInt64/2 {
			return 0, fmt.Errorf("invalid disk size %v: must be a non-negative number of bytes", v)
		}
		return int64(v), nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, nil
		}
		m := diskSizePattern.FindStringSubmatch(s)
		if m == nil {
			return 0, fmt.Errorf("invalid disk size %q: use a number with an optional KB/MB/GB/TB suffix, e.g. \"50 GB\"", v)
		}
		n, err := strconv.ParseFloat(m[1], 64)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("invalid disk size %q: use a number with an optional KB/MB/GB/TB suffix, e.g. \"50 GB\"", v)
		}
		unit := strings.TrimSuffix(strings.ToUpper(m[2]), "B")
		mult := map[string]float64{"": 1, "K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40}[unit]
		if bytes := n * mult; bytes < math.MaxInt64/2 {
			return int64(bytes), nil
		}
		return 0, fmt.Errorf("disk size %q is too large", v)
	default:
		return 0, fmt.Errorf("invalid disk size %v: must be a number or a size string like \"50 GB\"", value)
	}
}

func diskRotatorConfig(cfg map[string]any) diskRotatorSettings {
	dm, _ := cfg["diskManagement"].(map[string]any)
	adv := objectAt(cfg, "advanced", "diskRotator")
	minutes := int64(number(dm["sweepIntervalMin"], 0))
	if minutes == 0 {
		minutes = diskRotatorDefaultInterval
	}
	capBytes, configErr := parseDiskSizeErr(dm["maxTotalSize"])
	return diskRotatorSettings{
		enabled:    dm["enabled"] == true,
		capBytes:   capBytes,
		interval:   time.Duration(max(1, min(1440, minutes))) * time.Minute,
		batch:      int(clampConfigInt(adv["sweepBatch"], 1, 1000, diskRotatorDefaultBatch)),
		maxDeletes: int(clampConfigInt(adv["maxDeletesPerSweep"], 1, 100000, diskRotatorDefaultMax)),
		configErr:  configErr,
	}
}

type rotatedRow struct {
	id    int64
	group string
	path  sql.NullString
}

// sweepDiskRotator runs one pass. It returns ok=false when rotation is off
// or no cap is configured. Passes never overlap.
func (a *App) sweepDiskRotator(ctx context.Context) (diskRotatorResult, bool, error) {
	result, active, err := a.sweepDiskRotatorPass(ctx)
	if active && err == nil {
		a.trackRotatorStall(result)
	}
	return result, active, err
}

// trackRotatorStall counts consecutive sweeps that deleted nothing while
// still over the cap. The second one in a row broadcasts disk_rotator_stalled
// once (the status page keeps flagging it until a sweep makes progress or
// the total drops under the cap); any progress resets the count.
func (a *App) trackRotatorStall(result diskRotatorResult) {
	a.maintenanceMu.Lock()
	if result.Deleted == 0 && result.After > result.CapBytes {
		a.diskRotatorStalledSweeps++
	} else {
		a.diskRotatorStalledSweeps = 0
	}
	stalled := a.diskRotatorStalledSweeps >= 2
	becameStalled := stalled && !a.diskRotatorStalled
	a.diskRotatorStalled = stalled
	sweeps := a.diskRotatorStalledSweeps
	a.maintenanceMu.Unlock()
	if becameStalled {
		a.hub.Broadcast(ws.Event{Type: "disk_rotator_stalled", Flat: true, Payload: map[string]any{"before": result.Before, "after": result.After, "capBytes": result.CapBytes, "sweeps": sweeps}, Roles: []string{"admin"}})
	}
}

func (a *App) sweepDiskRotatorPass(ctx context.Context) (diskRotatorResult, bool, error) {
	a.diskRotatorMu.Lock()
	defer a.diskRotatorMu.Unlock()
	cfg, err := a.config.Load(ctx)
	if err != nil {
		return diskRotatorResult{}, false, err
	}
	set := diskRotatorConfig(cfg)
	if !set.enabled || set.capBytes <= 0 {
		return diskRotatorResult{}, false, nil
	}
	result := diskRotatorResult{CapBytes: set.capBytes}
	if result.Before, err = a.catalogBytes(ctx); err != nil {
		return result, true, err
	}
	result.After = result.Before
	if result.Before <= set.capBytes {
		return result, true, nil
	}
	a.mediaMu.RLock()
	defer a.mediaMu.RUnlock()
	if err := a.mediaWritable(ctx); err != nil {
		return result, true, err
	}
	total, budget := result.Before, set.maxDeletes
	var cleanupErr error
	for total > set.capBytes && budget > 0 {
		rows, err := a.rotateBatch(ctx, &total, set.capBytes, min(set.batch, budget))
		if err != nil {
			return result, true, errors.Join(err, cleanupErr)
		}
		if len(rows) == 0 {
			break // everything left is protected
		}
		result.Deleted += len(rows)
		budget -= len(rows)
		cleanupErr = errors.Join(cleanupErr, a.drainFileCleanup(ctx), a.library.CleanDerived(ctx))
		events := make([]ws.Event, 0, len(rows))
		for _, row := range rows {
			var path any
			if row.path.Valid && row.path.String != "" {
				path = row.path.String
			}
			events = append(events, ws.Event{Type: "file_deleted", Flat: true, Payload: map[string]any{"id": row.id, "groupId": row.group, "path": path, "source": "disk_rotator"}})
		}
		a.hub.BroadcastBatch(events)
	}
	if result.Deleted > 0 {
		// The sweep deleted rows: the cached total predates them.
		a.invalidateCatalogBytes()
	}
	if result.After, err = a.catalogBytes(ctx); err != nil {
		result.After = total
	}
	if result.Deleted > 0 {
		a.broadcastStatsUpdate(ctx)
	}
	return result, true, cleanupErr
}

func (a *App) catalogBytes(ctx context.Context) (int64, error) {
	// The epoch guard inside genCache keeps a query that started before
	// an invalidation from writing its older snapshot back over a
	// fresher value cached meanwhile (see gencache.go).
	return a.catalogCache.get(func() (int64, error) {
		var total int64
		err := a.db.Reader.QueryRowContext(ctx, catalogBytesQuery).Scan(&total)
		return total, err
	})
}

// catalogBytesTTL bounds how stale the catalog total may be. Readers that
// need a fresh value after a mutation call invalidateCatalogBytes first;
// anything else (space endpoint, stats push) tolerates a few seconds.
const catalogBytesTTL = 10 * time.Second

// invalidateCatalogBytes drops the cached catalog total. Call it after any
// mutation that changes it: download completion, row deletion, rotation.
func (a *App) invalidateCatalogBytes() {
	a.catalogCache.invalidate()
}

// catalogBytesQuery sums each stored file once. Rows for the same media
// (a repost, a forward, a deduplicated download) share one file; summing
// file_size over rows counted that file once per row and made the library
// look larger than the disk, which set the rotator deleting under the cap.
const catalogBytesQuery = `SELECT COALESCE(SUM(size),0) FROM (SELECT MAX(COALESCE(file_size,0)) AS size FROM downloads WHERE file_path IS NOT NULL AND file_path<>'' GROUP BY file_path)`

// rotateBatch deletes, in one writer transaction, the oldest eligible rows
// until *total drops to capBytes or limit rows are gone. Selecting inside the
// transaction means a pin or rescue that commits first always wins.
//
// Shared files are resolved with one GROUP BY over the candidates' paths
// (not one EXISTS per row), and the row deletes and cleanup-outbox inserts
// are single batched statements, so a sweep of N rows costs O(1) round
// trips instead of O(N).
func (a *App) rotateBatch(ctx context.Context, total *int64, capBytes int64, limit int) ([]rotatedRow, error) {
	tx, err := a.db.Writer.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE tgdl_file_cleanup SET path=path WHERE 0`); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT d.id,COALESCE(d.group_id,''),d.file_path FROM downloads d
		WHERE d.pinned=0 AND d.rescued_at IS NULL
		  AND NOT EXISTS(SELECT 1 FROM tgdl_ingest_files i WHERE i.path=REPLACE(d.file_path,char(92),'/'))
		ORDER BY d.created_at ASC, d.id ASC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	var candidates []rotatedRow
	for rows.Next() {
		var row rotatedRow
		if err = rows.Scan(&row.id, &row.group, &row.path); err != nil {
			break
		}
		candidates = append(candidates, row)
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	// Reference counts for the candidates' paths, in one query. The count
	// includes the candidate rows themselves; each deletion below
	// decrements it, so a file counts as shared until its last row is gone.
	// The size is the same MAX(file_size) the catalog total counts for the
	// path: rows sharing a file can record different sizes (a stale row, a
	// per-row integrity fix), and deducting the last deleted row's own
	// size would under-count the freed bytes and keep deleting past the cap.
	refs, err := batchPathRefs(ctx, tx, candidates)
	if err != nil {
		return nil, err
	}
	remaining := *total
	var deleted []rotatedRow
	var deleteIDs []int64
	var cleanupPaths []string
	for _, row := range candidates {
		if remaining <= capBytes {
			break
		}
		if err = a.library.InvalidateDerived(ctx, tx, row.id); err != nil {
			return nil, err
		}
		// Like 2.x, a path outside the downloads root (absolute or ../)
		// loses only its row; its file is never touched.
		if _, unsafe := mediaName(row.path.String); row.path.Valid && unsafe == nil {
			cleanupPaths = append(cleanupPaths, row.path.String)
		}
		deleteIDs = append(deleteIDs, row.id)
		// A row without a file frees nothing, and a file another row
		// still uses stays on disk.
		shared := !row.path.Valid || row.path.String == ""
		if !shared {
			ref := refs[row.path.String]
			ref.count--
			refs[row.path.String] = ref
			shared = ref.count > 0
			if !shared {
				remaining -= ref.size
			}
		}
		deleted = append(deleted, row)
	}
	if len(cleanupPaths) > 0 {
		placeholders := make([]string, len(cleanupPaths))
		args := make([]any, len(cleanupPaths))
		for i, path := range cleanupPaths {
			placeholders[i] = "(?)"
			args[i] = path
		}
		if _, err = tx.ExecContext(ctx, `INSERT OR IGNORE INTO tgdl_file_cleanup(path) VALUES `+strings.Join(placeholders, ","), args...); err != nil {
			return nil, err
		}
	}
	if len(deleteIDs) > 0 {
		placeholders := make([]string, len(deleteIDs))
		args := make([]any, len(deleteIDs))
		for i, id := range deleteIDs {
			placeholders[i] = "?"
			args[i] = id
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM downloads WHERE id IN (`+strings.Join(placeholders, ",")+`)`, args...); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	*total = remaining
	return deleted, nil
}

// pathRef is one shared file's reference count and the size the catalog
// total counts for it (MAX file_size over its rows, as in catalogBytesQuery).
type pathRef struct {
	count int64
	size  int64
}

// batchPathRefs counts, for each distinct non-empty path in candidates, how
// many downloads rows reference it and the size the catalog total counts
// for that path.
func batchPathRefs(ctx context.Context, tx *sql.Tx, candidates []rotatedRow) (map[string]pathRef, error) {
	refs := map[string]pathRef{}
	seen := map[string]bool{}
	var paths []any
	for _, row := range candidates {
		if !row.path.Valid || row.path.String == "" || seen[row.path.String] {
			continue
		}
		seen[row.path.String] = true
		paths = append(paths, row.path.String)
	}
	if len(paths) == 0 {
		return refs, nil
	}
	placeholders := make([]string, len(paths))
	for i := range paths {
		placeholders[i] = "?"
	}
	rows, err := tx.QueryContext(ctx, `SELECT file_path,COUNT(*),MAX(COALESCE(file_size,0)) FROM downloads WHERE file_path IN (`+strings.Join(placeholders, ",")+`) GROUP BY file_path`, paths...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var path string
		var ref pathRef
		if err := rows.Scan(&path, &ref.count, &ref.size); err != nil {
			return nil, err
		}
		refs[path] = ref
	}
	return refs, rows.Err()
}

// wakeDiskRotator applies a settings change: the next pass runs shortly.
func (a *App) wakeDiskRotator() {
	if a.diskRotatorWake == nil {
		return
	}
	select {
	case a.diskRotatorWake <- struct{}{}:
	default:
	}
}

func (a *App) runDiskRotator(ctx context.Context) {
	timer := time.NewTimer(diskRotatorStartDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.diskRotatorWake:
			timer.Reset(diskRotatorStartDelay)
			continue
		case <-timer.C:
		}
		started := time.Now()
		result, active, err := a.sweepDiskRotator(ctx)
		if ctx.Err() != nil {
			return
		}
		interval := time.Duration(diskRotatorDefaultInterval) * time.Minute
		if cfg, cfgErr := a.config.Load(ctx); cfgErr == nil {
			interval = diskRotatorConfig(cfg).interval
		}
		a.recordDiskRotation(started, result, active, err, time.Now().Add(interval))
		timer.Reset(interval)
	}
}

func (a *App) recordDiskRotation(started time.Time, result diskRotatorResult, active bool, err error, next time.Time) {
	status := map[string]any{"enabled": active, "lastSweepAt": started.UnixMilli(), "nextSweepAt": next.UnixMilli(), "result": nil, "error": nil}
	if active {
		status["result"] = map[string]any{"before": result.Before, "deleted": result.Deleted, "after": result.After, "capBytes": result.CapBytes}
	}
	if err != nil {
		status["error"] = err.Error()
	}
	a.maintenanceMu.Lock()
	status["stalled"], status["stalledSweeps"] = a.diskRotatorStalled, a.diskRotatorStalledSweeps
	if previous, ok := a.diskRotatorStatus["lastRotation"]; ok && result.Deleted == 0 {
		status["lastRotation"] = previous
	}
	if result.Deleted > 0 {
		a.diskRotationDeleted.Add(int64(result.Deleted))
		status["lastRotation"] = map[string]any{"at": started.UnixMilli(), "deleted": result.Deleted, "before": result.Before, "after": result.After}
	}
	a.diskRotatorStatus = status
	payload := cloneConfigValue(status)
	a.maintenanceMu.Unlock()
	if active {
		a.hub.Broadcast(ws.Event{Type: "disk_rotator_swept", Flat: true, Payload: payload, Roles: []string{"admin"}})
	}
	if a.output != nil && (err != nil || result.Deleted > 0) {
		if err != nil {
			fmt.Fprintf(a.output, "Disk rotation: %v\n", err)
		}
		if result.Deleted > 0 {
			fmt.Fprintf(a.output, "Disk rotation deleted %d oldest downloads: %s -> %s (cap %s)\n", result.Deleted, formatBytes(result.Before), formatBytes(result.After), formatBytes(result.CapBytes))
		}
	}
}

func (a *App) handleDiskRotatorStatus(w http.ResponseWriter, r *http.Request) {
	cfg, err := a.config.Load(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "config read failed")
		return
	}
	set := diskRotatorConfig(cfg)
	total, err := a.catalogBytes(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "size read failed")
		return
	}
	a.maintenanceMu.Lock()
	last := cloneConfigValue(a.diskRotatorStatus)
	a.maintenanceMu.Unlock()
	var configErr any
	if set.configErr != nil {
		configErr = set.configErr.Error()
	}
	a.maintenanceMu.Lock()
	stalled, stalledSweeps := a.diskRotatorStalled, a.diskRotatorStalledSweeps
	a.maintenanceMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled": set.enabled, "capBytes": set.capBytes, "totalBytes": total,
		"intervalMin": int(set.interval / time.Minute), "sweepBatch": set.batch, "maxDeletesPerSweep": set.maxDeletes,
		"configError": configErr, "stalled": stalled, "stalledSweeps": stalledSweeps,
		"last": last,
	})
}
