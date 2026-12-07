package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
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
	size  int64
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
	var carry map[string]carriedPath
	if result.Before, carry, err = a.rotatorBytes(ctx); err != nil {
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
	if err := a.drainRotationCleanup(ctx); err != nil {
		return result, true, err
	}
	total, budget := result.Before, set.maxDeletes
	var cleanupErr error
	for total > set.capBytes && budget > 0 {
		rows, err := a.rotateBatchWithCarry(ctx, &total, set.capBytes, min(set.batch, budget), carry)
		if err != nil {
			return result, true, errors.Join(err, cleanupErr)
		}
		if len(rows) == 0 {
			break // everything left is protected
		}
		result.Deleted += len(rows)
		budget -= len(rows)
		cleanupErr = errors.Join(cleanupErr, a.drainRotationCleanup(ctx), a.library.CleanDerived(ctx))
		events := make([]ws.Event, 0, len(rows))
		for _, row := range rows {
			var path any
			if row.path.Valid && row.path.String != "" {
				path = row.path.String
			}
			events = append(events, ws.Event{Type: "file_deleted", Flat: true, Payload: map[string]any{"id": row.id, "groupId": row.group, "path": path, "source": "disk_rotator"}})
		}
		a.hub.BroadcastBatch(events)
		if cleanupErr != nil {
			break // A deferred unlink did not free the bytes we counted.
		}
	}
	if result.Deleted > 0 {
		// The sweep deleted rows: the cached total predates them.
		a.invalidateCatalogBytes()
	}
	if result.After, _, err = a.rotatorBytes(ctx); err != nil {
		result.After = total
	}
	if result.Deleted > 0 {
		a.broadcastStatsUpdate(ctx)
	}
	return result, true, cleanupErr
}

func (a *App) drainRotationCleanup(ctx context.Context) error {
	if err := a.drainFileCleanup(ctx); err != nil {
		return fmt.Errorf("disk rotation paused while cleanup is pending: %w", err)
	}
	var pending int
	if err := a.db.Reader.QueryRowContext(ctx, `SELECT COUNT(*) FROM tgdl_file_cleanup`).Scan(&pending); err != nil {
		return err
	}
	if pending != 0 {
		return errors.New("disk rotation paused: cleanup targets were retained")
	}
	return nil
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
// Path sizes include all references, including protected rows. Deletes and
// cleanup-outbox inserts remain batched.
func (a *App) rotateBatch(ctx context.Context, total *int64, capBytes int64, limit int) ([]rotatedRow, error) {
	return a.rotateBatchWithCarry(ctx, total, capBytes, limit, map[string]carriedPath{})
}

type carriedPath struct {
	size   int64
	counts map[int64]int
}

// Rebuild retained sizes on every pass, including after a restart. A
// surviving row can understate a file after its larger reference is removed.
// Only files safely opened inside the root supplement catalog accounting.
func (a *App) rotatorBytes(ctx context.Context) (int64, map[string]carriedPath, error) {
	rows, err := a.db.Reader.QueryContext(ctx, `SELECT file_path,COALESCE(file_size,0),COUNT(*) FROM downloads WHERE file_path IS NOT NULL AND file_path<>'' GROUP BY file_path,COALESCE(file_size,0)`)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	refs := map[string]map[int64]int{}
	for rows.Next() {
		var path string
		var size int64
		var count int
		if err := rows.Scan(&path, &size, &count); err != nil {
			return 0, nil, err
		}
		if refs[path] == nil {
			refs[path] = map[int64]int{}
		}
		refs[path][size] = count
	}
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}
	root, err := os.OpenRoot(a.downloadsDir)
	if err != nil {
		return 0, nil, err
	}
	defer root.Close()
	var total int64
	carry := map[string]carriedPath{}
	for path, counts := range refs {
		if err := cleanupPathSafe(root, a.downloadsDir, path, false); err != nil && !os.IsNotExist(err) {
			return 0, nil, fmt.Errorf("disk rotation paused: %w", err)
		}
		var recorded int64
		for size := range counts {
			recorded = max(recorded, size)
		}
		actual := a.rotatorFileSize(path)
		total += max(recorded, actual)
		carry[path] = carriedPath{size: actual, counts: counts}
	}
	return total, carry, nil
}

func (a *App) rotateBatchWithCarry(ctx context.Context, total *int64, capBytes int64, limit int, carry map[string]carriedPath) ([]rotatedRow, error) {
	_, snapshot, err := a.rotatorBytes(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := a.db.Writer.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE tgdl_file_cleanup SET path=path WHERE 0`); err != nil {
		return nil, err
	}
	paths, err := queryPaths(ctx, tx, `SELECT DISTINCT file_path FROM downloads WHERE file_path IS NOT NULL AND file_path<>''`)
	if err != nil {
		return nil, err
	}
	if len(paths) != len(snapshot) {
		return nil, errors.New("disk rotation paused: catalog paths changed during safety check")
	}
	for _, path := range paths {
		if _, ok := snapshot[path]; !ok {
			return nil, errors.New("disk rotation paused: catalog paths changed during safety check")
		}
	}
	var remaining int64
	if err = tx.QueryRowContext(ctx, catalogBytesQuery).Scan(&remaining); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT d.id,COALESCE(d.group_id,''),d.file_path,COALESCE(d.file_size,0) FROM downloads d
		WHERE d.pinned=0 AND d.rescued_at IS NULL
		  AND NOT EXISTS(SELECT 1 FROM tgdl_ingest_files i WHERE i.path=REPLACE(d.file_path,char(92),'/'))
		ORDER BY d.created_at ASC, d.id ASC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	var candidates []rotatedRow
	for rows.Next() {
		var row rotatedRow
		if err = rows.Scan(&row.id, &row.group, &row.path, &row.size); err != nil {
			break
		}
		candidates = append(candidates, row)
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	// Include carried paths even when they are not candidates in this batch.
	refCandidates := append([]rotatedRow(nil), candidates...)
	for path := range snapshot {
		refCandidates = append(refCandidates, rotatedRow{path: sql.NullString{String: path, Valid: true}})
	}
	refs := map[string]*pathRef{}
	for len(refCandidates) > 0 {
		n := min(500, len(refCandidates))
		batchRefs, err := batchPathRefs(ctx, tx, refCandidates[:n])
		if err != nil {
			return nil, err
		}
		for path, ref := range batchRefs {
			refs[path] = ref
		}
		refCandidates = refCandidates[n:]
	}
	// Keep only snapshots whose references have not changed since our last
	// transaction. Bound retained accounting by the file's current size.
	for path, old := range snapshot {
		ref := refs[path]
		if !samePathCounts(ref.counts, old.counts) {
			return nil, errors.New("disk rotation paused: catalog references changed during safety check")
		}
		ref.retained = old.size
		remaining += max(int64(0), ref.retained-ref.max())
	}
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
		if row.path.Valid && row.path.String != "" {
			ref := refs[row.path.String]
			before := max(ref.max(), ref.retained)
			ref.counts[row.size]--
			if ref.empty() {
				ref.retained = 0
			}
			remaining += max(ref.max(), ref.retained) - before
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
	for path := range carry {
		delete(carry, path)
	}
	for path, ref := range refs {
		if ref.retained > ref.max() && !ref.empty() {
			counts := make(map[int64]int)
			for size, count := range ref.counts {
				if count > 0 {
					counts[size] = count
				}
			}
			carry[path] = carriedPath{size: ref.retained, counts: counts}
		}
	}
	*total = remaining
	return deleted, nil
}

// pathRef tracks the sizes of all rows referencing a candidate path.
// sizes are ordered descending and counts include protected references.
type pathRef struct {
	sizes    []int64
	counts   map[int64]int
	index    int
	retained int64
}

func samePathCounts(a, b map[int64]int) bool {
	for size, count := range a {
		if count != b[size] {
			return false
		}
	}
	for size, count := range b {
		if count != a[size] {
			return false
		}
	}
	return true
}

func (ref *pathRef) empty() bool {
	for _, count := range ref.counts {
		if count > 0 {
			return false
		}
	}
	return true
}

// Restrict rotation to canonical top-level names. Nested paths, symlinks and
// hard links can alias another row, so they require manual investigation.
func rotationPathSafe(root, path string) error {
	name, err := mediaName(path)
	if err != nil || name != path || filepath.Base(name) != name {
		return fmt.Errorf("disk rotation paused: ambiguous path %q", path)
	}
	info, err := os.Lstat(filepath.Join(root, name))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("disk rotation paused: inspect %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("disk rotation paused: non-regular file %q", path)
	}
	v := reflect.ValueOf(info.Sys())
	if v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return fmt.Errorf("disk rotation paused: cannot verify links for %q", path)
	}
	n := v.FieldByName("Nlink")
	if !n.IsValid() || !n.CanUint() || n.Uint() != 1 {
		return fmt.Errorf("disk rotation paused: cannot exclude hard links for %q", path)
	}
	return nil
}

func (a *App) rotatorFileSize(path string) int64 {
	info, err := os.Lstat(filepath.Join(a.downloadsDir, path))
	if err != nil || !info.Mode().IsRegular() {
		return 0
	}
	return info.Size()
}

func (ref *pathRef) max() int64 {
	for ref.index < len(ref.sizes) && ref.counts[ref.sizes[ref.index]] == 0 {
		ref.index++
	}
	if ref.index == len(ref.sizes) {
		return 0
	}
	return ref.sizes[ref.index]
}

func batchPathRefs(ctx context.Context, tx *sql.Tx, candidates []rotatedRow) (map[string]*pathRef, error) {
	refs := map[string]*pathRef{}
	var paths []any
	for _, row := range candidates {
		if !row.path.Valid || row.path.String == "" || refs[row.path.String] != nil {
			continue
		}
		refs[row.path.String] = &pathRef{counts: map[int64]int{}}
		paths = append(paths, row.path.String)
	}
	if len(paths) == 0 {
		return refs, nil
	}
	placeholders := make([]string, len(paths))
	for i := range paths {
		placeholders[i] = "?"
	}
	rows, err := tx.QueryContext(ctx, `SELECT file_path,COALESCE(file_size,0),COUNT(*) FROM downloads WHERE file_path IN (`+strings.Join(placeholders, ",")+`) GROUP BY file_path,COALESCE(file_size,0) ORDER BY file_path,COALESCE(file_size,0) DESC`, paths...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var path string
		var size int64
		var count int
		if err := rows.Scan(&path, &size, &count); err != nil {
			return nil, err
		}
		ref := refs[path]
		ref.sizes = append(ref.sizes, size)
		ref.counts[size] = count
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
