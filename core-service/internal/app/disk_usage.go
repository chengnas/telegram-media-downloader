package app

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"time"
)

// diskUsageTTL bounds how stale the on-disk scan of the downloads
// directory may be. A full walk on every space request would make the
// endpoint (polled every 60 s, plus every stats push) crawl a large
// library. Mutations do not invalidate it, so recent changes to partial
// and uncatalogued files can be missed until the next scan.
const diskUsageTTL = 10 * time.Second
const diskUsageErrorTTL = 3 * time.Second

// diskUsageBytes sums every regular file under the downloads directory:
// catalogued media, in-progress .part files, and files the catalog never
// saw (user-placed, orphaned, or left behind by a failed cleanup). It is
// cached behind the same epoch guard as the catalog total, so a slow walk
// cannot write a stale sum back over a fresher one.
func (a *App) diskUsageBytes(ctx context.Context) (int64, error) {
	return a.diskUsageCache.getContextWithErrorTTL(ctx, func() (int64, error) {
		return walkDiskUsage(ctx, a.downloadsDir)
	}, diskUsageErrorTTL)
}

// catalogBytesContext allows space calculations to abandon a shared query.
func (a *App) catalogBytesContext(ctx context.Context) (int64, error) {
	return a.catalogCache.getContext(ctx, func() (int64, error) {
		var total int64
		err := a.db.Reader.QueryRowContext(ctx, catalogBytesQuery).Scan(&total)
		return total, err
	})
}

// walkDiskUsage sums accessible regular files and reports incomplete scans.
// Symlinked directories are not followed and symlinks themselves are not
// regular files, so bytes reachable only through a link are not counted.
func walkDiskUsage(ctx context.Context, root string) (int64, error) {
	var total int64
	var scanErr error
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err != nil {
			if scanErr == nil {
				scanErr = err
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if scanErr == nil {
				scanErr = err
			}
			return nil
		}
		total += info.Size()
		return nil
	})
	return total, errors.Join(err, scanErr)
}

// usedBytes is the library size the cap is enforced against, plus the raw
// on-disk sum it was derived from: the larger of the DB catalog total and
// the on-disk scan. The catalog is fresher (10 s TTL, invalidated on
// mutation) but blind to .part files and to anything not in the DB; the
// scan sees the real bytes but is up to diskUsageTTL stale. Taking the max
// can still overstate remaining space when the scan is stale. An incomplete
// walk returns its partial total and an error to the caller.
//
// Coverage: everything under the downloads directory, including .part
// files, derived files placed there, and uncatalogued files. Not covered:
// derived caches that live outside it (dataDir/thumbs, dataDir/seekbar),
// and anything stored outside the downloads directory — those bytes are
// not part of the library the cap governs, though they still consume the
// disk's free space and so shrink the filesystem side of `remaining`.
func (a *App) usedBytes(ctx context.Context) (int64, int64, error) {
	catalog, err := a.catalogBytesContext(ctx)
	if err != nil {
		return 0, 0, err
	}
	onDisk, err := a.diskUsageBytes(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		return max(catalog, onDisk), onDisk, err
	}
	return max(catalog, onDisk), onDisk, nil
}
