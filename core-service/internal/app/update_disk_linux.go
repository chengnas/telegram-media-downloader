//go:build linux

package app

import (
	"fmt"
	"math"
	"syscall"
)

// updateBackupFreeBytes reports space available to the current user.
func updateBackupFreeBytes(dir string) (int64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		return 0, fmt.Errorf("check backup filesystem: %w", err)
	}
	if stat.Bsize <= 0 {
		return 0, fmt.Errorf("invalid filesystem block size")
	}
	if stat.Bavail > uint64(math.MaxInt64)/uint64(stat.Bsize) {
		return math.MaxInt64, nil
	}
	return int64(stat.Bavail * uint64(stat.Bsize)), nil
}
