//go:build !linux

package app

import "errors"

func updateBackupFreeBytes(string) (int64, error) {
	return 0, errors.New("cannot check update backup filesystem capacity on this platform")
}
