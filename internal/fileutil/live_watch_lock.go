package fileutil

import (
	"errors"
	"os"
	"path/filepath"
)

// AcquireLiveWatchLock marks a registered live watcher, not a build or init.
func AcquireLiveWatchLock(root string) (func() error, error) {
	f, err := os.OpenFile(filepath.Join(root, ".grepai", "live-watch.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := FlockExclusive(f, true); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return func() error { return errors.Join(Funlock(f), f.Close()) }, nil
}

// LiveWatchActive probes one existing lock; it never creates state.
func LiveWatchActive(root string) (bool, error) {
	f, err := os.Open(filepath.Join(root, ".grepai", "live-watch.lock"))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		if err == nil {
			err = errors.New("live watch lock is not a regular file")
		}
		return false, errors.Join(err, f.Close())
	}
	lockErr := FlockShared(f, true)
	if lockErr != nil {
		closeErr := f.Close()
		if isFlockContention(lockErr) {
			return true, closeErr
		}
		return false, errors.Join(lockErr, closeErr)
	}
	return false, errors.Join(Funlock(f), f.Close())
}
