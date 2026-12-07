package watcher

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ErrWatchDirsNotSaved means no explicit build has saved this root's
// directory set, so live watching cannot start without listing the tree.
var ErrWatchDirsNotSaved = errors.New("watched directories were never saved for this project")

// ErrLiveWatchUnsupported means this platform has no change stream the
// watcher can use without scanning (see notifier_darwin.go).
var ErrLiveWatchUnsupported = errors.New("live file watching is not supported on this platform")

const watchDirsSaveDelay = 2 * time.Second

// loadWatchDirs reads the saved set: one quoted root-relative path per line.
func loadWatchDirs(path string) ([]string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrWatchDirsNotSaved
	}
	if err != nil {
		return nil, &RegistrationError{Operation: "read watched directories", Path: path, Cause: err}
	}
	defer f.Close()
	var dirs []string
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		rel, err := strconv.Unquote(line)
		if err != nil {
			return nil, &RegistrationError{Operation: "read watched directories", Path: path, Cause: err}
		}
		dirs = append(dirs, filepath.FromSlash(rel))
	}
	if err := scanner.Err(); err != nil {
		return nil, &RegistrationError{Operation: "read watched directories", Path: path, Cause: err}
	}
	return dirs, nil
}

// saveWatchDirs writes the registered set atomically.
func (w *Watcher) saveWatchDirs() error {
	w.watchedMu.Lock()
	dirs := make([]string, 0, len(w.watched))
	for path := range w.watched {
		rel, err := filepath.Rel(w.root, path)
		if err != nil {
			continue
		}
		dirs = append(dirs, filepath.ToSlash(rel))
	}
	w.dirsDirty = false
	w.watchedMu.Unlock()
	sort.Strings(dirs)
	// Only an explicit build reaches this without the config folder; the
	// build's own snapshot lives there too.
	if err := os.MkdirAll(filepath.Dir(w.dirsPath), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(w.dirsPath), ".watch-dirs-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	out := bufio.NewWriter(f)
	for _, rel := range dirs {
		if _, err := out.WriteString(strconv.Quote(rel) + "\n"); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := out.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), w.dirsPath)
}

// markDirsDirty schedules one save for a burst of directory changes.
func (w *Watcher) markDirsDirty() {
	w.watchedMu.Lock()
	defer w.watchedMu.Unlock()
	w.dirsDirty = true
	if w.dirsTimer != nil {
		return
	}
	w.dirsTimer = time.AfterFunc(watchDirsSaveDelay, func() {
		w.watchedMu.Lock()
		w.dirsTimer = nil
		dirty := w.dirsDirty
		w.watchedMu.Unlock()
		if dirty {
			w.saveDirsOrFail()
		}
	})
}

// flushWatchDirs saves a pending change now (on Close).
func (w *Watcher) flushWatchDirs() {
	w.watchedMu.Lock()
	if w.dirsTimer != nil {
		w.dirsTimer.Stop()
		w.dirsTimer = nil
	}
	dirty := w.dirsDirty
	w.watchedMu.Unlock()
	if dirty {
		w.saveDirsOrFail()
	}
}

// A set that cannot be saved would make the next start watch the wrong
// directories without knowing it, so the failure is fatal for this watcher.
func (w *Watcher) saveDirsOrFail() {
	if err := w.saveWatchDirs(); err != nil {
		w.publishFatal(&FatalError{Operation: "save watched directories", Path: w.dirsPath, Cause: err})
	}
}

// forgetDir drops a removed directory and everything under it from the set
// and releases their backend references, so a directory created again at the
// same path is registered anew. It reports whether path was a watched
// directory.
func (w *Watcher) forgetDir(path string) bool {
	prefix := path + string(os.PathSeparator)
	w.watchedMu.Lock()
	// Most removals are files. Only a registered directory needs the pass
	// over the set (a moved directory takes its subdirectories with it
	// without an event for each).
	if _, registered := w.watched[path]; !registered {
		w.watchedMu.Unlock()
		return false
	}
	var gone []string
	for watched := range w.watched {
		if watched == path || strings.HasPrefix(watched, prefix) {
			gone = append(gone, watched)
		}
	}
	for _, watched := range gone {
		delete(w.watched, watched)
	}
	w.watchedMu.Unlock()
	if w.backend != nil {
		for _, watched := range gone {
			_ = w.backend.Remove(watched)
		}
	}
	w.markDirsDirty()
	return true
}

// isWatchLimitError reports the kernel refusing more watches. Every further
// registration would fail the same way, so the project goes without live
// watching instead of half-watched.
func isWatchLimitError(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE)
}
