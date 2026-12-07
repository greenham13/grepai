//go:build darwin

package watcher

// newNotifier has no usable event source on macOS. fsnotify's kqueue backend
// lists every watched directory and holds an open descriptor for every file
// in it, which takes a large code root past kern.maxfiles. The directory
// poller that replaced it re-listed every directory every interval, which is
// a periodic scan. FSEvents needs cgo, which the Pumpkin helper is built
// without. Until one of those changes, live watching is reported as
// unsupported instead of being emulated by scanning.
func newNotifier() (notifier, error) {
	return nil, ErrLiveWatchUnsupported
}
