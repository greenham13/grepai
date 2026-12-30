package watcher

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/indexer"
)

type EventType int

const (
	EventCreate EventType = iota
	EventModify
	EventDelete
	EventRename
	// EventRules: a .gitignore or .grepaiignore changed. Path names the file.
	EventRules
	// EventDirUnobserved: a new directory was registered for watching. What
	// it held before the watch was added is unknown. Path names the directory.
	EventDirUnobserved
	// EventDirRemoved: a watched directory was removed or moved out. No
	// event follows for the files it held. Path names the directory.
	EventDirRemoved
)

type FileEvent struct {
	Type EventType
	Path string
}

type Watcher struct {
	root        string
	backend     *Backend
	ownsBackend bool
	// subscriberEvents/subscriberErrors are fed by the shared Backend's
	// dispatcher; backendEvents/backendErrors read from them (tests may swap
	// in their own channels).
	subscriberEvents chan fsnotify.Event
	subscriberErrors chan error
	// watched records every directory this watcher registered on a shared
	// backend so Close (or a failed Start) can release them; a private
	// backend releases everything when its fsnotify instance closes.
	watched       map[string]struct{}
	watchedMu     sync.Mutex
	addWatch      func(string) error
	statPath      func(string) (fs.FileInfo, error)
	relPath       func(string, string) (string, error)
	backendEvents <-chan fsnotify.Event
	backendErrors <-chan error
	ignore        *indexer.IgnoreMatcher
	debounceMs    int
	events        chan FileEvent
	errors        chan error
	done          chan struct{}
	stopOnce      sync.Once
	closeOnce     sync.Once
	closeErr      error
	stateMu       sync.Mutex
	ownerStopped  bool
	fatalErr      error
	fatalOnce     sync.Once

	processingDone chan struct{}

	// admit is the owner's durable record of accepted events. It runs on
	// the event goroutine before an event waits anywhere.
	admit func([]FileEvent) error

	// Debouncing state. pending holds events inside the debounce window;
	// ready holds debounced events the owner has not taken yet, one per
	// path, in arrival order. Both are bounded by distinct paths.
	pending      map[string]FileEvent
	ready        map[string]FileEvent
	readyOrder   []string
	pendingMu    sync.Mutex
	timer        *time.Timer
	wake         chan struct{}
	dispatchOnce sync.Once

	// walkDir lists a tree to register its directories. Only an explicit
	// build may use it.
	walkDir func(string, fs.WalkDirFunc) error
	// dirsPath is where the registered directory set is saved, so a restart
	// registers the same directories without listing the tree.
	dirsPath   string
	dirsDirty  bool
	dirsTimer  *time.Timer
	dirsFailed int
}

// NewWatcher creates a watcher with its own private fsnotify instance. Use
// NewWatcherWithBackend when several roots are watched by one process so they
// share a single instance.
func NewWatcher(root string, ignore *indexer.IgnoreMatcher, debounceMs int) (*Watcher, error) {
	backend, err := NewBackend()
	if err != nil {
		var registration *RegistrationError
		if errors.As(err, &registration) {
			registration.Path = root
		}
		return nil, err
	}
	w := NewWatcherWithBackend(root, ignore, debounceMs, backend)
	w.ownsBackend = true
	return w, nil
}

// NewWatcherWithBackend creates a watcher whose directory registrations and
// events go through a Backend shared with other watchers. Close detaches the
// watcher from the backend but leaves the backend open for the others.
func NewWatcherWithBackend(root string, ignore *indexer.IgnoreMatcher, debounceMs int, backend *Backend) *Watcher {
	w := &Watcher{
		root:             root,
		backend:          backend,
		subscriberEvents: make(chan fsnotify.Event, subscriberEventBuffer),
		subscriberErrors: make(chan error, 1),
		ignore:           ignore,
		debounceMs:       debounceMs,
		events:           make(chan FileEvent, 100),
		errors:           make(chan error, 1),
		done:             make(chan struct{}),
		pending:          make(map[string]FileEvent),
		ready:            make(map[string]FileEvent),
		wake:             make(chan struct{}, 1),
		watched:          make(map[string]struct{}),
	}
	w.addWatch = func(path string) error {
		if err := backend.Add(path); err != nil {
			return err
		}
		w.watchedMu.Lock()
		w.watched[path] = struct{}{}
		w.watchedMu.Unlock()
		return nil
	}
	w.statPath = os.Stat
	w.relPath = filepath.Rel
	w.walkDir = filepath.WalkDir
	w.dirsPath = filepath.Join(config.GetConfigDir(root), "watch-dirs")
	w.backendEvents = w.subscriberEvents
	w.backendErrors = w.subscriberErrors
	backend.subscribe(w)
	return w
}

// SetAdmission installs the owner's durable record of accepted events. It
// must be called before Start. admit receives each batch of accepted events
// before any of them is debounced or queued and must not keep the slice. An
// error stops the watcher with a fatal error: an event that could not be
// recorded is never queued as if it were.
func (w *Watcher) SetAdmission(admit func([]FileEvent) error) { w.admit = admit }

// Start registers the directories saved by the last explicit build or live
// session, one watch each, without listing the tree. Without a saved set it
// returns ErrWatchDirsNotSaved: finding the directories is a scan, which only
// an explicit build (StartWithWalk) may do. Directories created while no
// watcher ran are not in the set; UnregisteredDirs and the caller's
// unobserved-window record disclose that.
func (w *Watcher) Start(ctx context.Context) error {
	dirs, err := loadWatchDirs(w.dirsPath)
	if err != nil {
		w.Abort()
		return err
	}
	if err := w.addWatch(w.root); err != nil {
		w.Abort()
		w.releaseWatches()
		return &RegistrationError{Operation: "add watch", Path: w.root, Cause: err}
	}
	gone := false
	for _, rel := range dirs {
		if rel == "." {
			continue
		}
		path := filepath.Join(w.root, rel)
		// The saved set was filtered by the rules in force when it was
		// written; rules may have changed since.
		skip, policyErr := w.ignore.ShouldSkipDirChecked(rel)
		if policyErr != nil {
			w.Abort()
			w.releaseWatches()
			return &RegistrationError{Operation: "check path policy", Path: path, Cause: policyErr}
		}
		if skip {
			gone = true
			continue
		}
		if err := w.addWatch(path); err != nil {
			if os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR) {
				gone = true // removed while no watcher ran
				continue
			}
			if isWatchLimitError(err) {
				w.Abort()
				w.releaseWatches()
				return &RegistrationError{Operation: "add watch", Path: path, Cause: err}
			}
			w.dirsFailed++
		}
	}
	if gone {
		w.markDirsDirty()
	}
	w.processingDone = make(chan struct{})
	go w.processEvents(ctx)
	return nil
}

// StartWithWalk registers every directory by walking the tree, then saves
// the set. It is the registration an explicit build performs.
func (w *Watcher) StartWithWalk(ctx context.Context) error {
	// Add root directory and all subdirectories
	if err := w.addRecursive(w.root, true); err != nil {
		w.Abort()
		// Half-registered directories would keep counting against the
		// per-user watch limit for the whole workspace.
		w.releaseWatches()
		return err
	}
	if err := w.saveWatchDirs(); err != nil {
		w.Abort()
		w.releaseWatches()
		return &RegistrationError{Operation: "save watched directories", Path: w.dirsPath, Cause: err}
	}

	// Start event processing
	w.processingDone = make(chan struct{})
	go w.processEvents(ctx)

	return nil
}

// UnregisteredDirs is how many saved directories could not be watched at
// Start for a reason other than having been removed.
func (w *Watcher) UnregisteredDirs() int { return w.dirsFailed }

func (w *Watcher) Events() <-chan FileEvent {
	return w.events
}

// Errors returns fatal errors that stop event processing.
func (w *Watcher) Errors() <-chan error {
	return w.errors
}

// Ready invokes publish while fatal publication is excluded.
func (w *Watcher) Ready(publish func() error) error {
	w.stateMu.Lock()
	defer w.stateMu.Unlock()
	if w.fatalErr != nil {
		return w.fatalErr
	}
	if w.ownerStopped {
		return errWatcherStopped
	}
	if publish == nil {
		return nil
	}
	return publish()
}

func (w *Watcher) Close() error {
	w.closeOnce.Do(func() {
		w.Abort()
		w.flushWatchDirs()
		if w.backend == nil {
			return
		}
		w.backend.unsubscribe(w)
		if w.ownsBackend {
			w.closeErr = w.backend.Close()
			return
		}
		w.releaseWatches()
	})
	return w.closeErr
}

// releaseWatches drops this watcher's references on the shared backend.
// Directories a nested or parent root still needs stay watched.
func (w *Watcher) releaseWatches() {
	if w.backend == nil || w.ownsBackend {
		return
	}
	w.watchedMu.Lock()
	paths := make([]string, 0, len(w.watched))
	for path := range w.watched {
		paths = append(paths, path)
	}
	w.watched = make(map[string]struct{})
	w.watchedMu.Unlock()
	for _, path := range paths {
		_ = w.backend.Remove(path)
	}
}

// Abort synchronously stops event ownership without closing the fsnotify
// backend. Fatal CLI paths rely on immediate process exit to reclaim its file
// descriptor; embedded callers may call Close after handling the fatal error.
func (w *Watcher) Abort() {
	w.stateMu.Lock()
	w.ownerStopped = true
	w.stateMu.Unlock()
	w.stop()
	w.pendingMu.Lock()
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	w.pendingMu.Unlock()
}

func (w *Watcher) stop() {
	w.stopOnce.Do(func() { close(w.done) })
}

func (w *Watcher) stopped() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// addRecursive walks the tree rooted at root and registers an fsnotify watch
// on every directory that isn't ignored. Only an explicit build calls it
// (StartWithWalk); a live event registers the one directory it named. It uses filepath.WalkDir (not
// filepath.Walk) so that directory entries are read directly from the
// readdir results instead of an extra Lstat syscall per file -- on repos with
// 100k+ files this roughly halves the syscall count of the initial/restart
// tree walk, which matters because watch startup blocks on this before it
// starts serving fsnotify events.
func (w *Watcher) addRecursive(root string, rootRequired bool) error {
	return w.walkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && (!rootRequired || path != root) {
				return nil
			}
			return &RegistrationError{Operation: "walk watch tree", Path: path, Cause: err}
		}

		relPath, err := w.relPath(w.root, path)
		if err != nil {
			return &RegistrationError{Operation: "resolve watch path", Path: path, Cause: err}
		}

		// Handle directories: use ShouldSkipDir to respect .grepaiignore negations
		if d.IsDir() {
			skip, policyErr := w.ignore.ShouldSkipDirChecked(relPath)
			if policyErr != nil {
				return &RegistrationError{Operation: "check path policy", Path: path, Cause: policyErr}
			}
			if skip {
				return filepath.SkipDir
			}
			// Directory is not skipped; watch it if not individually ignored
			ignored, policyErr := w.ignore.ShouldIgnoreChecked(relPath + "/")
			if policyErr != nil {
				return &RegistrationError{Operation: "check path policy", Path: path, Cause: policyErr}
			}
			if !ignored {
				if err := w.addWatch(path); err != nil {
					if os.IsNotExist(err) && (!rootRequired || path != root) {
						return nil
					}
					return &RegistrationError{Operation: "add watch", Path: path, Cause: err}
				}
			}
			return nil
		}

		// Skip ignored files
		ignored, policyErr := w.ignore.ShouldIgnoreChecked(relPath)
		if policyErr != nil {
			return &RegistrationError{Operation: "check path policy", Path: path, Cause: policyErr}
		}
		if ignored {
			return nil
		}

		return nil
	})
}
