package watcher

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/yoanbernabeu/grepai/indexer"
)

func (w *Watcher) processEvents(ctx context.Context) {
	defer close(w.processingDone)
	// Once this loop stops reading, a shared backend must be able to skip this
	// subscriber; otherwise a full subscriber buffer would stall delivery to
	// every other root.
	defer w.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.done:
			return
		case event, ok := <-w.backendEvents:
			if !ok {
				if ctx.Err() == nil && !w.stopped() {
					w.publishFatal(&FatalError{Operation: "filesystem event channel closed", Path: w.root, Cause: errBackendClosed})
				}
				return
			}
			if err := w.handleEvent(event); err != nil {
				w.publishFatal(err)
				return
			}
		case err, ok := <-w.backendErrors:
			if !ok {
				if ctx.Err() == nil && !w.stopped() {
					w.publishFatal(&FatalError{Operation: "filesystem error channel closed", Path: w.root, Cause: errBackendClosed})
				}
				return
			}
			w.publishFatal(&FatalError{Operation: "process filesystem events", Path: w.root, Cause: err})
			return
		}
	}
}

func (w *Watcher) publishFatal(err error) {
	w.fatalOnce.Do(func() {
		w.stateMu.Lock()
		if w.ownerStopped {
			w.stateMu.Unlock()
			return
		}
		w.fatalErr = err
		select {
		case w.errors <- err:
		default:
		}
		w.stateMu.Unlock()
		w.Abort()
	})
}

func (w *Watcher) handleEvent(event fsnotify.Event) error {
	relPath, err := w.relPath(w.root, event.Name)
	if err != nil {
		return &FatalError{Operation: "resolve filesystem event path", Path: event.Name, Cause: err}
	}
	if relPath == "." && (event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename)) {
		return &FatalError{Operation: "watch root", Path: w.root, Cause: errWatchRootLost}
	}

	if event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename) {
		if w.forgetDir(event.Name) {
			// A removed or moved-out folder reports no event per file inside
			// it. The owner gets this one named receipt and settles the
			// indexed paths under it from its own saved record.
			w.debounceEvent(FileEvent{Type: EventDirRemoved, Path: relPath})
			return nil
		}
	}

	if event.Has(fsnotify.Create) && filepath.Base(relPath) != ".grepai" && filepath.Base(relPath) != ".git" {
		info, err := w.statPath(event.Name)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return &FatalError{Operation: "stat created path", Path: event.Name, Cause: err}
		}
		if info.IsDir() {
			return w.registerNamedDir(event.Name, relPath)
		}
	}

	ignored, policyErr := w.ignore.ShouldIgnoreChecked(relPath)
	if policyErr != nil {
		return &FatalError{Operation: "check path policy", Path: event.Name, Cause: policyErr}
	}
	if !ignored && indexer.IsRuleFile(relPath) {
		// Rule files are dot-named; they are the one kind that must not be
		// dropped below, or a changed rule would never reach the index.
		w.debounceEvent(FileEvent{Type: EventRules, Path: relPath})
		return nil
	}
	if strings.HasPrefix(filepath.Base(relPath), ".") || ignored {
		return nil
	}

	ext := strings.ToLower(filepath.Ext(event.Name))
	if !indexer.SupportedExtensions[ext] {
		return nil
	}

	var evType EventType
	switch {
	case event.Has(fsnotify.Create):
		evType = EventCreate
	case event.Has(fsnotify.Write):
		evType = EventModify
	case event.Has(fsnotify.Remove):
		evType = EventDelete
	case event.Has(fsnotify.Rename):
		evType = EventRename
	default:
		return nil
	}
	w.debounceEvent(FileEvent{Type: evType, Path: relPath})
	return nil
}

// registerNamedDir watches the one directory a live event named. It does
// not list it: whatever was already inside when the watch was added (a moved
// or copied tree, `mkdir -p a/b`) was never reported by an event, and finding
// it would be a scan. The owner is told the contents are unknown instead.
func (w *Watcher) registerNamedDir(path, relPath string) error {
	skip, policyErr := w.ignore.ShouldSkipDirChecked(relPath)
	if policyErr != nil {
		return &FatalError{Operation: "check path policy", Path: path, Cause: policyErr}
	}
	if skip {
		return nil
	}
	if err := w.addWatch(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return &FatalError{Operation: "register new directory", Path: path, Cause: &RegistrationError{Operation: "add watch", Path: path, Cause: err}}
	}
	w.markDirsDirty()
	w.debounceEvent(FileEvent{Type: EventDirUnobserved, Path: relPath})
	return nil
}

func (w *Watcher) debounceEvent(event FileEvent) {
	w.pendingMu.Lock()
	defer w.pendingMu.Unlock()
	if w.stopped() {
		return
	}
	existing, exists := w.pending[event.Path]
	// A removal receipt must survive a later event on the same path (a
	// folder recreated right after it was moved out), or the indexed files
	// under it would never be settled.
	if !exists || removalRank(event.Type) >= removalRank(existing.Type) {
		w.pending[event.Path] = event
	}
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = time.AfterFunc(time.Duration(w.debounceMs)*time.Millisecond, w.flush)
}

// removalRank orders events on one path: a later event replaces a pending
// one only if it ranks at least as high.
func removalRank(t EventType) int {
	switch t {
	case EventDirRemoved:
		return 2
	case EventDelete:
		return 1
	default:
		return 0
	}
}

func (w *Watcher) flush() {
	w.pendingMu.Lock()
	events := make([]FileEvent, 0, len(w.pending))
	for _, event := range w.pending {
		events = append(events, event)
	}
	w.pending = make(map[string]FileEvent)
	w.pendingMu.Unlock()

	for _, event := range events {
		select {
		case <-w.done:
			return
		case w.events <- event:
		}
	}
}

func (e EventType) String() string {
	switch e {
	case EventCreate:
		return "CREATE"
	case EventModify:
		return "MODIFY"
	case EventDelete:
		return "DELETE"
	case EventRename:
		return "RENAME"
	case EventRules:
		return "RULES"
	case EventDirUnobserved:
		return "DIR-UNOBSERVED"
	case EventDirRemoved:
		return "DIR-REMOVED"
	default:
		return "UNKNOWN"
	}
}
