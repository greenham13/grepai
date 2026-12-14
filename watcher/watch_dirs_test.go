package watcher

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

const eventDeadline = 10 * time.Second

func mkdirs(t *testing.T, root string, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func watchedDirs(w *Watcher) []string {
	w.watchedMu.Lock()
	defer w.watchedMu.Unlock()
	var dirs []string
	for path := range w.watched {
		rel, _ := filepath.Rel(w.root, path)
		dirs = append(dirs, filepath.ToSlash(rel))
	}
	sort.Strings(dirs)
	return dirs
}

// waitForEvent waits for an event on want.Path. A written file reports a
// create and a modify, which the debounce may merge into the modify alone,
// so those two types count as the same change.
func waitForEvent(t *testing.T, w *Watcher, want FileEvent) {
	t.Helper()
	change := func(kind EventType) bool { return kind == EventCreate || kind == EventModify }
	deadline := time.After(eventDeadline)
	for {
		select {
		case got := <-w.Events():
			if got.Path == want.Path && (got.Type == want.Type || change(got.Type) && change(want.Type)) {
				return
			}
		case err := <-w.Errors():
			t.Fatalf("watcher failed while waiting for %+v: %v", want, err)
		case <-deadline:
			t.Fatalf("no %+v event", want)
		}
	}
}

// forbidWalk makes any tree listing by the watcher a test failure.
func forbidWalk(t *testing.T, w *Watcher) {
	t.Helper()
	w.walkDir = func(root string, _ fs.WalkDirFunc) error {
		t.Errorf("watcher listed the tree at %s", root)
		return errors.New("tree listing is not allowed here")
	}
}

// A restart registers exactly the saved directories and lists nothing. A
// directory removed while stopped is dropped; one created while stopped is
// not found (the caller's unobserved-window record covers it), and live
// events in the saved directories still arrive.
func TestExplicitBuildWatchesRootWithHiddenDirectoryIgnore(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte(".*/\n"), 0644); err != nil {
		t.Fatal(err)
	}
	w := newTestWatcher(t, root)
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := watchedDirs(w); len(got) != 1 || got[0] != "." {
		t.Fatalf("watched = %v", got)
	}
	if err := os.WriteFile(filepath.Join(root, "live.go"), []byte("package main"), 0644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, FileEvent{Type: EventCreate, Path: "live.go"})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	saved, err := loadWatchDirs(w.dirsPath)
	if err != nil || len(saved) != 1 || saved[0] != "." {
		t.Fatalf("saved = %v, %v", saved, err)
	}
}

func TestRestartRegistersSavedDirsWithoutListing(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "a/b", "c")
	first := newTestWatcher(t, root)
	if err := first.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "c")); err != nil {
		t.Fatal(err)
	}
	mkdirs(t, root, "made-while-stopped")

	second := newTestWatcher(t, root)
	forbidWalk(t, second)
	if err := second.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := watchedDirs(second); len(got) != 3 || got[0] != "." || got[1] != "a" || got[2] != "a/b" {
		t.Fatalf("registered %v, want [. a a/b]", got)
	}
	if second.UnregisteredDirs() != 0 {
		t.Fatalf("UnregisteredDirs = %d", second.UnregisteredDirs())
	}
	if err := os.WriteFile(filepath.Join(root, "a", "b", "live.go"), []byte("package b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, second, FileEvent{Type: EventCreate, Path: filepath.Join("a", "b", "live.go")})
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	saved, err := loadWatchDirs(second.dirsPath)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(saved)
	if len(saved) != 3 || saved[2] != filepath.Join("a", "b") {
		t.Fatalf("saved set after restart = %v, want the removed directory dropped", saved)
	}
}

// Without a saved set, finding the directories would be a scan. Start
// refuses instead of walking.
func TestStartWithoutSavedDirsRefusesAndDoesNotWalk(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "a")
	w := newTestWatcher(t, root)
	defer w.Close()
	forbidWalk(t, w)
	if err := w.Start(context.Background()); !errors.Is(err, ErrWatchDirsNotSaved) {
		t.Fatalf("Start() error = %v, want ErrWatchDirsNotSaved", err)
	}
	if got := watchedDirs(w); len(got) != 0 {
		t.Fatalf("refused start left watches: %v", got)
	}
}

func TestRestartFailsWholeProjectOnWatchLimit(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "a", "b")
	first := newTestWatcher(t, root)
	if err := first.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name       string
		cause      error
		wantErr    bool
		wantFailed int
	}{
		{"watch limit", syscall.ENOSPC, true, 0},
		{"one unreadable directory", syscall.EACCES, false, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := newTestWatcher(t, root)
			defer w.Close()
			forbidWalk(t, w)
			add := w.addWatch
			w.addWatch = func(path string) error {
				if path == filepath.Join(root, "b") {
					return test.cause
				}
				return add(path)
			}
			err := w.Start(context.Background())
			var registration *RegistrationError
			if test.wantErr != errors.As(err, &registration) {
				t.Fatalf("Start() error = %v", err)
			}
			if w.UnregisteredDirs() != test.wantFailed {
				t.Fatalf("UnregisteredDirs = %d, want %d", w.UnregisteredDirs(), test.wantFailed)
			}
		})
	}
}

// A directory a live event names is registered, alone: nothing inside it is
// listed, a subdirectory that was already there stays unwatched, and the
// owner is told its contents are unknown. A removed directory leaves the
// saved set, and the same path created again is watched anew.
func TestLiveDirectoryChangesUpdateSavedSet(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "old")
	w := newTestWatcher(t, root)
	// Events are fed by hand: the kernel's own event for "fresh" could
	// register it before "inner" exists and then report "inner" too.
	w.backendEvents, w.backendErrors = make(chan fsnotify.Event), make(chan error)
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	forbidWalk(t, w)

	mkdirs(t, root, "fresh/inner")
	if err := os.WriteFile(filepath.Join(root, "fresh", "already.go"), []byte("package fresh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "fresh"), Op: fsnotify.Create}); err != nil {
		t.Fatal(err)
	}
	// The only event is the disclosure; the file already inside is not imported.
	select {
	case got := <-w.Events():
		if got.Type != EventDirUnobserved || got.Path != "fresh" {
			t.Fatalf("event = %+v, want DIR-UNOBSERVED fresh", got)
		}
	case <-time.After(eventDeadline):
		t.Fatal("new directory was not disclosed")
	}
	if err := os.RemoveAll(filepath.Join(root, "old")); err != nil {
		t.Fatal(err)
	}
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "old"), Op: fsnotify.Remove}); err != nil {
		t.Fatal(err)
	}
	if got := watchedDirs(w); len(got) != 2 || got[1] != "fresh" {
		t.Fatalf("registered %v, want [. fresh]", got)
	}
	w.flushWatchDirs()
	saved, err := loadWatchDirs(w.dirsPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(saved) != 2 {
		t.Fatalf("saved set = %v", saved)
	}

	mkdirs(t, root, "old")
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "old"), Op: fsnotify.Create}); err != nil {
		t.Fatal(err)
	}
	if got := watchedDirs(w); len(got) != 3 || got[2] != "old" {
		t.Fatalf("registered %v, want old watched again", got)
	}
}

// A watched folder moved out of the root yields one DIR-REMOVED receipt for
// it (the files inside report nothing), and its watches are dropped. A
// recreate right after must not overwrite the pending receipt.
func TestMovedOutFolderEmitsRemovalReceipt(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "pkg/deep")
	w := newTestWatcher(t, root)
	w.backendEvents, w.backendErrors = make(chan fsnotify.Event), make(chan error)
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	forbidWalk(t, w)

	if err := os.Rename(filepath.Join(root, "pkg"), filepath.Join(t.TempDir(), "pkg")); err != nil {
		t.Fatal(err)
	}
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "pkg"), Op: fsnotify.Rename}); err != nil {
		t.Fatal(err)
	}
	// The folder's own IN_MOVE_SELF repeats the name; it is not a second receipt.
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "pkg"), Op: fsnotify.Remove}); err != nil {
		t.Fatal(err)
	}
	mkdirs(t, root, "pkg")
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "pkg"), Op: fsnotify.Create}); err != nil {
		t.Fatal(err)
	}
	if got := watchedDirs(w); len(got) != 2 || got[1] != "pkg" {
		t.Fatalf("registered %v, want [. pkg] with pkg/deep dropped", got)
	}
	select {
	case got := <-w.Events():
		if got.Type != EventDirRemoved || got.Path != "pkg" {
			t.Fatalf("event = %+v, want DIR-REMOVED pkg", got)
		}
	case <-time.After(eventDeadline):
		t.Fatal("moved-out folder was not reported")
	}
	select {
	case got := <-w.Events():
		t.Fatalf("unexpected second event %+v", got)
	case <-time.After(3 * time.Duration(w.debounceMs) * time.Millisecond):
	}
}

// Rule files are dot-named. Their changes must reach the index owner; other
// dot-named files stay ignored.
func TestRuleFileChangeEmitsRulesEvent(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, root, "sub")
	w := newTestWatcher(t, root)
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, ".hidden.go"), Op: fsnotify.Write}); err != nil {
		t.Fatal(err)
	}
	w.pendingMu.Lock()
	queued := len(w.pending)
	w.pendingMu.Unlock()
	if queued != 0 {
		t.Fatal("a dot-named source file was queued")
	}
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, "sub", ".gitignore"), Op: fsnotify.Write}); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, FileEvent{Type: EventRules, Path: filepath.Join("sub", ".gitignore")})
	if err := w.handleEvent(fsnotify.Event{Name: filepath.Join(root, ".grepaiignore"), Op: fsnotify.Remove}); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, w, FileEvent{Type: EventRules, Path: ".grepaiignore"})
}
