package watcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

const admissionDeadline = 10 * time.Second

// admissionLog is an owner's record of accepted events.
type admissionLog struct {
	mu    sync.Mutex
	paths map[string]bool
	grew  chan struct{}
}

func newAdmissionLog() *admissionLog {
	return &admissionLog{paths: make(map[string]bool), grew: make(chan struct{}, 1)}
}

func (a *admissionLog) admit(events []FileEvent) error {
	a.mu.Lock()
	for _, event := range events {
		a.paths[event.Path] = true
	}
	a.mu.Unlock()
	select {
	case a.grew <- struct{}{}:
	default:
	}
	return nil
}

func (a *admissionLog) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.paths)
}

func (a *admissionLog) waitFor(t *testing.T, want int) {
	t.Helper()
	deadline := time.After(admissionDeadline)
	for a.count() < want {
		select {
		case <-a.grew:
		case <-deadline:
			t.Fatalf("admitted %d of %d paths", a.count(), want)
		}
	}
}

// F-875: with the owner busy (nobody reads Events), every accepted path must
// already be in the owner's record. More paths than the event queue holds.
func TestAcceptedPathsAreAdmittedWhileOwnerIsBusy(t *testing.T) {
	root := t.TempDir()
	w := newTestWatcher(t, root)
	log := newAdmissionLog()
	w.SetAdmission(log.admit)
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	total := cap(w.events) + 60
	for i := 0; i < total; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("f%03d.go", i)), []byte("package p\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	log.waitFor(t, total)
	select {
	case err := <-w.Errors():
		t.Fatalf("a busy owner must not be fatal: %v", err)
	default:
	}
	// The owner comes back: each path arrives, none was dropped.
	seen := make(map[string]bool)
	for len(seen) < total {
		select {
		case event := <-w.Events():
			seen[event.Path] = true
		case <-time.After(admissionDeadline):
			t.Fatalf("received %d of %d paths", len(seen), total)
		}
	}
}

// The owner's record fails: the watcher stops with that error and the event
// is not queued as if it had been recorded.
func TestAdmissionFailureIsFatalAndEventIsNotQueued(t *testing.T) {
	root := t.TempDir()
	w := newTestWatcher(t, root)
	diskFull := errors.New("disk full")
	w.SetAdmission(func([]FileEvent) error { return diskFull })
	if err := w.StartWithWalk(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := os.WriteFile(filepath.Join(root, "a.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-w.Errors():
		var fatal *FatalError
		if !errors.As(err, &fatal) || !errors.Is(err, diskFull) {
			t.Fatalf("Errors() = %T %v, want FatalError wrapping the write failure", err, err)
		}
	case <-time.After(admissionDeadline):
		t.Fatal("failed admission was not reported")
	}
	<-w.processingDone
	select {
	case event := <-w.Events():
		t.Fatalf("unrecorded event was queued: %+v", event)
	default:
	}
}

// A busy owner costs one waiting event per path however many bursts repeat
// it, and a debounce flush never blocks (the old flush blocked a goroutine
// per burst, each holding its own copy).
func TestRepeatedBurstsWaitOncePerPath(t *testing.T) {
	root := t.TempDir()
	w := newTestWatcher(t, root)
	defer w.Close()
	queue := cap(w.events)
	paths := queue + 50
	burst := func() {
		w.pendingMu.Lock()
		for i := 0; i < paths; i++ {
			path := fmt.Sprintf("f%03d.go", i)
			w.pending[path] = FileEvent{Type: EventModify, Path: path}
		}
		w.pendingMu.Unlock()
		done := make(chan struct{})
		go func() { w.flush(); close(done) }()
		select {
		case <-done:
		case <-time.After(admissionDeadline):
			t.Fatal("flush blocked on a busy owner")
		}
	}
	waiting := func() int {
		w.pendingMu.Lock()
		defer w.pendingMu.Unlock()
		return len(w.ready)
	}
	burst()
	// The dispatcher fills the queue and holds one more event.
	deadline := time.Now().Add(admissionDeadline)
	for len(w.events) != queue || waiting() != paths-queue-1 {
		if time.Now().After(deadline) {
			t.Fatalf("queue=%d waiting=%d", len(w.events), waiting())
		}
		time.Sleep(time.Millisecond)
	}
	for i := 0; i < 20; i++ {
		burst()
	}
	if got := waiting(); got != paths {
		t.Fatalf("%d events wait for %d paths", got, paths)
	}
	// queue+1 left before the repeats; every path then waits exactly once.
	want := queue + 1 + paths
	for got := 0; got < want; got++ {
		select {
		case <-w.Events():
		case <-time.After(admissionDeadline):
			t.Fatalf("received %d of %d events", got, want)
		}
	}
	select {
	case event := <-w.Events():
		t.Fatalf("duplicate event delivered: %+v", event)
	case <-time.After(50 * time.Millisecond):
	}
}

// A delete waiting for the owner is not downgraded by a later burst.
func TestWaitingRemovalOutranksLaterModify(t *testing.T) {
	root := t.TempDir()
	w := newTestWatcher(t, root)
	defer w.Close()
	w.pendingMu.Lock()
	w.ready["pkg"] = FileEvent{Type: EventDirRemoved, Path: "pkg"}
	w.readyOrder = append(w.readyOrder, "pkg")
	w.pending["pkg"] = FileEvent{Type: EventDirUnobserved, Path: "pkg"}
	w.pendingMu.Unlock()
	w.flush()
	select {
	case event := <-w.Events():
		if event.Type != EventDirRemoved {
			t.Fatalf("got %s, want the removal receipt", event.Type)
		}
	case <-time.After(admissionDeadline):
		t.Fatal("no event delivered")
	}
}
