package fileutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLiveWatchActiveDoesNotCreateAndEndsOnClose(t *testing.T) {
	root := t.TempDir()
	active, err := LiveWatchActive(root)
	if err != nil || active {
		t.Fatalf("missing = %v, %v", active, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".grepai")); !os.IsNotExist(err) {
		t.Fatal("probe created state")
	}
	if err := os.Mkdir(filepath.Join(root, ".grepai"), 0700); err != nil {
		t.Fatal(err)
	}
	closeLive, err := AcquireLiveWatchLock(root)
	if err != nil {
		t.Fatal(err)
	}
	active, err = LiveWatchActive(root)
	if err != nil || !active {
		t.Fatalf("held = %v, %v", active, err)
	}
	if err := closeLive(); err != nil {
		t.Fatal(err)
	}
	active, err = LiveWatchActive(root)
	if err != nil || active {
		t.Fatalf("closed = %v, %v", active, err)
	}
}

func TestLiveWatchProbeSurfacesUnreadableState(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".grepai", "live-watch.lock"), 0700); err != nil {
		t.Fatal(err)
	}
	// Opening a directory must not establish live watching.
	active, err := LiveWatchActive(root)
	if active {
		t.Fatal("directory claimed a live watcher")
	}
	if err == nil {
		t.Fatal("invalid lock file did not fail")
	}
}
