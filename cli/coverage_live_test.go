package cli

import (
	"encoding/json"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/internal/fileutil"
	"os"
	"path/filepath"
	"testing"
)

func TestProjectCoverageRequiresLiveWatchLease(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, ".grepai"), 0700); err != nil {
		t.Fatal(err)
	}
	c := indexer.Coverage{Version: 1, State: indexer.CoverageComplete, Built: true, StoreMembership: "unverified"}
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(indexer.CoveragePath(root), raw, 0600); err != nil {
		t.Fatal(err)
	}
	assertState := func(want indexer.CoverageState, watcher string) {
		t.Helper()
		got, state, err := projectCoverageNow(root)
		if err != nil || got.State != want || state != watcher {
			t.Fatalf("coverage = %+v, %s, %v", got, state, err)
		}
	}
	assertState(indexer.CoverageStale, "not-running")
	writer, err := fileutil.AcquireProjectWriterLock(root)
	if err != nil {
		t.Fatal(err)
	}
	assertState(indexer.CoverageStale, "not-running")
	closeLive, err := fileutil.AcquireLiveWatchLock(root)
	if err != nil {
		t.Fatal(err)
	}
	assertState(indexer.CoverageComplete, "running")
	if err := closeLive(); err != nil {
		t.Fatal(err)
	}
	assertState(indexer.CoverageStale, "not-running")
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}
