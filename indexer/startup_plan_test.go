package indexer

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// startupRun is one simulated watcher start over a persistent store: a fresh
// saved-rules matcher, scanner and indexer (which loads the snapshot from
// disk), then the planned reconcile and receipt, as the workspace watcher does.
type startupRun struct {
	plan        StartupPlan
	walks       int64 // full project walks (scanMetadata)
	ruleWalks   int64 // full-tree rule-file walks (matcher discovery)
	reads       int64 // file content reads (each read is also a hash)
	idx         *Indexer
	indexedHash string
}

func startOnce(t *testing.T, root string, st *mockStore) startupRun {
	t.Helper()
	ctx := context.Background()
	ruleWalksBefore := ignoreFileWalks.Load()
	ignore, err := NewSavedIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	run := startupRun{ruleWalks: ignoreFileWalks.Load() - ruleWalksBefore}
	scanner := NewScanner(root, ignore)
	var reads atomic.Int64
	scanner.readFile = func(path string) ([]byte, error) { reads.Add(1); return os.ReadFile(path) }
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), scanner, time.Time{})
	idx.SetReconciliationScope("test-scope")
	var walks atomic.Int64
	idx.scanMetadata = func(ctx context.Context) ([]FileMeta, []string, error) {
		walks.Add(1)
		return scanner.ScanMetadataContext(ctx)
	}
	apply := func(run func() error) error { return run() }
	run.plan = idx.PlanStartupReconcile(ctx, nil)
	before := ReadScanStart(ctx, root)
	switch run.plan.Kind {
	case StartupFull:
		if _, err := idx.Reconcile(ctx, apply, nil); err != nil {
			t.Fatal(err)
		}
	case StartupPaths:
		if _, err := idx.ReconcilePaths(ctx, run.plan.Paths, apply, nil); err != nil {
			t.Fatal(err)
		}
	}
	if run.plan.Kind != StartupSkip {
		if err := idx.CompleteGitScan(ctx, before); err != nil {
			t.Fatal(err)
		}
	}
	run.walks, run.reads, run.idx = walks.Load(), reads.Load(), idx
	if doc, ok := st.documents["main.go"]; ok {
		run.indexedHash = doc.Hash
	}
	return run
}

func gitProject(t *testing.T, files map[string]string) string {
	t.Helper()
	idx, _, _ := gitReconcileFixtureFiles(t, files)
	if err := os.MkdirAll(filepath.Join(idx.root, ".grepai"), 0755); err != nil {
		t.Fatal(err)
	}
	return idx.root
}

func writeProjectFile(t *testing.T, root, name, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
		t.Fatal(err)
	}
}

func expectFree(t *testing.T, run startupRun) {
	t.Helper()
	if run.plan.Kind != StartupSkip || run.walks != 0 || run.ruleWalks != 0 || run.reads != 0 {
		t.Fatalf("unchanged restart did work: plan=%+v walks=%d ruleWalks=%d reads=%d", run.plan, run.walks, run.ruleWalks, run.reads)
	}
}

func hashOf(t *testing.T, idx *Indexer, rel string) string {
	t.Helper()
	file, err := idx.scanner.ScanFile(rel)
	if err != nil || file == nil {
		t.Fatalf("scan %s: %v", rel, err)
	}
	return file.Hash
}

// The d51 case: a clean checkout plus the untracked root .grepaiignore that
// Pumpkin writes. Before, the untracked file made every such repo "dirty"
// and every start walked it in full.
func TestStartupUnchangedGitRestartIsFree(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "sub/.gitignore": "gen/\n", "sub/a.go": "package sub\n"})
	writeProjectFile(t, root, ".grepaiignore", "# Patterns grepai skips in this folder\ndata\n")
	st := newMockStore()
	first := startOnce(t, root, st)
	if first.plan.Kind != StartupFull || first.walks != 1 {
		t.Fatalf("first start must index: %+v walks=%d", first.plan, first.walks)
	}
	if _, err := os.Stat(filepath.Join(root, ".grepai", "scan-snapshot.gob")); err != nil {
		t.Fatalf("snapshot not written: %v", err)
	}
	expectFree(t, startOnce(t, root, st))
	expectFree(t, startOnce(t, root, st))
}

func TestStartupDirtyTreeChecksOnlyChangedPaths(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "other.go": "package main\nfunc other() {}\n"})
	st := newMockStore()
	startOnce(t, root, st)
	// An edit leaves the tree dirty; only that path is checked.
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	second := startOnce(t, root, st)
	if second.plan.Kind != StartupPaths || len(second.plan.Paths) != 1 || second.plan.Paths[0] != "main.go" || second.walks != 0 {
		t.Fatalf("edit not checked by path: plan=%+v walks=%d", second.plan, second.walks)
	}
	if second.indexedHash != hashOf(t, second.idx, "main.go") {
		t.Fatal("changed file not reindexed")
	}
	expectFree(t, startOnce(t, root, st))
	// A second edit leaves the same porcelain bytes; the path is still rechecked.
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(22) }\n")
	third := startOnce(t, root, st)
	if third.plan.Kind != StartupPaths || third.walks != 0 || third.indexedHash != hashOf(t, third.idx, "main.go") {
		t.Fatalf("second edit of a dirty file missed: plan=%+v walks=%d", third.plan, third.walks)
	}
	if third.reads > 2 {
		t.Fatalf("path check read %d files, want at most main.go", third.reads)
	}
}

func TestStartupCommittedChangeAndDeleteUseHeadDiff(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "other.go": "package main\nfunc other() {}\n"})
	st := newMockStore()
	startOnce(t, root, st)
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(3) }\n")
	if err := os.Remove(filepath.Join(root, "other.go")); err != nil {
		t.Fatal(err)
	}
	runSnapshotGit(t, root, "add", "-A")
	runSnapshotGit(t, root, "commit", "-m", "edit and delete")
	run := startOnce(t, root, st)
	if run.plan.Kind != StartupPaths || run.walks != 0 || len(run.plan.Paths) != 2 {
		t.Fatalf("commit not planned by diff: plan=%+v walks=%d", run.plan, run.walks)
	}
	if run.indexedHash != hashOf(t, run.idx, "main.go") {
		t.Fatal("committed edit not reindexed")
	}
	if _, ok := st.documents["other.go"]; ok {
		t.Fatal("deleted file still indexed")
	}
	expectFree(t, startOnce(t, root, st))
}

// A live edit journals its path, so reverting it while no watcher runs (git
// clean again) is still rechecked instead of leaving the edit indexed.
func TestStartupRechecksLiveEditRevertedWhileStopped(t *testing.T) {
	original := "package main\nfunc main() {}\n"
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": original})
	st := newMockStore()
	run := startOnce(t, root, st)
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(4) }\n")
	file, err := run.idx.scanner.ScanFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.idx.IndexFile(context.Background(), *file); err != nil { // the live event
		t.Fatal(err)
	}
	if err := run.idx.PersistScanSnapshot(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	writeProjectFile(t, root, "main.go", original)
	next := startOnce(t, root, st)
	if next.plan.Kind != StartupPaths || next.walks != 0 || next.indexedHash != hashOf(t, next.idx, "main.go") {
		t.Fatalf("reverted live edit stayed indexed: plan=%+v walks=%d", next.plan, next.walks)
	}
}

func TestStartupChangedRuleFileReloadsRulesAndWalks(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "gen/out.go": "package gen\n"})
	st := newMockStore()
	startOnce(t, root, st)
	if _, ok := st.documents["gen/out.go"]; !ok {
		t.Fatal("fixture: gen/out.go not indexed")
	}
	writeProjectFile(t, root, ".gitignore", ".grepai/\ngen/\n")
	run := startOnce(t, root, st)
	if run.plan.Kind != StartupFull {
		t.Fatalf("rule change not walked: %+v", run.plan)
	}
	if _, ok := st.documents["gen/out.go"]; ok {
		t.Fatal("new .gitignore rule not applied")
	}
	expectFree(t, startOnce(t, root, st))
}

func TestStartupNonGitProjectSecondStartIsFree(t *testing.T) {
	root := t.TempDir()
	writeProjectFile(t, root, "main.go", "package main\nfunc main() {}\n")
	writeProjectFile(t, root, ".gitignore", "gen/\n")
	if err := os.MkdirAll(filepath.Join(root, ".grepai"), 0755); err != nil {
		t.Fatal(err)
	}
	st := newMockStore()
	first := startOnce(t, root, st)
	if first.plan.Kind != StartupFull || first.walks != 1 {
		t.Fatalf("first start must index: %+v", first.plan)
	}
	expectFree(t, startOnce(t, root, st))
}

// An empty project never marked its snapshot dirty, so the file was never
// written and every start logged "Starting without scan snapshot" and walked.
func TestStartupEmptyProjectWritesSnapshot(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".grepai"), 0755); err != nil {
		t.Fatal(err)
	}
	st := newMockStore()
	startOnce(t, root, st)
	if _, err := os.Stat(filepath.Join(root, ".grepai", "scan-snapshot.gob")); err != nil {
		t.Fatalf("empty project snapshot not written: %v", err)
	}
	expectFree(t, startOnce(t, root, st))
}

// Rule files nested repositories bring are found without a tree walk.
func TestSavedMatcherFindsNestedRepositoryRules(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	nested := filepath.Join(root, "vendored")
	writeProjectFile(t, root, "vendored/.gitignore", "build/\n")
	writeProjectFile(t, root, "vendored/lib.go", "package lib\n")
	runSnapshotGit(t, nested, "init")
	before := ignoreFileWalks.Load()
	m, err := NewIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if ignoreFileWalks.Load() != before {
		t.Fatal("git project discovery walked the tree")
	}
	if !m.ShouldIgnore("vendored/build/x.go") {
		t.Fatal("nested repository .gitignore not loaded")
	}
}
