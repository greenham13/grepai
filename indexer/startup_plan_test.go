package indexer

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// startupRun is one simulated watcher start without an explicit rescan, as
// the workspace watcher does it: saved rules, the snapshot from disk, the
// restart record, then the plan and its journaled paths.
type startupRun struct {
	plan      StartupPlan
	walks     int64 // full project walks (scanMetadata)
	ruleWalks int64 // full-tree rule-file walks (matcher discovery)
	reads     int64 // file content reads (each read is also a hash)
	listed    bool  // the store was asked for its whole document list
	idx       *Indexer
	stats     *IndexStats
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

func hashOf(t *testing.T, idx *Indexer, rel string) string {
	t.Helper()
	file, err := idx.scanner.ScanFile(rel)
	if err != nil || file == nil {
		t.Fatalf("scan %s: %v", rel, err)
	}
	return file.Hash
}

// buildProject is the explicit build: rule discovery, the walk, the saved
// rules and the coverage record.
func buildProject(t *testing.T, root string, st *mockStore) *Indexer {
	t.Helper()
	ignore, err := NewIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := ignore.SaveRuleFiles(); err != nil {
		t.Fatal(err)
	}
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), NewScanner(root, ignore), time.Time{})
	idx.SetReconciliationScope("test-scope")
	explicitBuild(t, idx)
	return idx
}

// forbidGit puts a git that records every call first on PATH. A start must
// never run it: `git status` stats every tracked file.
func forbidGit(t *testing.T) (calls func() string) {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	script := "#!/bin/sh\necho \"$@\" >> '" + logPath + "'\nexit 1\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	return func() string {
		raw, err := os.ReadFile(logPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return string(raw)
	}
}

func restartOnce(t *testing.T, root string, st *mockStore, emb interface {
	Embed(context.Context, string) ([]float32, error)
	EmbedBatch(context.Context, []string) ([][]float32, error)
	Dimensions() int
	Close() error
}) startupRun {
	t.Helper()
	ctx := context.Background()
	ruleWalksBefore := ignoreFileWalks.Load()
	ignore, err := NewSavedIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(root, ignore)
	var reads, walks atomic.Int64
	scanner.readFile = func(path string) ([]byte, error) { reads.Add(1); return os.ReadFile(path) }
	if emb == nil {
		emb = newMockEmbedder()
	}
	st.listDocsCalled = false
	idx := NewIndexer(root, st, emb, NewChunker(512, 50), scanner, time.Time{})
	idx.SetReconciliationScope("test-scope")
	idx.scanMetadata = func(ctx context.Context) ([]FileMeta, []string, error) {
		walks.Add(1)
		return scanner.ScanMetadataContext(ctx)
	}
	if err := idx.RecordRestart(); err != nil {
		t.Fatal(err)
	}
	run := startupRun{plan: idx.PlanStartup(false), idx: idx}
	switch run.plan.Kind {
	case StartupBuild:
		t.Fatal("a start without an explicit rescan planned a build")
	case StartupPaths:
		stats, err := idx.ReconcilePaths(ctx, run.plan.Paths, func(run func() error) error { return run() }, nil)
		if err != nil {
			t.Fatal(err)
		}
		run.stats = stats
		if err := idx.PersistScanSnapshot(ctx, true); err != nil {
			t.Fatal(err)
		}
	}
	run.walks, run.reads, run.listed = walks.Load(), reads.Load(), st.listDocsCalled
	run.ruleWalks = ignoreFileWalks.Load() - ruleWalksBefore
	return run
}

func expectNoWork(t *testing.T, run startupRun) {
	t.Helper()
	if run.plan.Kind != StartupNone || run.walks != 0 || run.ruleWalks != 0 || run.reads != 0 || run.listed {
		t.Fatalf("restart did work: plan=%+v walks=%d ruleWalks=%d reads=%d listed=%v", run.plan, run.walks, run.ruleWalks, run.reads, run.listed)
	}
}

// The d51 case: a restart of a built project. It must not walk, run git,
// list the store, or look at any source file. The proof that no file was
// looked at: files edited and deleted while stopped stay exactly as indexed,
// and the record says so instead of claiming fresh.
func TestRestartOfBuiltProjectTouchesNothing(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "sub/.gitignore": "gen/\n", "sub/a.go": "package sub\n"})
	st := newMockStore()
	built := buildProject(t, root, st)
	if c := built.Coverage(); c.State != CoverageComplete || len(c.Gaps) != 0 {
		t.Fatalf("explicit build coverage = %+v", c)
	}
	indexedHash := st.documents["main.go"].Hash
	gitCalls := forbidGit(t)
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	if err := os.Remove(filepath.Join(root, "sub", "a.go")); err != nil {
		t.Fatal(err)
	}

	first := restartOnce(t, root, st, nil)
	expectNoWork(t, first)
	if st.documents["main.go"].Hash != indexedHash {
		t.Fatal("restart read a file no saved fact named")
	}
	if _, ok := st.documents["sub/a.go"]; !ok {
		t.Fatal("restart noticed a deletion: it looked at the tree")
	}
	c := first.idx.Coverage()
	if c.State != CoverageStale || !c.HasGap(GapUnobservedWindow) || c.StoreMembership != "unverified" {
		t.Fatalf("restart did not disclose the unobserved window: %+v", c)
	}

	saved, err := os.ReadFile(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		expectNoWork(t, restartOnce(t, root, st, nil))
	}
	again, err := os.ReadFile(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	infoAgain, err := os.Stat(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(saved, again) || !info.ModTime().Equal(infoAgain.ModTime()) {
		t.Fatal("an unchanged restart rewrote the coverage record")
	}
	if calls := gitCalls(); calls != "" {
		t.Fatalf("restart ran git:\n%s", calls)
	}
}

// A project nobody built stays unbuilt: a start has no saved rules to load,
// and it may not discover them, walk, or write a record that says otherwise.
func TestStartOfUnbuiltProjectNeverBuilds(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	gitCalls := forbidGit(t)
	walksBefore := ignoreFileWalks.Load()
	if _, err := NewSavedIgnoreMatcher(root, nil, ""); !errors.Is(err, ErrIgnoreRulesNotSaved) {
		t.Fatalf("unbuilt project loaded rules: %v", err)
	}
	c, err := ReadCoverage(root)
	if err != nil || c.State != CoverageUnbuilt || c.Built {
		t.Fatalf("coverage = %+v, %v", c, err)
	}
	if _, err := os.Stat(CoveragePath(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading coverage created a record: %v", err)
	}
	if ignoreFileWalks.Load() != walksBefore || gitCalls() != "" {
		t.Fatalf("unbuilt start discovered rules: git=%q", gitCalls())
	}
}

// A live event journals its path before the index is touched. After a crash
// the next start rechecks exactly that path and nothing else.
func TestRestartReplaysOnlyJournaledPaths(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "other.go": "package main\nfunc other() {}\n"})
	st := newMockStore()
	live := buildProject(t, root, st)
	otherHash := st.documents["other.go"].Hash
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	if err := live.JournalPending("main.go"); err != nil { // the event arrived; the process died before indexing it
		t.Fatal(err)
	}
	writeProjectFile(t, root, "other.go", "package main\nfunc other() { println(2) }\n") // changed while stopped: unknown
	gitCalls := forbidGit(t)

	run := restartOnce(t, root, st, nil)
	if run.plan.Kind != StartupPaths || len(run.plan.Paths) != 1 || run.plan.Paths[0] != "main.go" {
		t.Fatalf("plan = %+v", run.plan)
	}
	if run.walks != 0 || run.listed || run.reads != 1 {
		t.Fatalf("replay did more than the journaled path: walks=%d listed=%v reads=%d", run.walks, run.listed, run.reads)
	}
	if st.documents["main.go"].Hash != hashOf(t, run.idx, "main.go") {
		t.Fatal("journaled change not indexed")
	}
	if st.documents["other.go"].Hash != otherHash {
		t.Fatal("replay read a file the journal did not name")
	}
	if pending := run.idx.PendingPaths(); len(pending) != 0 {
		t.Fatalf("resolved path stayed journaled: %v", pending)
	}
	expectNoWork(t, restartOnce(t, root, st, nil))
	if gitCalls() != "" {
		t.Fatalf("replay ran git:\n%s", gitCalls())
	}
}

// The journal entry leaves the file only once the snapshot holding its
// result is saved. Indexed in memory but not saved = replayed, not lost.
func TestPendingEntrySurvivesCrashBeforeDurableSave(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n"})
	st := newMockStore()
	live := buildProject(t, root, st)
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	if err := live.JournalPending("main.go"); err != nil {
		t.Fatal(err)
	}
	file, err := live.scanner.ScanFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	token, err := live.BeginPending("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.IndexFile(context.Background(), *file); err != nil {
		t.Fatal(err)
	}
	live.ResolvePending("main.go", token)
	// Crash here: the snapshot was never saved.
	crashed := restartOnce(t, root, st, nil)
	if crashed.plan.Kind != StartupPaths || len(crashed.plan.Paths) != 1 {
		t.Fatalf("unsaved change was not replayed: %+v", crashed.plan)
	}
	// This time the save happened, so the entry is gone.
	if _, err := os.Stat(pendingJournalPath(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal file kept a durably saved entry: %v", err)
	}
	expectNoWork(t, restartOnce(t, root, st, nil))
}

// A path journaled again after its snapshot was captured belongs to the next
// save, not this one.
func TestPendingCommitKeepsEntryJournaledAgain(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".grepai"), 0755); err != nil {
		t.Fatal(err)
	}
	j := loadPendingJournal(root)
	token, err := j.begin("a.go")
	if err != nil {
		t.Fatal(err)
	}
	j.resolve("a.go", token)
	captured := j.resolved()
	if err := j.admit([]string{"a.go"}); err != nil { // a second event before the save finished
		t.Fatal(err)
	}
	if err := j.commit(captured); err != nil {
		t.Fatal(err)
	}
	if got := loadPendingJournal(root).list(); len(got) != 1 || got[0] != "a.go" {
		t.Fatalf("second event was cleared by the first save: %v", got)
	}
}

type failingEmbedder struct{ mockEmbedder }

func (failingEmbedder) Embed(context.Context, string) ([]float32, error) {
	return nil, errors.New("embedder down")
}
func (failingEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return nil, errors.New("embedder down")
}

// A journaled path that fails to index stays journaled and is disclosed.
func TestFailedReplayStaysPendingAndIsDisclosed(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n"})
	st := newMockStore()
	live := buildProject(t, root, st)
	writeProjectFile(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	if err := live.JournalPending("main.go"); err != nil {
		t.Fatal(err)
	}
	run := restartOnce(t, root, st, &failingEmbedder{})
	if run.stats == nil || run.stats.FilesFailed != 1 {
		t.Fatalf("stats = %+v", run.stats)
	}
	if pending := run.idx.PendingPaths(); len(pending) != 1 {
		t.Fatalf("failed path left the journal: %v", pending)
	}
	if c, err := ReadCoverage(root); err != nil || c.Pending != 1 || c.State != CoverageStale {
		t.Fatalf("pending change not disclosed: %+v %v", c, err)
	}
	// The embedder is back: the same path is replayed and clears.
	again := restartOnce(t, root, st, nil)
	if again.plan.Kind != StartupPaths || st.documents["main.go"].Hash != hashOf(t, again.idx, "main.go") {
		t.Fatalf("pending path not retried: %+v", again.plan)
	}
	if c, err := ReadCoverage(root); err != nil || c.Pending != 0 {
		t.Fatalf("cleared pending count not saved: %+v %v", c, err)
	}
}

func TestReplayRemovesJournaledDeletedFile(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n", "other.go": "package main\nfunc other() {}\n"})
	st := newMockStore()
	live := buildProject(t, root, st)
	if err := os.Remove(filepath.Join(root, "other.go")); err != nil {
		t.Fatal(err)
	}
	if err := live.JournalPending("other.go"); err != nil {
		t.Fatal(err)
	}
	run := restartOnce(t, root, st, nil)
	if run.stats == nil || run.stats.FilesRemoved != 1 {
		t.Fatalf("stats = %+v", run.stats)
	}
	if _, ok := st.documents["other.go"]; ok {
		t.Fatal("deleted file still indexed")
	}
}

// A live change to a rule file re-reads that one file: files it now excludes
// leave the index without a walk, and the gap for files it may newly include
// is recorded. The next start loads the new rules from the saved manifest.
func TestRuleFileChangeReloadsOneFileAndPrunesWithoutWalk(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "gen/out.go": "package gen\n"})
	st := newMockStore()
	idx := buildProject(t, root, st)
	var walks atomic.Int64
	idx.scanMetadata = func(context.Context) ([]FileMeta, []string, error) {
		walks.Add(1)
		return nil, nil, errors.New("a rule change must not walk")
	}
	gitCalls := forbidGit(t)
	ruleWalks := ignoreFileWalks.Load()
	writeProjectFile(t, root, ".gitignore", ".grepai/\ngen/\n")
	removed, err := idx.ApplyRuleFileChange(".gitignore", func(path string) error { return idx.RemoveFile(context.Background(), path) })
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
	if _, ok := st.documents["gen/out.go"]; ok {
		t.Fatal("new .gitignore rule not applied")
	}
	if _, ok := st.documents["main.go"]; !ok {
		t.Fatal("allowed file was removed")
	}
	if !idx.Coverage().HasGap(GapIgnoreRulesChanged) {
		t.Fatalf("rule change not disclosed: %+v", idx.Coverage())
	}
	if walks.Load() != 0 || ignoreFileWalks.Load() != ruleWalks || gitCalls() != "" {
		t.Fatalf("rule change scanned: walks=%d git=%q", walks.Load(), gitCalls())
	}
	// Same content again: nothing to do, nothing recorded twice.
	if removed, err := idx.ApplyRuleFileChange(".gitignore", func(string) error { return errors.New("unexpected removal") }); err != nil || removed != 0 {
		t.Fatalf("unchanged rule file did work: removed=%d err=%v", removed, err)
	}
	next := restartOnce(t, root, st, nil)
	expectNoWork(t, next)
	if !next.idx.scanner.ignore.ShouldIgnore("gen/new.go") {
		t.Fatal("restart lost the reloaded rule")
	}
}

func TestScopeChangeIsDisclosedNotRescanned(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	st := newMockStore()
	buildProject(t, root, st)
	ignore, err := NewSavedIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(256, 20), NewScanner(root, ignore), time.Time{})
	idx.SetReconciliationScope("other chunk size")
	if err := idx.RecordRestart(); err != nil {
		t.Fatal(err)
	}
	if plan := idx.PlanStartup(false); plan.Kind != StartupNone {
		t.Fatalf("scope change planned work: %+v", plan)
	}
	if c := idx.Coverage(); !c.HasGap(GapScopeChanged) || c.State != CoverageStale {
		t.Fatalf("scope change not disclosed: %+v", c)
	}
}

// Only an explicit build clears gaps.
func TestExplicitBuildClearsGaps(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	st := newMockStore()
	buildProject(t, root, st)
	stale := restartOnce(t, root, st, nil)
	if err := stale.idx.AddCoverageGap(GapNoLiveWatch, "inotify limit"); err != nil {
		t.Fatal(err)
	}
	if c := stale.idx.Coverage(); c.State != CoverageUnavailable || len(c.Gaps) != 2 {
		t.Fatalf("coverage = %+v", c)
	}
	// The same gap again changes nothing.
	before, _ := os.ReadFile(CoveragePath(root))
	if err := stale.idx.AddCoverageGap(GapNoLiveWatch, "another reason"); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(CoveragePath(root))
	if !bytes.Equal(before, after) {
		t.Fatal("a repeated gap kind rewrote the record")
	}
	if plan := stale.idx.PlanStartup(true); plan.Kind != StartupBuild {
		t.Fatalf("explicit rescan not planned: %+v", plan)
	}
	rebuilt := buildProject(t, root, st)
	if c := rebuilt.Coverage(); c.State != CoverageComplete || len(c.Gaps) != 0 {
		t.Fatalf("explicit build left gaps: %+v", c)
	}
}

// A snapshot written before coverage.json existed: with a completed-scan
// receipt the project counts as built (and stale after this restart), and
// the paths the old receipt wanted rechecked become pending once. Without a
// receipt it is unbuilt.
func TestLegacySnapshotReceiptBecomesCoverage(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\nfunc main() {}\n", "other.go": "package main\n"})
	st := newMockStore()
	buildProject(t, root, st)
	writeLegacy := func(receipt *GitScanState, dirty []string) {
		t.Helper()
		if err := os.Remove(CoveragePath(root)); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		entries := loadScanSnapshot(root).entries
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		if err := enc.Encode(entries); err != nil {
			t.Fatal(err)
		}
		if receipt != nil {
			if err := enc.Encode(*receipt); err != nil {
				t.Fatal(err)
			}
			if err := enc.Encode(scanSnapshotMeta{GitDirty: dirty}); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(root, ".grepai", "scan-snapshot.gob"), buf.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
	writeLegacy(&GitScanState{HEAD: "abc123", Scope: "test-scope"}, []string{"main.go"})
	gitCalls := forbidGit(t)
	run := restartOnce(t, root, st, nil)
	if run.plan.Kind != StartupPaths || len(run.plan.Paths) != 1 || run.plan.Paths[0] != "main.go" || run.walks != 0 {
		t.Fatalf("legacy recheck list not replayed by path: plan=%+v walks=%d", run.plan, run.walks)
	}
	if c, err := ReadCoverage(root); err != nil || !c.Built || c.State != CoverageStale || !c.HasGap(GapUnobservedWindow) {
		t.Fatalf("legacy receipt coverage = %+v, %v", c, err)
	}
	expectNoWork(t, restartOnce(t, root, st, nil))

	writeLegacy(nil, nil)
	ignore, err := NewSavedIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), NewScanner(root, ignore), time.Time{})
	if c := idx.Coverage(); c.Built || c.State != CoverageUnbuilt {
		t.Fatalf("snapshot without a receipt counted as built: %+v", c)
	}
	if plan := idx.PlanStartup(false); plan.Kind != StartupNone {
		t.Fatalf("unbuilt project planned work: %+v", plan)
	}
	if gitCalls() != "" {
		t.Fatalf("legacy load ran git:\n%s", gitCalls())
	}

	// A real old install also lacks the saved ignore rules, so the watcher
	// reads the record without loading the index. The receipt still counts.
	writeLegacy(&GitScanState{HEAD: "abc123", Scope: "test-scope"}, nil)
	if err := os.Remove(filepath.Join(root, ".grepai", "ignore-files.gob")); err != nil {
		t.Fatal(err)
	}
	if c, err := ReadCoverage(root); err != nil || !c.Built || c.State != CoverageStale || !c.HasGap(GapUnobservedWindow) {
		t.Fatalf("old install without saved rules read as %+v, %v", c, err)
	}
	if _, err := os.Stat(CoveragePath(root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading coverage wrote a record: %v", err)
	}
	c, err := RecordCoverageGap(root, GapIgnoreManifestMissing, "saved ignore rules are missing")
	if err != nil || !c.Built || c.State != CoverageUnavailable || !c.HasGap(GapUnobservedWindow) || !c.HasGap(GapIgnoreManifestMissing) || c.Scope != "test-scope" {
		t.Fatalf("gap on old install = %+v, %v", c, err)
	}
	if saved, err := ReadCoverage(root); err != nil || saved.State != CoverageUnavailable || len(saved.Gaps) != 2 {
		t.Fatalf("adopted record not saved: %+v, %v", saved, err)
	}
	if gitCalls() != "" {
		t.Fatalf("legacy read ran git:\n%s", gitCalls())
	}
}

// An unreadable record claims nothing and is not overwritten by a restart.
func TestCorruptCoverageRecordIsUnbuiltAndKept(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	st := newMockStore()
	buildProject(t, root, st)
	if err := os.WriteFile(CoveragePath(root), []byte("{not json"), 0644); err != nil {
		t.Fatal(err)
	}
	run := restartOnce(t, root, st, nil)
	if c := run.idx.Coverage(); c.Built || c.State != CoverageUnbuilt {
		t.Fatalf("corrupt record trusted: %+v", c)
	}
	if raw, err := os.ReadFile(CoveragePath(root)); err != nil || string(raw) != "{not json" {
		t.Fatalf("corrupt record was overwritten: %q %v", raw, err)
	}
}

// Rules saved under other ignore settings still load (they are filtered
// again), and the difference is reported instead of rediscovered.
func TestSavedRulesUnderOtherSettingsLoadAndReportStale(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\ngen/\n", "main.go": "package main\n"})
	st := newMockStore()
	buildProject(t, root, st)
	gitCalls := forbidGit(t)
	walks := ignoreFileWalks.Load()
	m, err := NewSavedIgnoreMatcher(root, []string{"vendor"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !m.SavedRulesStale() || !m.ShouldIgnore("gen/x.go") || !m.ShouldIgnore("vendor/x.go") {
		t.Fatalf("stale=%v gen=%v vendor=%v", m.SavedRulesStale(), m.ShouldIgnore("gen/x.go"), m.ShouldIgnore("vendor/x.go"))
	}
	if ignoreFileWalks.Load() != walks || gitCalls() != "" {
		t.Fatal("changed settings rediscovered rule files")
	}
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
