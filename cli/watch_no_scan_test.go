package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/watcher"
)

// singleProjectFixture is a project with a saved config and two files, the
// state `grepai init` leaves.
func singleProjectFixture(t *testing.T) (string, int) {
	t.Helper()
	root := t.TempDir()
	for name, text := range map[string]string{"main.go": "package main\nfunc main() {}\n", "other.go": "package main\nfunc other() {}\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.DefaultConfig()
	cfg.Store.Backend = "gob"
	cfg.RPG.Enabled = false
	dim := 8
	cfg.Embedder.Dimensions = &dim
	if err := cfg.Save(root); err != nil {
		t.Fatal(err)
	}
	return root, dim
}

// runSingleProjectWatch runs one watch session until it reports ready, then
// stops it and returns its error.
func runSingleProjectWatch(t *testing.T, root string, dim int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- watchProject(ctx, root, &stubEmbedder{dim: dim}, true, func() { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-result:
		t.Fatalf("watch session ended before it was ready: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("watch session never became ready")
	}
	cancel()
	if err := awaitWatchTestValue(t, result, "watch session stop"); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("watch session error: %v", err)
	}
}

func gobDocument(t *testing.T, root, path string) *store.Document {
	t.Helper()
	st := store.NewGOBStore(config.GetIndexPath(root))
	if err := st.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	doc, err := st.GetDocument(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// `grepai watch` on a project nobody built does not build it. It stays up,
// reports ready, writes nothing into the project and says what to run.
func TestSingleProjectStartWithoutRescanNeverBuilds(t *testing.T) {
	root, dim := singleProjectFixture(t)
	gitCalls := forbidGitOnPath(t)
	buf := captureLog(t)
	runSingleProjectWatch(t, root, dim)
	for _, name := range []string{"scan-snapshot.gob", "coverage.json", "ignore-files.gob", "watch-dirs"} {
		if _, err := os.Stat(filepath.Join(config.GetConfigDir(root), name)); !os.IsNotExist(err) {
			t.Fatalf("unbuilt start wrote %s: %v", name, err)
		}
	}
	if doc := gobDocument(t, root, "main.go"); doc != nil {
		t.Fatalf("unbuilt start indexed main.go: %+v", doc)
	}
	if c, err := indexer.ReadCoverage(root); err != nil || c.State != indexer.CoverageUnbuilt {
		t.Fatalf("coverage = %+v, %v", c, err)
	}
	if !strings.Contains(buf.String(), "Index not built for "+root+": run 'grepai watch --rescan'") {
		t.Fatalf("unbuilt start did not say how to build:\n%s", buf.String())
	}
	if strings.Contains(buf.String(), "Performing initial scan") || gitCalls() != "" {
		t.Fatalf("unbuilt start scanned: git=%q\n%s", gitCalls(), buf.String())
	}
}

// The explicit rescan builds. The next plain start walks nothing, runs no
// git, replays exactly the journaled path, leaves an unjournaled edit as it
// was indexed, and records that it does not know what changed meanwhile.
func TestSingleProjectRestartReplaysOnlyJournalAfterExplicitBuild(t *testing.T) {
	root, dim := singleProjectFixture(t)
	func() {
		explicitRescan(t)
		runSingleProjectWatch(t, root, dim)
		watchRescan = false
	}()
	if c, err := indexer.ReadCoverage(root); err != nil || !c.Built || len(c.Gaps) != 0 {
		t.Fatalf("explicit build coverage = %+v, %v", c, err)
	}
	mainBefore, otherBefore := gobDocument(t, root, "main.go"), gobDocument(t, root, "other.go")
	if mainBefore == nil || otherBefore == nil {
		t.Fatal("explicit build did not index the project")
	}

	// Stopped. Both files change; only other.go was named by a live event
	// (journaled, then the process died before indexing it).
	for name, text := range map[string]string{"main.go": "package main\nfunc main() { println(1) }\n", "other.go": "package main\nfunc other() { println(2) }\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(config.GetConfigDir(root), "pending-paths"), []byte("\"other.go\"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	gitCalls := forbidGitOnPath(t)
	buf := captureLog(t)
	runSingleProjectWatch(t, root, dim)

	if doc := gobDocument(t, root, "other.go"); doc == nil || doc.Hash == otherBefore.Hash {
		t.Fatalf("journaled change was not replayed: %+v", doc)
	}
	if doc := gobDocument(t, root, "main.go"); doc == nil || doc.Hash != mainBefore.Hash {
		t.Fatalf("restart read a file no saved fact named: %+v", doc)
	}
	c, err := indexer.ReadCoverage(root)
	if err != nil || c.State != indexer.CoverageStale || !c.HasGap(indexer.GapUnobservedWindow) || c.Pending != 0 {
		t.Fatalf("restart coverage = %+v, %v", c, err)
	}
	if _, err := os.Stat(filepath.Join(config.GetConfigDir(root), "pending-paths")); !os.IsNotExist(err) {
		t.Fatalf("replayed and saved change stayed journaled: %v", err)
	}
	if strings.Contains(buf.String(), "Performing initial scan") || strings.Contains(buf.String(), "Initial scan complete") || gitCalls() != "" {
		t.Fatalf("restart scanned: git=%q\n%s", gitCalls(), buf.String())
	}
}

// A built project whose directories cannot be registered from saved state
// (an index built before the directory set was saved, or no event source at
// all as on macOS) is not walked and not polled. Its record says live
// changes do not reach it.
func TestWorkspaceProjectWithoutLiveWatchIsUnavailableNotScanned(t *testing.T) {
	for _, mode := range []string{"no saved directory set", "no event source"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"), 0644); err != nil {
				t.Fatal(err)
			}
			ws := &config.Workspace{Name: "test"}
			project := config.ProjectEntry{Name: "project", Path: root}
			counted := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
			prebuildWorkspaceProject(t, ws, project, counted)
			var backend *watcher.Backend
			if mode == "no saved directory set" {
				if err := os.Remove(filepath.Join(config.GetConfigDir(root), "watch-dirs")); err != nil {
					t.Fatal(err)
				}
				var err error
				if backend, err = watcher.NewBackend(); err != nil {
					t.Fatal(err)
				}
				defer backend.Close()
			}
			counted.lists = 0
			gitCalls := forbidGitOnPath(t)
			r, w, err := initializeWorkspaceRuntime(context.Background(), ws, project, &noOpEmbedder{}, counted, backend, true)
			if err == nil || r == nil || w != nil {
				t.Fatalf("r=%v w=%v err=%v, want a runtime without a watcher", r, w, err)
			}
			c := r.idx.Coverage()
			if c.State != indexer.CoverageUnavailable || !c.HasGap(indexer.GapNoLiveWatch) {
				t.Fatalf("coverage = %+v", c)
			}
			if plan := r.idx.PlanStartup(r.rebuild); plan.Kind != indexer.StartupNone {
				t.Fatalf("unwatched project planned work: %+v", plan)
			}
			if counted.lists != 0 || gitCalls() != "" {
				t.Fatalf("unwatched project was scanned: listings=%d git=%q", counted.lists, gitCalls())
			}
		})
	}
}

// A workspace project with no config file is built with defaults, and the
// build saves config.yaml. The next start reads that file; it must not see
// the same defaults as changed scan settings.
func TestWorkspaceRestartAfterFirstBuildKeepsScope(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	ws := &config.Workspace{Name: "test"}
	project := config.ProjectEntry{Name: "project", Path: root}
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	prebuildWorkspaceProject(t, ws, project, shared)
	if !config.Exists(root) {
		t.Fatal("build did not save config.yaml; the case under test needs it")
	}
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	r, w, err := initializeWorkspaceRuntime(context.Background(), ws, project, &noOpEmbedder{}, shared, backend, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	c := r.idx.Coverage()
	if c.HasGap(indexer.GapScopeChanged) {
		t.Fatalf("unchanged settings reported as scope change: %+v", c)
	}
	if !c.HasGap(indexer.GapUnobservedWindow) {
		t.Fatalf("restart not recorded: %+v", c)
	}
}

// Pumpkin reads these lines. An explicit build must publish the project's new
// state and the aggregate file before its completion line, which Pumpkin
// takes as the end of that project's work.
func TestBuildPublishesCoverageBeforeCompletionLine(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	ws := &config.Workspace{Name: "test"}
	project := config.ProjectEntry{Name: "project", Path: root}
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, w, err := initializeWorkspaceRuntimeMode(ctx, ws, project, &noOpEmbedder{}, shared, backend, true, true)
	if err != nil {
		t.Fatal(err)
	}
	logDir := t.TempDir()
	coverage := newWorkspaceCoverageWriter(logDir, ws.Name)
	r.publishCoverage = coverage.refresh
	buf := captureLog(t)
	coverage.announce(coverage.attach(map[string]*workspaceProjectRuntime{project.Path: r}, nil), 0)

	var aggregateAtCompletion workspaceCoverageReport
	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	buildErr := reconcileWorkspaceProject(ctx, r)
	if strings.Contains(buf.String(), "Initial scan complete") {
		aggregateAtCompletion = readWorkspaceCoverage(logDir, ws.Name)
	}
	cancel()
	<-writer.done
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.symbolStore.Close(); err != nil {
		t.Fatal(err)
	}
	if buildErr != nil {
		t.Fatal(buildErr)
	}

	logged := buf.String()
	want := []string{
		"startup: no scan; 0 project(s) replay saved changes, 1 not built, 0 stale, 0 unavailable, 0 complete\n",
		"[project] coverage: unbuilt\n",
		"[project] coverage: complete\n",
		"coverage changed: 0 not built, 0 stale, 0 unavailable, 1 complete\n",
		"[project] Initial scan complete: ",
	}
	at := 0
	for _, line := range want {
		i := strings.Index(logged[at:], line)
		if i < 0 {
			t.Fatalf("missing or out of order %q in:\n%s", line, logged)
		}
		at += i + len(line)
	}
	if aggregateAtCompletion.Counts == nil || aggregateAtCompletion.Counts[string(indexer.CoverageComplete)] != 1 || aggregateAtCompletion.Watcher != "running" {
		t.Fatalf("aggregate at completion = %+v", aggregateAtCompletion)
	}
}

// A live event on a rule file removes what the new rules exclude and records
// the gap; a failed embed stays journaled until it succeeds and is saved.
func TestLiveRuleChangeAndFailedEmbedThroughEventHandler(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	r := gitReconcileRuntime(t, "project", shared)
	ctx := context.Background()
	root := r.project.Path
	var lastWrite time.Time
	handle := func(event watcher.FileEvent) {
		t.Helper()
		if err := handleFileEvent(ctx, r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, event, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	if err := os.WriteFile(filepath.Join(root, ".grepaiignore"), []byte("other.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	handle(watcher.FileEvent{Type: watcher.EventRules, Path: ".grepaiignore"})
	if doc, err := r.vectorStore.GetDocument(ctx, "other.go"); err != nil || doc != nil {
		t.Fatalf("newly ignored file stayed indexed: %v %v", doc, err)
	}
	if doc, err := r.vectorStore.GetDocument(ctx, "main.go"); err != nil || doc == nil {
		t.Fatalf("allowed file was removed: %v %v", doc, err)
	}
	if !r.idx.Coverage().HasGap(indexer.GapIgnoreRulesChanged) {
		t.Fatalf("rule change not disclosed: %+v", r.idx.Coverage())
	}

	if err := os.WriteFile(filepath.Join(root, "bad.go"), []byte("package main\n// POISON\n"), 0644); err != nil {
		t.Fatal(err)
	}
	good := r.idx
	r.idx = indexer.NewIndexer(root, r.vectorStore, &poisonFileEmbedder{}, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	handle(watcher.FileEvent{Type: watcher.EventCreate, Path: "bad.go"})
	if pending := r.idx.PendingPaths(); len(pending) != 1 || pending[0] != "bad.go" {
		t.Fatalf("failed embed left the journal: %v", pending)
	}
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	if c, err := indexer.ReadCoverage(root); err != nil || c.Pending != 1 || c.State != indexer.CoverageStale {
		t.Fatalf("pending change not disclosed: %+v %v", c, err)
	}

	// The file is fixed; its next event indexes it and the entry clears.
	if err := os.WriteFile(filepath.Join(root, "bad.go"), []byte("package main\nfunc fixed() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	r.idx = good
	if err := r.idx.JournalPending("bad.go"); err != nil { // this indexer instance learns the journaled path
		t.Fatal(err)
	}
	handle(watcher.FileEvent{Type: watcher.EventModify, Path: "bad.go"})
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	if pending := r.idx.PendingPaths(); len(pending) != 0 {
		t.Fatalf("indexed and saved path stayed journaled: %v", pending)
	}
	if doc, err := r.vectorStore.GetDocument(ctx, "bad.go"); err != nil || doc == nil {
		t.Fatalf("fixed file not indexed: %v %v", doc, err)
	}
}

// A built project whose runtime cannot be set up is reported as not watched,
// never with the state it had while a watcher ran.
func TestProjectThatFailsToInitializeIsReportedUnwatched(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	built := gitReconcileRuntime(t, "built", shared)
	c := unwatchedProjectCoverage(built.project.Path, errors.New("config folder unreadable"))
	if c.State != indexer.CoverageUnavailable || !c.HasGap(indexer.GapNoLiveWatch) {
		t.Fatalf("coverage = %+v", c)
	}
	if never := unwatchedProjectCoverage(t.TempDir(), errors.New("x")); never.State != indexer.CoverageUnbuilt || never.Built {
		t.Fatalf("never-built coverage = %+v", never)
	}
}

// A directory that appears while watching is recorded as a gap, once, and
// the watch owner is told the record changed. Nothing in it is read.
func TestNewDirectoryEventRecordsGapWithoutImporting(t *testing.T) {
	shared := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
	r := gitReconcileRuntime(t, "project", shared)
	root := r.project.Path
	if err := os.MkdirAll(filepath.Join(root, "moved", "deep"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "moved", "deep", "in.go"), []byte("package deep\n"), 0644); err != nil {
		t.Fatal(err)
	}
	notified := 0
	r.idx.SetMutationHook(func() { notified++ })
	shared.lists = 0
	var lastWrite time.Time
	for range 2 {
		if err := handleFileEvent(context.Background(), r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, watcher.FileEvent{Type: watcher.EventDirUnobserved, Path: "moved"}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	c := r.idx.Coverage()
	if c.State != indexer.CoverageStale || !c.HasGap(indexer.GapNewDirContentsUnknown) || len(c.Gaps) != 1 {
		t.Fatalf("coverage = %+v", c)
	}
	if notified != 1 {
		t.Fatalf("owner notified %d time(s), want once", notified)
	}
	if doc, err := r.vectorStore.GetDocument(context.Background(), "moved/deep/in.go"); err != nil || doc != nil {
		t.Fatalf("contents of the new directory were imported: %v %v", doc, err)
	}
	if shared.lists != 0 {
		t.Fatalf("store listed %d time(s)", shared.lists)
	}
}

func deadPID(t *testing.T) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return cmd.Process.Pid
}

// The aggregate is one file for the whole workspace. It is rewritten only
// when a record changed; a reader never reports "complete" for a watcher
// that is gone, and a missing file is "unknown", not an empty success.
func TestWorkspaceCoverageAggregate(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	built := gitReconcileRuntime(t, "built", shared)
	dormant := &projectDormantError{project: config.ProjectEntry{Name: "never", Path: "/nowhere"}, coverage: indexer.Coverage{Version: 1, State: indexer.CoverageUnbuilt, StoreMembership: "unverified", Gaps: []indexer.CoverageGap{}}}
	logDir := t.TempDir()

	if report := readWorkspaceCoverage(logDir, "test"); report.Known || report.Watcher != "unknown" || report.Counts != nil || report.Projects != nil {
		t.Fatalf("missing aggregate = %+v", report)
	}
	raw, err := json.Marshal(readWorkspaceCoverage(logDir, "test"))
	if err != nil || !strings.Contains(string(raw), `"known":false`) || !strings.Contains(string(raw), `"counts":null`) || !strings.Contains(string(raw), `"projects":null`) {
		t.Fatalf("missing aggregate JSON = %s, %v", raw, err)
	}

	writer := newWorkspaceCoverageWriter(logDir, "test")
	writer.refresh() // not attached yet: a hook fired during startup writes nothing
	if _, err := os.Stat(daemon.GetWorkspaceCoverageFile(logDir, "test")); !os.IsNotExist(err) {
		t.Fatalf("aggregate written before the projects were known: %v", err)
	}
	writer.attach(map[string]*workspaceProjectRuntime{built.project.Path: built}, []*projectDormantError{dormant})
	path := daemon.GetWorkspaceCoverageFile(logDir, "test")
	first, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	writer.refresh()
	second, err := os.Stat(path)
	if err != nil || !second.ModTime().Equal(first.ModTime()) {
		t.Fatalf("unchanged records rewrote the aggregate: %v", err)
	}

	report := readWorkspaceCoverage(logDir, "test")
	if !report.Known || report.Watcher != "running" || report.PID != os.Getpid() {
		t.Fatalf("live aggregate = %+v", report)
	}
	if report.Counts["complete"] != 1 || report.Counts["unbuilt"] != 1 || len(report.Projects) != 2 {
		t.Fatalf("live counts = %+v", report.Counts)
	}

	// The same file, written by a watcher that has since exited.
	var file workspaceCoverageFile
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, &file); err != nil {
		t.Fatal(err)
	}
	file.PID = deadPID(t)
	content, err = json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		t.Fatal(err)
	}
	report = readWorkspaceCoverage(logDir, "test")
	if !report.Known || report.Watcher != "not-running" || report.Counts["complete"] != 0 || report.Counts["stale"] != 1 {
		t.Fatalf("dead watcher aggregate = %+v", report)
	}
	for _, project := range report.Projects {
		if project.Project == "built" && !project.HasGap(indexer.GapUnobservedWindow) {
			t.Fatalf("dead watcher project = %+v", project)
		}
	}

	// A gap added later changes the file on the next refresh.
	if err := built.idx.AddCoverageGap(indexer.GapSymbolIndexUnreadable, "decode failed"); err != nil {
		t.Fatal(err)
	}
	writer.refresh()
	if report := readWorkspaceCoverage(logDir, "test"); report.Counts["stale"] != 1 || report.Watcher != "running" {
		t.Fatalf("refreshed aggregate = %+v", report)
	}
}

// `search --json --coverage` reports the coverage of the scope that was
// asked for, with zero results too, from the one aggregate file.
func TestSearchCoverageCoversRequestedScope(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	one := gitReconcileRuntime(t, "one", shared)
	two := gitReconcileRuntime(t, "two", shared)
	if err := two.idx.AddCoverageGap(indexer.GapNoLiveWatch, "inotify limit"); err != nil {
		t.Fatal(err)
	}
	logDir := t.TempDir()
	newWorkspaceCoverageWriter(logDir, "test").attach(map[string]*workspaceProjectRuntime{"one": one, "two": two}, nil)
	previous := searchLogDir
	searchLogDir = logDir
	t.Cleanup(func() { searchLogDir = previous })
	ws := &config.Workspace{Name: "test", Projects: []config.ProjectEntry{one.project, two.project, {Name: "three", Path: "/three"}}}

	whole, err := workspaceSearchCoverage(ws, nil, nil) // zero results
	if err != nil {
		t.Fatal(err)
	}
	if !whole.Known || whole.Scope != "workspace" || whole.Counts["complete"] != 1 || whole.Counts["unavailable"] != 1 || len(whole.Projects) != 0 {
		t.Fatalf("whole-workspace coverage = %+v", whole)
	}
	owners, err := workspaceSearchCoverage(ws, nil, []string{"test/two/main.go", "test/two/other.go"})
	if err != nil || len(owners.Projects) != 1 || owners.Projects[0].Project != "two" || owners.Projects[0].State != indexer.CoverageUnavailable {
		t.Fatalf("result-owner coverage = %+v, %v", owners, err)
	}
	named, err := workspaceSearchCoverage(ws, []string{"one", "three"}, nil)
	if err != nil || len(named.Projects) != 2 || named.Counts["complete"] != 1 || named.Counts["unbuilt"] != 1 || named.Counts["unavailable"] != 0 {
		t.Fatalf("named-project coverage = %+v, %v", named, err)
	}

	wrapped, err := wrapSearchCoverage("[]\n", whole)
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Results  []SearchResultJSON `json:"results"`
		Coverage searchCoverageJSON `json:"coverage"`
	}
	if err := json.Unmarshal([]byte(wrapped), &envelope); err != nil || envelope.Results == nil || len(envelope.Results) != 0 || !envelope.Coverage.Known {
		t.Fatalf("envelope = %s, %v", wrapped, err)
	}

	searchLogDir = t.TempDir() // no watcher ever wrote here
	unknown, err := workspaceSearchCoverage(ws, nil, []string{"test/two/main.go"})
	if err != nil || unknown.Known || unknown.Watcher != "unknown" || unknown.Counts != nil || unknown.Projects != nil {
		t.Fatalf("unknown coverage = %+v, %v", unknown, err)
	}
}

func TestStatusCoverageLines(t *testing.T) {
	since := time.Date(2026, 12, 7, 18, 0, 0, 0, time.UTC)
	got := renderCoverageSummary(indexer.Coverage{State: indexer.CoverageStale, Built: true, BuiltAt: since, Pending: 2, StoreMembership: "unverified",
		Gaps: []indexer.CoverageGap{{Kind: indexer.GapUnobservedWindow, Detail: "not watched", Since: since}}})
	want := "Coverage: stale\nCoverage built at: 2026-12-07T18:00:00Z\nCoverage pending changes: 2\nCoverage store membership: unverified\nCoverage gap: unobserved-window since 2026-12-07T18:00:00Z: not watched\n"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if unbuilt := renderCoverageSummary(indexer.Coverage{State: indexer.CoverageUnbuilt, StoreMembership: "unverified"}); !strings.Contains(unbuilt, "Coverage built at: never\n") {
		t.Fatalf("unbuilt summary:\n%s", unbuilt)
	}
}

func TestRescanProjectSelection(t *testing.T) {
	ws := &config.Workspace{Name: "test", Projects: []config.ProjectEntry{{Name: "a"}, {Name: "b"}}}
	set := func(all bool, names ...string) {
		previousAll, previousNames := watchRescan, watchRescanProjects
		watchRescan, watchRescanProjects = all, names
		t.Cleanup(func() { watchRescan, watchRescanProjects = previousAll, previousNames })
	}
	set(false)
	if rebuild, err := workspaceRebuildSelector(ws); err != nil || rebuild("a") || rebuild("b") {
		t.Fatalf("a plain start selected a project to rebuild: %v", err)
	}
	set(true)
	if rebuild, err := workspaceRebuildSelector(ws); err != nil || !rebuild("a") || !rebuild("b") {
		t.Fatalf("--rescan did not select every project: %v", err)
	}
	set(false, "b")
	if rebuild, err := workspaceRebuildSelector(ws); err != nil || rebuild("a") || !rebuild("b") {
		t.Fatalf("--rescan-project b selection wrong: %v", err)
	}
	set(false, "missing")
	if _, err := workspaceRebuildSelector(ws); err == nil {
		t.Fatal("an unknown --rescan-project name was accepted")
	}
}

// A start reads the saved worktree registry and runs no git. Discovery runs
// for an explicit rescan, and when git's worktree folder reports a change.
func TestWorktreesComeFromRegistryAndGitEvents(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found")
	}
	root := t.TempDir()
	runGit(t, root, "init")
	runGit(t, root, "config", "user.email", "test@example.com")
	runGit(t, root, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main(){}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit(t, root, "add", ".")
	runGit(t, root, "commit", "-m", "init")
	if err := config.DefaultConfig().Save(root); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(t.TempDir(), "wt1")
	runGit(t, root, "worktree", "add", "-b", "one", first)

	realPath := os.Getenv("PATH")
	gitCalls := forbidGitOnPath(t)
	if got := knownWorktreesForWatch(root); len(got) != 0 || gitCalls() != "" {
		t.Fatalf("a start without a registry discovered worktrees: %v git=%q", got, gitCalls())
	}
	t.Setenv("PATH", realPath)
	func() {
		explicitRescan(t)
		if got := knownWorktreesForWatch(root); len(got) != 1 || normalizedPath(got[0]) != normalizedPath(first) {
			t.Fatalf("explicit rescan discovery = %v", got)
		}
		watchRescan = false
	}()
	gitCalls = forbidGitOnPath(t)
	if got := knownWorktreesForWatch(root); len(got) != 1 || normalizedPath(got[0]) != normalizedPath(first) || gitCalls() != "" {
		t.Fatalf("restart did not use the saved registry: %v git=%q", got, gitCalls())
	}
	t.Setenv("PATH", realPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if changes := gitWorktreeChanges(ctx, t.TempDir()); changes != nil {
		t.Fatal("a folder that is not a main worktree got a change source")
	}
	changes := gitWorktreeChanges(ctx, root)
	if changes == nil {
		t.Fatal("main worktree got no change source")
	}
	second := filepath.Join(t.TempDir(), "wt2")
	runGit(t, root, "worktree", "add", "-b", "two", second)
	awaitWatchTestSignal(t, changes, "git worktree change event")
	if got := refreshWorktreeRegistry(root); len(got) != 2 {
		t.Fatalf("discovery after the event = %v", got)
	}
	if saved, ok := loadWorktreeRegistry(root); !ok || len(saved) != 2 {
		t.Fatalf("registry after the event = %v %v", saved, ok)
	}
}
