package cli

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
	"github.com/yoanbernabeu/grepai/watcher"
)

type reconcileObservedStore struct {
	store.VectorStore
	saved chan string
}

func (s *reconcileObservedStore) SaveDocument(ctx context.Context, doc store.Document) error {
	if err := s.VectorStore.SaveDocument(ctx, doc); err != nil {
		return err
	}
	select {
	case s.saved <- doc.Path:
	default:
	}
	return nil
}

func reconcileRuntimeFixture(t *testing.T) (*workspaceProjectRuntime, *reconcileObservedStore, *fakeWatchSource) {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	ignore, err := indexer.NewIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	scanner := indexer.NewScanner(root, ignore)
	st := &reconcileObservedStore{VectorStore: store.NewGOBStore(config.GetIndexPath(root)), saved: make(chan string, 8)}
	source := newFakeWatchSource()
	source.events = make(chan watcher.FileEvent, 8)
	cfg := config.DefaultConfig()
	return &workspaceProjectRuntime{
		project: config.ProjectEntry{Name: "test", Path: root}, cfg: cfg,
		idx:     indexer.NewIndexer(root, st, &noOpEmbedder{}, indexer.NewChunker(512, 50), scanner, time.Time{}),
		scanner: scanner, extractor: trace.NewRegexExtractor(),
		symbolStore: trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root)),
		vectorStore: st, tracedLanguages: []string{".go"}, watcher: source,
	}, st, source
}

func TestReconciliationLiveEventsDuringGrace(t *testing.T) {
	r, st, source := reconcileRuntimeFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	fence := newWatchMutationFence()
	writer := startWorkspaceProjectWriter(ctx, fence, r)
	defer func() { cancel(); <-writer.done }()
	awaitWatchTestSignal(t, writer.started, "project writer start")
	var walks atomic.Int32
	queued := startWatchMutationWorker(ctx, fence, func(ctx context.Context) {
		runStartupQueue(ctx, []*workspaceProjectRuntime{r}, time.Hour, 0,
			func(*workspaceProjectRuntime) indexer.StartupPlan {
				return indexer.StartupPlan{Kind: indexer.StartupBuild}
			},
			func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error { walks.Add(1); return nil })
	})
	defer func() { cancel(); <-queued.done }()
	awaitWatchTestSignal(t, queued.started, "queue start")
	source.events <- watcher.FileEvent{Type: watcher.EventCreate, Path: "main.go"}
	if path := awaitWatchTestValue(t, st.saved, "live file indexed during grace"); path != "main.go" {
		t.Fatalf("path=%s", path)
	}
	if walks.Load() != 0 {
		t.Fatal("walk started during grace")
	}
	// Await the writer, not a timer, before reading its final symbol state.
	done := make(chan error, 1)
	go func() {
		done <- r.applyReconcile(ctx, func() error {
			if !r.symbolStore.IsFileIndexed("main.go") {
				return errors.New("live symbols missing")
			}
			return nil
		})
	}()
	if err := awaitWatchTestValue(t, done, "live symbols saved"); err != nil {
		t.Fatal(err)
	}
}

func TestReconciliationYieldsToLiveEvents(t *testing.T) {
	r, st, source := reconcileRuntimeFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	source.events <- watcher.FileEvent{Type: watcher.EventCreate, Path: "main.go"}
	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	defer func() { cancel(); <-writer.done }()
	done := make(chan error, 1)
	go func() {
		done <- r.applyReconcile(ctx, func() error {
			doc, err := st.GetDocument(ctx, "main.go")
			if err != nil {
				return err
			}
			if doc == nil {
				return errors.New("walk ran before queued live event")
			}
			return nil
		})
	}()
	if err := awaitWatchTestValue(t, done, "priority operation"); err != nil {
		t.Fatal(err)
	}
}

func TestReconciliationPacedSequentialWalks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	projects := []*workspaceProjectRuntime{
		{project: config.ProjectEntry{Name: "one"}},
		{project: config.ProjectEntry{Name: "two"}},
		{project: config.ProjectEntry{Name: "three"}},
	}
	var active atomic.Int32
	starts := make(chan string, 3)
	releases := make(chan struct{})
	done := make(chan struct{})
	const pace = 2 * time.Millisecond
	var lastEnd time.Time
	var completed atomic.Int32
	go func() {
		defer close(done)
		runStartupQueue(ctx, projects, 0, pace,
			func(*workspaceProjectRuntime) indexer.StartupPlan {
				return indexer.StartupPlan{Kind: indexer.StartupBuild}
			},
			func(ctx context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
				if active.Add(1) != 1 {
					t.Error("walks overlap")
				}
				defer active.Add(-1)
				if !lastEnd.IsZero() && time.Since(lastEnd) < pace {
					t.Error("walks were not paced")
				}
				starts <- r.project.Name
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-releases:
				}
				completed.Add(1)
				lastEnd = time.Now()
				return nil
			})
	}()
	for _, want := range []string{"one", "two", "three"} {
		if got := awaitWatchTestValue(t, starts, "next walk"); got != want {
			t.Fatalf("walk=%s want %s", got, want)
		}
		if active.Load() != 1 {
			t.Fatal("no active walk")
		}
		releases <- struct{}{}
	}
	awaitWatchTestSignal(t, done, "all walks complete")
	if completed.Load() != 3 {
		t.Fatalf("walks=%d", completed.Load())
	}
}

func TestReconciliationDelayAndPaceConfig(t *testing.T) {
	for _, value := range []string{"", "bad", "-1s", "0", "12ms"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("GREPAI_STARTUP_RECONCILE_DELAY", value)
			expected := 15 * time.Second
			if value == "0" {
				expected = 0
			}
			if value == "12ms" {
				expected = 12 * time.Millisecond
			}
			if got := reconcileDuration("GREPAI_STARTUP_RECONCILE_DELAY", 15*time.Second); got != expected {
				t.Fatalf("delay=%s want %s", got, expected)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitReconcile(ctx, time.Hour) {
		t.Fatal("canceled grace did not stop")
	}
}

// prebuildWorkspaceProject runs the explicit build of one project the way
// `watch --workspace --rescan` does, then stops everything. What it leaves on
// disk is what a later start without a rescan has to work from.
func prebuildWorkspaceProject(t *testing.T, ws *config.Workspace, project config.ProjectEntry, shared store.VectorStore) {
	t.Helper()
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	ctx, cancel := context.WithCancel(context.Background())
	r, w, err := initializeWorkspaceRuntimeMode(ctx, ws, project, &noOpEmbedder{}, shared, backend, true, true)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	result := make(chan error, 1)
	go func() { result <- reconcileWorkspaceProject(ctx, r) }()
	buildErr := awaitWatchTestValue(t, result, "explicit build")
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
}

// forbidGitOnPath puts a git that records every call first on PATH.
func forbidGitOnPath(t *testing.T) func() string {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\necho \"$@\" >> '"+logPath+"'\nexit 1\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	return func() string {
		raw, err := os.ReadFile(logPath)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return string(raw)
	}
}

// A workspace start leaves a project nobody built alone: no index writes, no
// files created in it, no watcher, and no git.
func TestWorkspaceStartLeavesUnbuiltProjectDormant(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	gitCalls := forbidGitOnPath(t)
	shared := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
	r, w, err := initializeWorkspaceRuntime(context.Background(), &config.Workspace{Name: "test"}, config.ProjectEntry{Name: "project", Path: root}, &noOpEmbedder{}, shared, backend, true)
	var dormant *projectDormantError
	if !errors.As(err, &dormant) || r != nil || w != nil {
		t.Fatalf("unbuilt project got a runtime: r=%v w=%v err=%v", r, w, err)
	}
	if dormant.coverage.State != indexer.CoverageUnbuilt {
		t.Fatalf("coverage = %+v", dormant.coverage)
	}
	if _, err := os.Stat(filepath.Join(root, ".grepai")); !os.IsNotExist(err) {
		t.Fatalf("start created files in an unbuilt project: %v", err)
	}
	if docs, err := shared.VectorStore.ListDocuments(context.Background()); err != nil || len(docs) != 0 {
		t.Fatalf("start indexed an unbuilt project: %v %v", docs, err)
	}
	if shared.lists != 0 || gitCalls() != "" {
		t.Fatalf("start listed the store %d time(s), git calls: %q", shared.lists, gitCalls())
	}
}

// The explicit build indexes; the next start (no rescan) registers the saved
// directories and rules, lists nothing, runs no git, reads no source file,
// and says the index is stale instead of fresh. Live changes still index.
func TestWorkspaceRestartAfterExplicitBuildScansNothing(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "pkg"), 0755); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"main.go": "package main\nfunc main() {}\n", "pkg/a.go": "package pkg\nfunc A() {}\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	ws := &config.Workspace{Name: "test"}
	project := config.ProjectEntry{Name: "project", Path: root}
	counted := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
	shared := &reconcileObservedStore{VectorStore: counted, saved: make(chan string, 8)}
	prebuildWorkspaceProject(t, ws, project, shared)
	if c, err := indexer.ReadCoverage(root); err != nil || c.State != indexer.CoverageComplete {
		t.Fatalf("explicit build coverage = %+v, %v", c, err)
	}
	builtDoc, err := shared.GetDocument(context.Background(), "test/project/main.go")
	if err != nil || builtDoc == nil {
		t.Fatalf("explicit build did not index main.go: %v %v", builtDoc, err)
	}

	// While no watcher runs: one file edited, one deleted, one created.
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc main() { println(1) }\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "pkg", "a.go")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "unseen.go"), []byte("package main\n"), 0644); err != nil {
		t.Fatal(err)
	}
	counted.lists = 0
	for len(shared.saved) > 0 {
		<-shared.saved
	}
	gitCalls := forbidGitOnPath(t)
	buf := captureLog(t)

	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, w, err := initializeWorkspaceRuntime(ctx, ws, project, &noOpEmbedder{}, shared, backend, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	defer func() { cancel(); <-writer.done }()
	awaitWatchTestSignal(t, writer.started, "project writer start")
	ran := 0
	runStartupQueue(ctx, []*workspaceProjectRuntime{r}, 0, 0,
		func(r *workspaceProjectRuntime) indexer.StartupPlan { return r.idx.PlanStartup(r.rebuild) },
		func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error { ran++; return nil })

	if ran != 0 || counted.lists != 0 || gitCalls() != "" {
		t.Fatalf("restart did work: ran=%d store listings=%d git=%q", ran, counted.lists, gitCalls())
	}
	after, err := shared.GetDocument(ctx, "test/project/main.go")
	if err != nil || after == nil || after.Hash != builtDoc.Hash {
		t.Fatalf("restart re-read a source file nothing named: %v %v", after, err)
	}
	if doc, err := shared.GetDocument(ctx, "test/project/pkg/a.go"); err != nil || doc == nil {
		t.Fatalf("restart noticed a deletion, so it looked at the tree: %v %v", doc, err)
	}
	c := r.idx.Coverage()
	if c.State != indexer.CoverageStale || !c.HasGap(indexer.GapUnobservedWindow) {
		t.Fatalf("restart did not disclose the unobserved window: %+v", c)
	}
	if strings.Contains(buf.String(), "Initial scan complete") || strings.Contains(buf.String(), "reconciliation queued") {
		t.Fatalf("restart reported a scan:\n%s", buf.String())
	}

	// A live change in a saved directory is still indexed.
	if err := os.WriteFile(filepath.Join(root, "pkg", "b.go"), []byte("package pkg\nfunc B() {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if path := awaitWatchTestValue(t, shared.saved, "live change indexed after restart"); path != "test/project/pkg/b.go" {
		t.Fatalf("indexed %s", path)
	}
}

type reconcileCountingStore struct {
	store.VectorStore
	lists   int
	listErr error
}

func (s *reconcileCountingStore) ListDocuments(ctx context.Context) ([]string, error) {
	s.lists++
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.VectorStore.ListDocuments(ctx)
}

func gitReconcileRuntime(t *testing.T, name string, shared store.VectorStore) *workspaceProjectRuntime {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	r, _, _ := reconcileRuntimeFixture(t)
	r.project.Name = name
	root := r.project.Path
	for file, text := range map[string]string{".gitignore": ".grepai/\n", "other.go": "package main\nfunc other() {}\n"} {
		if err := os.WriteFile(filepath.Join(root, file), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{{"init"}, {"add", "."}, {"-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "commit", "-m", "first"}} {
		cmd := exec.Command("git", append([]string{"-C", root}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, output)
		}
	}
	ignore, err := indexer.NewIgnoreMatcher(root, r.cfg.Ignore, "")
	if err != nil {
		t.Fatal(err)
	}
	r.scanner = indexer.NewScanner(root, ignore)
	r.vectorStore = &projectPrefixStore{store: shared, workspaceName: "test", projectName: name, projectPath: root}
	r.idx = indexer.NewIndexer(root, r.vectorStore, &noOpEmbedder{}, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	// The explicit build, without the writer goroutine.
	ctx := context.Background()
	if err := os.MkdirAll(config.GetConfigDir(root), 0755); err != nil {
		t.Fatal(err)
	}
	stats, err := r.idx.Reconcile(ctx, func(run func() error) error { return run() }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.idx.WriteScanSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.idx.MarkBuilt(stats.FilesFailed); err != nil {
		t.Fatal(err)
	}
	return r
}

// The startup plan is made from saved state. It never reads the shared
// collection, whatever state the store is in: an emptied store is not
// detected, and the record says membership is unverified.
func TestStartupPlanNeverListsSharedStore(t *testing.T) {
	for _, mode := range []string{"unchanged", "partial", "empty", "error"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			st := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
			one := gitReconcileRuntime(t, "one", st)
			two := gitReconcileRuntime(t, "two", st)
			switch mode {
			case "partial":
				if err := st.DeleteDocument(ctx, "test/two/main.go"); err != nil {
					t.Fatal(err)
				}
			case "empty":
				docs, err := st.VectorStore.ListDocuments(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, doc := range docs {
					if err := st.DeleteDocument(ctx, doc); err != nil {
						t.Fatal(err)
					}
				}
			case "error":
				st.listErr = errors.New("store down")
			}
			st.lists = 0
			for _, r := range []*workspaceProjectRuntime{one, two} {
				if plan := r.idx.PlanStartup(false); plan.Kind != indexer.StartupNone {
					t.Fatalf("[%s] plan = %+v", r.project.Name, plan)
				}
				if c := r.idx.Coverage(); c.StoreMembership != "unverified" {
					t.Fatalf("[%s] coverage claims store membership: %+v", r.project.Name, c)
				}
			}
			if st.lists != 0 {
				t.Fatalf("shared document reads=%d want 0", st.lists)
			}
		})
	}
}

func TestReconciliationFailedWalkKeepsQueueMoving(t *testing.T) {
	var calls int
	runStartupQueue(context.Background(), []*workspaceProjectRuntime{{}, {}}, 0, 0,
		func(*workspaceProjectRuntime) indexer.StartupPlan {
			return indexer.StartupPlan{Kind: indexer.StartupBuild}
		},
		func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error {
			calls++
			return errors.New("store down")
		})
	if calls != 2 {
		t.Fatalf("walks=%d", calls)
	}
}

// A store from a release that did not record extractor versions makes the
// first reconcile re-extract every unchanged file. That backfill must not
// rewrite symbols.gob, and a reconcile with nothing to do must write nothing.
func TestReconcileVersionBackfillDoesNotRewriteSymbolIndex(t *testing.T) {
	r, _, _ := reconcileRuntimeFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := r.project.Path
	symbolPath := config.GetSymbolIndexPath(root)

	file, err := r.scanner.ScanFile("main.go")
	if err != nil || file == nil {
		t.Fatalf("scan: %v", err)
	}
	symbols, refs, err := extractSymbolsWithFramework(ctx, r.extractor, file.Path, file.Content, r.processor)
	if err != nil {
		t.Fatal(err)
	}
	legacy := trace.NewGOBSymbolStore(symbolPath)
	if err := legacy.SaveFileWithContentHash(ctx, file.Path, file.Hash, symbols, refs); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.symbolStore.Load(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(symbolPath)
	if err != nil {
		t.Fatal(err)
	}

	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	defer func() { cancel(); <-writer.done }()
	reconcile := func(step string) {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- reconcileWorkspaceProject(ctx, r) }()
		if err := awaitWatchTestValue(t, result, step); err != nil {
			t.Fatal(err)
		}
	}
	reconcile("backfill reconcile")
	if v, ok := r.symbolStore.GetFileExtractorVersion("main.go"); !ok || v != r.extractor.Version() {
		t.Fatalf("version not backfilled: %q %v", v, ok)
	}
	after, err := os.Stat(symbolPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
		t.Fatal("version backfill rewrote symbols.gob")
	}

	logPath := symbolPath + ".log"
	logBefore, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("backfill was not persisted to the log: %v", err)
	}
	reconcile("idle reconcile")
	after, err = os.Stat(symbolPath)
	if err != nil {
		t.Fatal(err)
	}
	logAfter, err := os.Stat(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) ||
		logAfter.Size() != logBefore.Size() || !logAfter.ModTime().Equal(logBefore.ModTime()) {
		t.Fatal("reconcile of an unchanged project wrote the symbol index")
	}

	reloaded := trace.NewGOBSymbolStore(symbolPath)
	if err := reloaded.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if v, ok := reloaded.GetFileExtractorVersion("main.go"); !ok || v != r.extractor.Version() {
		t.Fatalf("backfilled version lost on reload: %q %v", v, ok)
	}
}

type poisonFileEmbedder struct{ noOpEmbedder }

func (e *poisonFileEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	for _, text := range texts {
		if strings.Contains(text, "POISON") {
			return nil, errors.New("input length exceeds the context length")
		}
	}
	return e.noOpEmbedder.EmbedBatch(ctx, texts)
}

// An explicit build that could not embed a file still completes, and the
// record names the failure instead of reporting a complete index.
func TestExplicitBuildWithFailedFileDisclosesIt(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	r := gitReconcileRuntime(t, "project", shared)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if c := r.idx.Coverage(); c.State != indexer.CoverageComplete {
		t.Fatalf("fixture coverage = %+v", c)
	}
	root := r.project.Path
	if err := os.WriteFile(filepath.Join(root, "bad.go"), []byte("package main\n// POISON\n"), 0644); err != nil {
		t.Fatal(err)
	}
	r.idx = indexer.NewIndexer(root, r.vectorStore, &poisonFileEmbedder{}, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	writer := startWorkspaceProjectWriter(ctx, newWatchMutationFence(), r)
	defer func() { cancel(); <-writer.done }()
	result := make(chan error, 1)
	go func() { result <- reconcileWorkspaceProject(ctx, r) }()
	if err := awaitWatchTestValue(t, result, "build with failed file"); err != nil {
		t.Fatalf("one unembeddable file failed the project walk: %v", err)
	}
	c := r.idx.Coverage()
	if !c.Built || c.State != indexer.CoverageStale || !c.HasGap(indexer.GapBuildIncomplete) {
		t.Fatalf("failed file not disclosed: %+v", c)
	}
}
