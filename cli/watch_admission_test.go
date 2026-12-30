package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/internal/fileutil"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/watcher"
)

const admissionTestDeadline = 20 * time.Second

// gateEmbedder is a synthetic embedder whose calls wait at a gate, like a
// slow model. No model or network is involved.
type gateEmbedder struct {
	stubEmbedder
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	finished int
}

func newGateEmbedder(dim int) *gateEmbedder {
	return &gateEmbedder{stubEmbedder: stubEmbedder{dim: dim}, entered: make(chan struct{}, 4096), release: make(chan struct{})}
}

func (g *gateEmbedder) open() { g.once.Do(func() { close(g.release) }) }

func (g *gateEmbedder) wait(ctx context.Context) error {
	g.entered <- struct{}{}
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gateEmbedder) done() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.finished
}

func (g *gateEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	g.mu.Lock()
	g.finished++
	g.mu.Unlock()
	return g.stubEmbedder.Embed(ctx, text)
}

func (g *gateEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	g.mu.Lock()
	g.finished++
	g.mu.Unlock()
	return g.stubEmbedder.EmbedBatch(ctx, texts)
}

// savedPendingPaths is the crash view of the journal: what a new process
// would read from the file right now.
func savedPendingPaths(t *testing.T, root string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(config.GetConfigDir(root), "pending-paths"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(raw), "\n") {
		if p, err := strconv.Unquote(strings.TrimSpace(line)); err == nil && p != "" {
			seen[p] = true
		}
	}
	paths := make([]string, 0, len(seen))
	for p := range seen {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}

func awaitSavedPending(t *testing.T, root string, want []string) {
	t.Helper()
	sort.Strings(want)
	deadline := time.Now().Add(admissionTestDeadline)
	for {
		got := savedPendingPaths(t, root)
		missing := 0
		for _, p := range want {
			if i := sort.SearchStrings(got, p); i == len(got) || got[i] != p {
				missing++
			}
		}
		if missing == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("journal file names %d path(s); %d of %d accepted paths are missing", len(got), missing, len(want))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// liveSession is one running folder watch.
type liveSession struct {
	cancel  context.CancelFunc
	ready   chan struct{}
	result  chan error
	handled chan string
}

func startLiveSession(t *testing.T, root string, emb embedder.Embedder) *liveSession {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &liveSession{cancel: cancel, ready: make(chan struct{}), result: make(chan error, 1), handled: make(chan string, 4096)}
	var current string
	onActivity := func(op, path string) {
		if op != "steady" {
			current = path
			return
		}
		s.handled <- current
	}
	go func() {
		s.result <- watchProjectWithEventObserver(ctx, root, emb, true, func() { close(s.ready) }, nil, nil, nil, nil, onActivity, nil, nil)
	}()
	t.Cleanup(cancel)
	return s
}

func (s *liveSession) awaitReady(t *testing.T) {
	t.Helper()
	select {
	case <-s.ready:
	case err := <-s.result:
		t.Fatalf("watch session ended before it was ready: %v", err)
	case <-time.After(admissionTestDeadline):
		t.Fatal("watch session never became ready")
	}
}

func (s *liveSession) awaitHandled(t *testing.T, path string) {
	t.Helper()
	deadline := time.After(admissionTestDeadline)
	for {
		select {
		case got := <-s.handled:
			if got == path {
				return
			}
		case <-deadline:
			t.Fatalf("writer never finished %s", path)
		}
	}
}

func (s *liveSession) stop(t *testing.T) {
	t.Helper()
	s.cancel()
	select {
	case err := <-s.result:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("watch session error: %v", err)
		}
	case <-time.After(admissionTestDeadline):
		t.Fatal("watch session did not stop")
	}
}

func awaitGate(t *testing.T, g *gateEmbedder, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(admissionTestDeadline):
		t.Fatalf("writer never reached the embedder for %s", what)
	}
}

func buildSingleProject(t *testing.T, root string, dim int) {
	t.Helper()
	previous := watchRescan
	watchRescan = true
	defer func() { watchRescan = previous }()
	runSingleProjectWatch(t, root, dim)
}

func writeSource(t *testing.T, root, rel, text string) {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0644); err != nil {
		t.Fatal(err)
	}
}

// F-875. A burst larger than the event queue arrives while the one writer is
// stuck on its first file. Every accepted path must already be in the journal
// file, so stopping there (or dying there) loses none of them, and the next
// start repairs exactly those paths: no walk, no git, no other file read.
// Deletes and atomic replacements are part of the burst.
func TestBacklogBehindBusyWriterSurvivesRestart(t *testing.T) {
	root, dim := singleProjectFixture(t)
	const modified, replaced, deleted = 110, 6, 6
	name := func(kind string, i int) string { return filepath.Join("pkg", fmt.Sprintf("%s%03d.go", kind, i)) }
	body := func(rel string, rev int) string {
		return fmt.Sprintf("package pkg\n// %s\nfunc Rev%d() {}\n", filepath.ToSlash(rel), rev)
	}
	var changed, removed []string
	for i := 0; i < modified; i++ {
		changed = append(changed, name("m", i))
	}
	for i := 0; i < replaced; i++ {
		changed = append(changed, name("r", i))
	}
	for i := 0; i < deleted; i++ {
		removed = append(removed, name("d", i))
	}
	for _, rel := range append(append([]string{}, changed...), removed...) {
		writeSource(t, root, rel, body(rel, 1))
	}
	buildSingleProject(t, root, dim)
	before := make(map[string]string)
	for _, rel := range append(append([]string{"main.go"}, changed...), removed...) {
		doc := gobDocument(t, root, rel)
		if doc == nil {
			t.Fatalf("explicit build did not index %s", rel)
		}
		before[rel] = doc.Hash
	}

	gate := newGateEmbedder(dim)
	live := startLiveSession(t, root, gate)
	live.awaitReady(t)
	for i := 0; i < modified; i++ {
		writeSource(t, root, name("m", i), body(name("m", i), 2))
	}
	for i := 0; i < replaced; i++ {
		// Atomic save: a hidden temp file renamed over the target.
		rel := name("r", i)
		tmp := filepath.Join(root, "pkg", fmt.Sprintf(".r%03d.tmp", i))
		if err := os.WriteFile(tmp, []byte(body(rel, 2)), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, filepath.Join(root, rel)); err != nil {
			t.Fatal(err)
		}
	}
	for _, rel := range removed {
		if err := os.Remove(filepath.Join(root, rel)); err != nil {
			t.Fatal(err)
		}
	}
	named := append(append([]string{}, changed...), removed...)
	awaitSavedPending(t, root, named)
	awaitGate(t, gate, "blocked live backlog")
	plain := externalAdmissionStatus(t, root, "--no-ui")
	if !strings.Contains(plain, "Coverage: stale\n") || !strings.Contains(plain, fmt.Sprintf("Coverage pending changes: %d\n", len(named))) {
		t.Fatalf("external status hid durable backlog:\n%s", plain)
	}
	var external indexer.Coverage
	if err := json.NewDecoder(strings.NewReader(externalAdmissionStatus(t, root, "--coverage-json"))).Decode(&external); err != nil {
		t.Fatal(err)
	}
	if external.Pending != len(named) || external.State != indexer.CoverageStale {
		t.Fatalf("external JSON hid backlog: %+v", external)
	}
	if done := gate.done(); done != 0 {
		t.Fatalf("%d file(s) finished indexing; the journal must be complete before the first one", done)
	}
	if c := len(named); c <= 100 {
		t.Fatalf("burst of %d does not exceed the event queue", c)
	}

	// Stopped with the whole backlog unprocessed.
	live.stop(t)
	if got := savedPendingPaths(t, root); len(got) < len(named) {
		t.Fatalf("stop dropped journaled paths: %d of %d left", len(got), len(named))
	}
	// A change no event named must not be picked up by the restart.
	writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")

	gitCalls := forbidGitOnPath(t)
	buf := captureLog(t)
	runSingleProjectWatch(t, root, dim)
	for _, rel := range changed {
		if doc := gobDocument(t, root, rel); doc == nil || doc.Hash == before[rel] {
			t.Fatalf("%s was not repaired after restart: %+v", rel, doc)
		}
	}
	for _, rel := range removed {
		if doc := gobDocument(t, root, rel); doc != nil {
			t.Fatalf("deleted %s is still indexed after restart", rel)
		}
	}
	if doc := gobDocument(t, root, "main.go"); doc == nil || doc.Hash != before["main.go"] {
		t.Fatalf("restart read a file no saved fact named: %+v", doc)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("repaired paths stayed journaled: %v", got)
	}
	if c, err := indexer.ReadCoverage(root); err != nil || c.Pending != 0 {
		t.Fatalf("restart coverage = %+v, %v", c, err)
	}
	logged := buf.String()
	if strings.Contains(logged, "Performing initial scan") || strings.Contains(logged, "Initial scan complete") || gitCalls() != "" {
		t.Fatalf("restart scanned: git=%q\n%s", gitCalls(), logged)
	}
	if want := fmt.Sprintf("Replayed %d saved change(s); 0 still pending", len(named)); !strings.Contains(logged, want) {
		t.Fatalf("restart did not replay exactly the named paths, want %q in:\n%s", want, logged)
	}
	if err := json.NewDecoder(strings.NewReader(externalAdmissionStatus(t, root, "--coverage-json"))).Decode(&external); err != nil {
		t.Fatal(err)
	}
	if external.Pending != 0 || external.State != indexer.CoverageStale || !external.HasGap(indexer.GapUnobservedWindow) {
		t.Fatalf("external restart coverage lost its gap or kept backlog: %+v", external)
	}
}

// A folder watcher registers before it replays its journal, so a file edited
// during a long replay is journaled at once and indexed after it.
func TestEditDuringFolderReplayIsCaptured(t *testing.T) {
	root, dim := singleProjectFixture(t)
	buildSingleProject(t, root, dim)
	mainBefore := gobDocument(t, root, "main.go")
	writeSource(t, root, "other.go", "package main\nfunc other() { println(2) }\n")
	if err := os.WriteFile(filepath.Join(config.GetConfigDir(root), "pending-paths"), []byte("\"other.go\"\n"), 0644); err != nil {
		t.Fatal(err)
	}

	gate := newGateEmbedder(dim)
	live := startLiveSession(t, root, gate)
	awaitGate(t, gate, "the replayed other.go")
	select {
	case <-live.ready:
		t.Fatal("session reported ready before its replay finished")
	default:
	}
	// The watcher already runs under the project's writer lock. The live
	// marker is published only with readiness, as before this change.
	if lock, err := fileutil.AcquireProjectWriterLock(root); err == nil {
		_ = lock.Close()
		t.Fatal("watcher registered and replaying without the project writer lock")
	}
	if active, err := fileutil.LiveWatchActive(root); err != nil || active {
		t.Fatalf("live watch published during replay: active=%v err=%v", active, err)
	}
	writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	awaitSavedPending(t, root, []string{"main.go", "other.go"})

	gate.open()
	live.awaitReady(t)
	if active, err := fileutil.LiveWatchActive(root); err != nil || !active {
		t.Fatalf("ready session has no live watch marker: active=%v err=%v", active, err)
	}
	live.awaitHandled(t, "main.go")
	live.stop(t)
	if doc := gobDocument(t, root, "main.go"); doc == nil || doc.Hash == mainBefore.Hash {
		t.Fatalf("edit made during replay was not indexed: %+v", doc)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("indexed paths stayed journaled: %v", got)
	}
}

// editingEmbedder plays the watcher accepting a new event on the file the
// writer is embedding right now.
type editingEmbedder struct {
	noOpEmbedder
	during func()
}

func (e *editingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if e.during != nil {
		during := e.during
		e.during = nil
		during()
	}
	return e.noOpEmbedder.EmbedBatch(ctx, texts)
}

func (e *editingEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if e.during != nil {
		during := e.during
		e.during = nil
		during()
	}
	return e.noOpEmbedder.Embed(ctx, text)
}

// The same path is edited again while the writer indexes it. The older
// completion and the snapshot save after it must leave the path journaled;
// a restart then repairs it to the newest content.
func TestEditDuringIndexingStaysJournaledUntilItsOwnCompletion(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	r := gitReconcileRuntime(t, "project", shared)
	ctx := context.Background()
	root := r.project.Path
	emb := &editingEmbedder{}
	r.idx = indexer.NewIndexer(root, r.vectorStore, emb, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	admit := liveEventAdmission(r.idx)
	var lastWrite time.Time
	handle := func(event watcher.FileEvent) {
		t.Helper()
		if err := handleFileEvent(ctx, r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, event, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	first := watcher.FileEvent{Type: watcher.EventModify, Path: "main.go"}
	writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	if err := admit([]watcher.FileEvent{first}); err != nil {
		t.Fatal(err)
	}
	emb.during = func() {
		writeSource(t, root, "main.go", "package main\nfunc main() { println(2) }\n")
		if err := admit([]watcher.FileEvent{first}); err != nil {
			t.Fatal(err)
		}
	}
	handle(first)
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	stale, err := r.vectorStore.GetDocument(ctx, "main.go")
	if err != nil || stale == nil {
		t.Fatalf("first edit not indexed: %v %v", stale, err)
	}
	if got := savedPendingPaths(t, root); !reflect.DeepEqual(got, []string{"main.go"}) {
		t.Fatalf("newer event was cleared by the older completion: journal=%v", got)
	}
	if c := r.idx.Coverage(); c.Pending != 1 {
		t.Fatalf("waiting change not disclosed: %+v", c)
	}

	// The process dies here. A new indexer replays the journal.
	restarted := indexer.NewIndexer(root, r.vectorStore, &noOpEmbedder{}, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	plan := restarted.PlanStartup(false)
	if plan.Kind != indexer.StartupPaths || !reflect.DeepEqual(plan.Paths, []string{"main.go"}) {
		t.Fatalf("restart plan = %+v", plan)
	}
	r.idx = restarted
	handle(first)
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	if doc, err := r.vectorStore.GetDocument(ctx, "main.go"); err != nil || doc == nil || doc.Hash == stale.Hash {
		t.Fatalf("newest content not indexed after restart: %v %v", doc, err)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("completed path stayed journaled: %v", got)
	}
}

// A removed folder journals the indexed files under it, never the folder.
// Rule-file and new-folder events journal nothing. The restart then drops
// exactly those files.
func TestRemovedFolderAdmissionNamesItsIndexedFiles(t *testing.T) {
	root, dim := singleProjectFixture(t)
	writeSource(t, root, filepath.Join("pkg", "a.go"), "package pkg\nfunc A() {}\n")
	writeSource(t, root, filepath.Join("pkg", "sub", "b.go"), "package sub\nfunc B() {}\n")
	buildSingleProject(t, root, dim)

	cfg, err := config.Load(root)
	if err != nil {
		t.Fatal(err)
	}
	ignore, err := indexer.NewIgnoreMatcher(root, cfg.Ignore, "")
	if err != nil {
		t.Fatal(err)
	}
	idx := indexer.NewIndexer(root, store.NewGOBStore(config.GetIndexPath(root)), &stubEmbedder{dim: dim}, indexer.NewChunker(512, 50), indexer.NewScanner(root, ignore), time.Time{})
	if err := os.RemoveAll(filepath.Join(root, "pkg")); err != nil {
		t.Fatal(err)
	}
	err = liveEventAdmission(idx)([]watcher.FileEvent{
		{Type: watcher.EventDirRemoved, Path: "pkg"},
		{Type: watcher.EventRules, Path: ".gitignore"},
		{Type: watcher.EventDirUnobserved, Path: "fresh"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{filepath.Join("pkg", "a.go"), filepath.Join("pkg", "sub", "b.go")}
	if got := savedPendingPaths(t, root); !reflect.DeepEqual(got, want) {
		t.Fatalf("journal = %v, want %v", got, want)
	}

	runSingleProjectWatch(t, root, dim)
	for _, rel := range want {
		if doc := gobDocument(t, root, rel); doc != nil {
			t.Fatalf("%s is still indexed after restart", rel)
		}
	}
	if doc := gobDocument(t, root, "main.go"); doc == nil {
		t.Fatal("restart dropped a file outside the removed folder")
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("settled paths stayed journaled: %v", got)
	}
}

// A journal write that fails is disclosed in the coverage record and the
// event goes on to the writer. When even the record cannot be saved the
// error is returned, which stops the watcher.
func TestJournalFailureIsDisclosedOrReturned(t *testing.T) {
	event := []watcher.FileEvent{{Type: watcher.EventModify, Path: "main.go"}}
	t.Run("disclosed", func(t *testing.T) {
		r := gitReconcileRuntime(t, "project", store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob")))
		root := r.project.Path
		// A folder where the journal file belongs makes every append fail.
		if err := os.Mkdir(filepath.Join(config.GetConfigDir(root), "pending-paths"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := liveEventAdmission(r.idx)(event); err != nil {
			t.Fatalf("disclosed failure must not stop the watcher: %v", err)
		}
		if _, err := indexer.ReadCoverage(root); err == nil {
			t.Fatal("external coverage hid the unreadable journal")
		}
		// The admission failure must still have durably saved its gap,
		// even though external status cannot count this broken journal.
		raw, err := os.ReadFile(indexer.CoveragePath(root))
		if err != nil {
			t.Fatal(err)
		}
		var c indexer.Coverage
		if err := json.Unmarshal(raw, &c); err != nil || !c.HasGap(indexer.GapUnobservedWindow) || c.State != indexer.CoverageStale {
			t.Fatalf("journal failure not disclosed in saved record: %+v %v", c, err)
		}
		// The writer still applies the change.
		writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
		before, _ := r.vectorStore.GetDocument(context.Background(), "main.go")
		var lastWrite time.Time
		if err := handleFileEvent(context.Background(), r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, event[0], nil, nil); err != nil {
			t.Fatal(err)
		}
		if doc, err := r.vectorStore.GetDocument(context.Background(), "main.go"); err != nil || doc == nil || before == nil || doc.Hash == before.Hash {
			t.Fatalf("unjournaled change was not indexed: %v %v", doc, err)
		}
	})
	t.Run("returned", func(t *testing.T) {
		if os.Getuid() == 0 {
			t.Skip("root ignores folder permissions")
		}
		r := gitReconcileRuntime(t, "project", store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob")))
		dir := config.GetConfigDir(r.project.Path)
		if err := os.Chmod(dir, 0555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0755) })
		err := liveEventAdmission(r.idx)(event)
		if err == nil || !errors.Is(err, os.ErrPermission) {
			t.Fatalf("admission error = %v, want the write failure", err)
		}
	})
}

// Workspace mode: the shared backend's watcher journals into the project it
// belongs to, with the project-relative path, before any writer runs.
func TestWorkspaceWatcherJournalsAcceptedPathForItsProject(t *testing.T) {
	root := t.TempDir()
	other := t.TempDir()
	for _, dir := range []string{root, other} {
		writeSource(t, dir, "main.go", "package main\nfunc main() {}\n")
	}
	ws := &config.Workspace{Name: "test"}
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	projects := []config.ProjectEntry{{Name: "one", Path: root}, {Name: "two", Path: other}}
	for _, project := range projects {
		prebuildWorkspaceProject(t, ws, project, shared)
	}
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	for _, project := range projects {
		r, w, err := initializeWorkspaceRuntime(context.Background(), ws, project, &noOpEmbedder{}, shared, backend, true)
		if err != nil {
			t.Fatal(err)
		}
		defer r.symbolStore.Close()
		defer w.Close()
	}
	// No writer runs: the path can only reach the file through admission.
	writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")
	awaitSavedPending(t, root, []string{"main.go"})
	if got := savedPendingPaths(t, other); len(got) != 0 {
		t.Fatalf("change was journaled in another project: %v", got)
	}
}

const (
	crashChildReadyLine = "F875-CHILD-READY"
	crashChildEndedLine = "F875-CHILD-ENDED-ON-ITS-OWN"
)

// The process is killed with its backlog unprocessed: no graceful stop, no
// final save, no deferred cleanup. A new process must find every accepted
// path in the journal file and repair exactly those, without a scan.
// (A kill, not a power cut: the page cache survives, so fsync is not proven.)
func TestBacklogSurvivesAbruptProcessExit(t *testing.T) {
	if root := os.Getenv("GREPAI_TEST_F875_CRASH_ROOT"); root != "" {
		// Child: a live watch whose embedder never answers. It is killed.
		dim, err := strconv.Atoi(os.Getenv("GREPAI_TEST_F875_CRASH_DIM"))
		if err != nil {
			t.Fatal(err)
		}
		err = watchProject(context.Background(), root, newGateEmbedder(dim), true, func() { fmt.Println(crashChildReadyLine) })
		fmt.Println(crashChildEndedLine)
		t.Fatalf("watch session ended instead of being killed: %v", err)
	}

	root, dim := singleProjectFixture(t)
	const modified, deleted = 110, 6
	name := func(kind string, i int) string { return filepath.Join("pkg", fmt.Sprintf("%s%03d.go", kind, i)) }
	body := func(rel string, rev int) string {
		return fmt.Sprintf("package pkg\n// %s\nfunc Rev%d() {}\n", filepath.ToSlash(rel), rev)
	}
	var changed, removed []string
	for i := 0; i < modified; i++ {
		changed = append(changed, name("m", i))
	}
	for i := 0; i < deleted; i++ {
		removed = append(removed, name("d", i))
	}
	named := append(append([]string{}, changed...), removed...)
	for _, rel := range named {
		writeSource(t, root, rel, body(rel, 1))
	}
	buildSingleProject(t, root, dim)
	before := make(map[string]string)
	for _, rel := range append([]string{"main.go"}, named...) {
		doc := gobDocument(t, root, rel)
		if doc == nil {
			t.Fatalf("explicit build did not index %s", rel)
		}
		before[rel] = doc.Hash
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestBacklogSurvivesAbruptProcessExit$")
	cmd.Env = append(os.Environ(), "GREPAI_TEST_F875_CRASH_ROOT="+root, "GREPAI_TEST_F875_CRASH_DIM="+strconv.Itoa(dim))
	var childLog bytes.Buffer
	cmd.Stderr = &childLog
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	killed := false
	t.Cleanup(func() {
		if !killed {
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	ready := make(chan bool, 1)
	// Written by the reader goroutine before it sends on exited.
	endedOnItsOwn := false
	go func() {
		found := false
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), crashChildEndedLine) {
				endedOnItsOwn = true
			}
			if !found && strings.Contains(scanner.Text(), crashChildReadyLine) {
				found = true
				ready <- true
			}
		}
		if !found {
			ready <- false
		}
		exited <- cmd.Wait()
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatalf("child watch ended before it was ready:\n%s", childLog.String())
		}
	case <-time.After(admissionTestDeadline):
		t.Fatal("child watch never became ready")
	}

	for _, rel := range changed {
		writeSource(t, root, rel, body(rel, 2))
	}
	for _, rel := range removed {
		if err := os.Remove(filepath.Join(root, rel)); err != nil {
			t.Fatal(err)
		}
	}
	awaitSavedPending(t, root, named)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	killed = true
	select {
	case err := <-exited:
		// Unix reports the kill as a signal. Windows has no signals: a
		// killed process is a nonzero exit, so the child's own marker line
		// is what tells a kill from a session that ended by itself.
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || endedOnItsOwn || (runtime.GOOS != "windows" && exitErr.Exited()) {
			t.Fatalf("child was not killed (it exited on its own): %v\n%s", err, childLog.String())
		}
	case <-time.After(admissionTestDeadline):
		t.Fatal("killed child did not exit")
	}
	// Nothing was indexed or saved by the dead process.
	for _, rel := range named {
		if doc := gobDocument(t, root, rel); doc == nil || doc.Hash != before[rel] {
			t.Fatalf("killed process changed the saved index for %s: %+v", rel, doc)
		}
	}
	if got := savedPendingPaths(t, root); len(got) != len(named) {
		t.Fatalf("journal after kill names %d path(s), want %d", len(got), len(named))
	}
	// A change no event named must not be picked up by the restart.
	writeSource(t, root, "main.go", "package main\nfunc main() { println(1) }\n")

	gitCalls := forbidGitOnPath(t)
	buf := captureLog(t)
	runSingleProjectWatch(t, root, dim)
	for _, rel := range changed {
		if doc := gobDocument(t, root, rel); doc == nil || doc.Hash == before[rel] {
			t.Fatalf("%s was not repaired after the kill: %+v", rel, doc)
		}
	}
	for _, rel := range removed {
		if doc := gobDocument(t, root, rel); doc != nil {
			t.Fatalf("deleted %s is still indexed after the kill", rel)
		}
	}
	if doc := gobDocument(t, root, "main.go"); doc == nil || doc.Hash != before["main.go"] {
		t.Fatalf("restart read a file no saved fact named: %+v", doc)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("repaired paths stayed journaled: %v", got)
	}
	logged := buf.String()
	if strings.Contains(logged, "Performing initial scan") || strings.Contains(logged, "Initial scan complete") || gitCalls() != "" {
		t.Fatalf("restart scanned: git=%q\n%s", gitCalls(), logged)
	}
	if want := fmt.Sprintf("Replayed %d saved change(s); 0 still pending", len(named)); !strings.Contains(logged, want) {
		t.Fatalf("restart did not replay exactly the named paths, want %q in:\n%s", want, logged)
	}
}

// A folder is moved out while the writer is embedding a file inside it.
// IndexFile drops the file's snapshot entry before it embeds, so the folder
// event cannot find the file there. It must still be journaled again, or the
// older completion clears it and a crash leaves the gone file indexed.
func TestFolderRemovedWhileItsFileIsBeingIndexedKeepsFileJournaled(t *testing.T) {
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	r := gitReconcileRuntime(t, "project", shared)
	ctx := context.Background()
	root := r.project.Path
	emb := &editingEmbedder{}
	r.idx = indexer.NewIndexer(root, r.vectorStore, emb, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	admit := liveEventAdmission(r.idx)
	var lastWrite time.Time
	handle := func(event watcher.FileEvent) {
		t.Helper()
		if err := handleFileEvent(ctx, r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, event, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	rel := filepath.Join("pkg", "a.go")
	fileEvent := watcher.FileEvent{Type: watcher.EventModify, Path: rel}
	writeSource(t, root, rel, "package pkg\nfunc A() {}\n")
	if err := admit([]watcher.FileEvent{fileEvent}); err != nil {
		t.Fatal(err)
	}
	handle(fileEvent)
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("setup left the journal: %v", got)
	}

	writeSource(t, root, rel, "package pkg\nfunc A() { println(1) }\n")
	if err := admit([]watcher.FileEvent{fileEvent}); err != nil {
		t.Fatal(err)
	}
	folderEvent := watcher.FileEvent{Type: watcher.EventDirRemoved, Path: "pkg"}
	emb.during = func() {
		if err := os.Rename(filepath.Join(root, "pkg"), filepath.Join(t.TempDir(), "moved")); err != nil {
			t.Fatal(err)
		}
		if err := admit([]watcher.FileEvent{folderEvent}); err != nil {
			t.Fatal(err)
		}
	}
	handle(fileEvent)
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	// The folder event still waits for the writer. The process dies here.
	if got := savedPendingPaths(t, root); !reflect.DeepEqual(got, []string{rel}) {
		t.Fatalf("file in the removed folder was cleared by its older completion: journal=%v", got)
	}

	restarted := indexer.NewIndexer(root, r.vectorStore, &noOpEmbedder{}, indexer.NewChunker(512, 50), r.scanner, time.Time{})
	plan := restarted.PlanStartup(false)
	if plan.Kind != indexer.StartupPaths || !reflect.DeepEqual(plan.Paths, []string{rel}) {
		t.Fatalf("restart plan = %+v", plan)
	}
	r.idx = restarted
	handle(watcher.FileEvent{Type: watcher.EventDelete, Path: rel})
	if err := r.idx.PersistScanSnapshot(ctx, true); err != nil {
		t.Fatal(err)
	}
	if doc, err := r.vectorStore.GetDocument(ctx, rel); err != nil || doc != nil {
		t.Fatalf("file of the removed folder is still indexed: %v %v", doc, err)
	}
	if got := savedPendingPaths(t, root); len(got) != 0 {
		t.Fatalf("settled path stayed journaled: %v", got)
	}
}
