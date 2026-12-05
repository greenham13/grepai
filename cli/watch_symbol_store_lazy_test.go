package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
	"github.com/yoanbernabeu/grepai/watcher"
)

func residentSymbolStores(runtimes map[string]*workspaceProjectRuntime) []string {
	var names []string
	for _, r := range runtimes {
		if r.symbolStore.Resident() {
			names = append(names, r.project.Name)
		}
	}
	return names
}

// A workspace watcher over many projects keeps no project's symbol index in
// memory until something needs it, loads only that project's, and drops it
// again once it is persisted and idle.
func TestWorkspaceWatcherHoldsSymbolIndexesOnlyWhileInUse(t *testing.T) {
	const projects = 6
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	ws := &config.Workspace{Name: "test"}
	runtimes := make(map[string]*workspaceProjectRuntime, projects)
	byName := make(map[string]*workspaceProjectRuntime, projects)
	for i := range projects {
		root := t.TempDir()
		name := fmt.Sprintf("p%d", i)
		if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc Old() {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "README.md"), []byte("# readme\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		// An existing index from an earlier run.
		prior := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
		if err := prior.SaveFile(ctx, "main.go", []trace.Symbol{{Name: "Old", File: "main.go", Line: 2}}, nil); err != nil {
			t.Fatal(err)
		}
		if err := prior.Persist(ctx); err != nil {
			t.Fatal(err)
		}
		r, w, err := initializeWorkspaceRuntime(ctx, ws, config.ProjectEntry{Name: name, Path: root}, &noOpEmbedder{}, shared, backend, true)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if !r.auxiliaryIndexesLoaded {
			t.Fatalf("%s: existing symbol index not reported as present", name)
		}
		runtimes[canonicalPath(root)] = r
		byName[name] = r
	}

	if got := residentSymbolStores(runtimes); len(got) != 0 {
		t.Fatalf("after startup, indexes in memory: %v", got)
	}
	// Periodic persistence and shutdown close must not load anything either.
	if err := persistWorkspaceStores(ctx, shared, runtimes); err != nil {
		t.Fatal(err)
	}
	if got := residentSymbolStores(runtimes); len(got) != 0 {
		t.Fatalf("after persist, indexes in memory: %v", got)
	}

	event := func(r *workspaceProjectRuntime, path string) {
		t.Helper()
		if err := handleFileEvent(ctx, r.idx, r.scanner, r.extractor, r.symbolStore, r.rpgEncoder, r.vectorStore,
			r.tracedLanguages, r.project.Path, r.cfg, &r.lastConfigWrite, r.manager,
			watcher.FileEvent{Type: watcher.EventModify, Path: path}, nil, nil, r.processor); err != nil {
			t.Fatal(err)
		}
	}
	// A saved file that is not traced does not load the project's index.
	event(byName["p1"], "README.md")
	if got := residentSymbolStores(runtimes); len(got) != 0 {
		t.Fatalf("untraced file event loaded indexes: %v", got)
	}

	// A traced file loads exactly its own project's index.
	p2 := byName["p2"]
	if err := os.WriteFile(filepath.Join(p2.project.Path, "main.go"), []byte("package main\nfunc Old() {}\nfunc New() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	event(p2, "main.go")
	if got := residentSymbolStores(runtimes); len(got) != 1 || got[0] != "p2" {
		t.Fatalf("after a traced edit in p2, indexes in memory: %v", got)
	}
	if p2.symbolStore.LoadCount() != 1 {
		t.Fatalf("p2 loads=%d, want 1", p2.symbolStore.LoadCount())
	}

	// A trace lookup loads only the project it asks.
	syms, err := byName["p4"].symbolStore.LookupSymbol(ctx, "Old")
	if err != nil || len(syms) != 1 {
		t.Fatalf("p4 lookup = %v, %v", syms, err)
	}
	if got := residentSymbolStores(runtimes); len(got) != 2 {
		t.Fatalf("after a p4 lookup, indexes in memory: %v", got)
	}

	// Recently used indexes stay; the unpersisted p2 edit is never dropped.
	if n := releaseIdleSymbolStores(runtimes, time.Hour); n != 0 {
		t.Fatalf("released %d recently used indexes", n)
	}
	if n := releaseIdleSymbolStores(runtimes, 0); n != 1 || !p2.symbolStore.Resident() {
		t.Fatalf("released %d (p2 resident=%v); want only p4 released, p2 kept until persisted", n, p2.symbolStore.Resident())
	}
	if err := persistWorkspaceStores(ctx, shared, runtimes); err != nil {
		t.Fatal(err)
	}
	if n := releaseIdleSymbolStores(runtimes, 0); n != 1 {
		t.Fatalf("released %d after persist, want p2", n)
	}
	if got := residentSymbolStores(runtimes); len(got) != 0 {
		t.Fatalf("after release, indexes in memory: %v", got)
	}

	// The released edit is on disk.
	syms, err = p2.symbolStore.LookupSymbol(ctx, "New")
	if err != nil || len(syms) != 1 {
		t.Fatalf("p2 lost its edit across release: %v, %v", syms, err)
	}
}

// A project whose index cannot be read on first use is queued for a full
// walk that rebuilds it.
func TestWorkspaceUnreadableSymbolIndexRequestsRebuild(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\nfunc A() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(config.GetSymbolIndexPath(root)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config.GetSymbolIndexPath(root), []byte("not a gob"), 0o644); err != nil {
		t.Fatal(err)
	}
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	shared := store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))
	r, w, err := initializeWorkspaceRuntime(ctx, &config.Workspace{Name: "test"}, config.ProjectEntry{Name: "p", Path: root}, &noOpEmbedder{}, shared, backend, true)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	rebuilds := make(chan *workspaceProjectRuntime, 1)
	r.symbolStore.SetLoadFailureHook(func(error) { rebuilds <- r })
	fence := newWatchMutationFence()
	writer := startWorkspaceProjectWriter(ctx, fence, r)
	defer func() { cancel(); <-writer.done }()
	<-writer.started

	if r.symbolStore.IsFileIndexed("main.go") {
		t.Fatal("unreadable index reported a file")
	}
	requested := awaitWatchTestValue(t, rebuilds, "rebuild request")
	rebuildSymbolIndex(ctx, requested, func(ctx context.Context, r *workspaceProjectRuntime, _ indexer.StartupPlan) error {
		return reconcileWorkspaceProject(ctx, r)
	})
	syms, err := r.symbolStore.LookupSymbol(ctx, "A")
	if err != nil || len(syms) != 1 {
		t.Fatalf("full walk did not rebuild the symbol index: %v, %v", syms, err)
	}
	fresh := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(root))
	if err := fresh.Load(ctx); err != nil || !fresh.IsFileIndexed("main.go") {
		t.Fatalf("rebuilt index on disk: load err=%v indexed=%v", err, fresh.IsFileIndexed("main.go"))
	}
}
