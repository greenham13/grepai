package cli

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/watcher"
)

// dirRemovalFixture is a built project with pkg/a.go and pkg/deep/b.go
// indexed through live events.
func dirRemovalFixture(t *testing.T) (*workspaceProjectRuntime, *reconcileCountingStore, func(watcher.FileEvent)) {
	t.Helper()
	shared := &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}
	r := gitReconcileRuntime(t, "project", shared)
	root := r.project.Path
	var lastWrite time.Time
	handle := func(event watcher.FileEvent) {
		t.Helper()
		if err := handleFileEvent(context.Background(), r.idx, r.scanner, r.extractor, r.symbolStore, nil, r.vectorStore, r.tracedLanguages, root, r.cfg, &lastWrite, nil, event, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "pkg", "deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{filepath.Join("pkg", "a.go"), filepath.Join("pkg", "deep", "b.go")} {
		if err := os.WriteFile(filepath.Join(root, rel), []byte("package pkg\nfunc f() {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		handle(watcher.FileEvent{Type: watcher.EventCreate, Path: rel})
		if doc, err := r.vectorStore.GetDocument(context.Background(), rel); err != nil || doc == nil {
			t.Fatalf("%s not indexed: %v %v", rel, doc, err)
		}
	}
	if err := r.idx.PersistScanSnapshot(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if pending := r.idx.PendingPaths(); len(pending) != 0 {
		t.Fatalf("fixture left journaled paths: %v", pending)
	}
	if c := r.idx.Coverage(); c.State != indexer.CoverageComplete {
		t.Fatalf("fixture coverage = %s", c.Summary())
	}
	shared.lists = 0
	return r, shared, handle
}

// A watched folder moved out of the project reports no event per file. Its
// one removal receipt drops every indexed file under it, proven absent by
// path, without listing the store or any folder; coverage stays complete.
func TestMovedOutFolderDropsItsIndexedFiles(t *testing.T) {
	r, shared, handle := dirRemovalFixture(t)
	root := r.project.Path
	if err := os.Rename(filepath.Join(root, "pkg"), filepath.Join(t.TempDir(), "pkg")); err != nil {
		t.Fatal(err)
	}
	handle(watcher.FileEvent{Type: watcher.EventDirRemoved, Path: "pkg"})

	for _, rel := range []string{filepath.Join("pkg", "a.go"), filepath.Join("pkg", "deep", "b.go")} {
		if doc, err := r.vectorStore.GetDocument(context.Background(), rel); err != nil || doc != nil {
			t.Fatalf("%s stayed indexed after its folder moved out: %v %v", rel, doc, err)
		}
	}
	if doc, err := r.vectorStore.GetDocument(context.Background(), "main.go"); err != nil || doc == nil {
		t.Fatalf("file outside the folder was removed: %v %v", doc, err)
	}
	if n := r.idx.IndexedFileCount(); n != 2 {
		t.Fatalf("snapshot holds %d files, want main.go and other.go", n)
	}
	c := r.idx.Coverage()
	if c.State != indexer.CoverageComplete || c.HasGap(indexer.GapRemovedDirUnverified) {
		t.Fatalf("proven removal left coverage %s", c.Summary())
	}
	if err := r.idx.PersistScanSnapshot(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if pending := r.idx.PendingPaths(); len(pending) != 0 {
		t.Fatalf("applied removals stayed journaled: %v", pending)
	}
	if shared.lists != 0 {
		t.Fatalf("store listed %d time(s)", shared.lists)
	}
}

// A path that cannot be proven gone is never deleted: one that exists again
// and one whose check fails (permission denied) are kept, and coverage turns
// stale with a gap naming them.
func TestRemovedFolderKeepsPathsNotProvenGone(t *testing.T) {
	t.Run("exists again", func(t *testing.T) {
		r, _, handle := dirRemovalFixture(t)
		root := r.project.Path
		if err := os.Rename(filepath.Join(root, "pkg"), filepath.Join(t.TempDir(), "pkg")); err != nil {
			t.Fatal(err)
		}
		// Recreated before the receipt is handled, with a.go but not deep/.
		if err := os.MkdirAll(filepath.Join(root, "pkg"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "pkg", "a.go"), []byte("package pkg\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		handle(watcher.FileEvent{Type: watcher.EventDirRemoved, Path: "pkg"})

		if doc, err := r.vectorStore.GetDocument(context.Background(), filepath.Join("pkg", "a.go")); err != nil || doc == nil {
			t.Fatalf("existing file was deleted: %v %v", doc, err)
		}
		if doc, err := r.vectorStore.GetDocument(context.Background(), filepath.Join("pkg", "deep", "b.go")); err != nil || doc != nil {
			t.Fatalf("proven-absent file stayed indexed: %v %v", doc, err)
		}
		assertRemovedDirGap(t, r, "pkg/a.go still exists", "pkg exists again")
	})

	t.Run("cannot check", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("permission bits do not deny lookups on Windows")
		}
		if os.Geteuid() == 0 {
			t.Skip("root ignores permission bits")
		}
		r, _, handle := dirRemovalFixture(t)
		root := r.project.Path
		if err := os.Rename(filepath.Join(root, "pkg"), filepath.Join(t.TempDir(), "pkg")); err != nil {
			t.Fatal(err)
		}
		// A recreated folder that cannot be searched: Lstat of anything
		// inside it fails with permission denied, not "no such file".
		if err := os.Mkdir(filepath.Join(root, "pkg"), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(filepath.Join(root, "pkg"), 0o755) })
		handle(watcher.FileEvent{Type: watcher.EventDirRemoved, Path: "pkg"})

		for _, rel := range []string{filepath.Join("pkg", "a.go"), filepath.Join("pkg", "deep", "b.go")} {
			if doc, err := r.vectorStore.GetDocument(context.Background(), rel); err != nil || doc == nil {
				t.Fatalf("%s deleted on an uncertain check: %v %v", rel, doc, err)
			}
		}
		if n := r.idx.IndexedFileCount(); n != 4 {
			t.Fatalf("snapshot holds %d files, want all 4 kept", n)
		}
		assertRemovedDirGap(t, r, "pkg/a.go could not be checked", "permission denied")
	})
}

func assertRemovedDirGap(t *testing.T, r *workspaceProjectRuntime, wants ...string) {
	t.Helper()
	c := r.idx.Coverage()
	if c.State != indexer.CoverageStale || !c.HasGap(indexer.GapRemovedDirUnverified) {
		t.Fatalf("uncertain removal not disclosed: %s", c.Summary())
	}
	for _, want := range wants {
		if !strings.Contains(c.Summary(), want) {
			t.Fatalf("gap does not say %q: %s", want, c.Summary())
		}
	}
	if err := r.idx.PersistScanSnapshot(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if pending := r.idx.PendingPaths(); len(pending) != 0 {
		t.Fatalf("kept paths were journaled: %v", pending)
	}
	if saved, err := indexer.ReadCoverage(r.project.Path); err != nil || !saved.HasGap(indexer.GapRemovedDirUnverified) || saved.State != indexer.CoverageStale {
		t.Fatalf("saved coverage = %+v %v", saved, err)
	}
}
