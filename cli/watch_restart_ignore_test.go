package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/watcher"
)

func checkRestartChunks(t *testing.T, st store.VectorStore, keep, drop string) {
	t.Helper()
	chunks, err := st.GetAllChunks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, chunk := range chunks {
		if chunk.FilePath == drop {
			t.Fatalf("excluded chunk stayed in store: %s", drop)
		}
		if chunk.FilePath == keep {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing chunks for %s", keep)
	}
}

func TestSingleProjectRestartAppliesOfflineRules(t *testing.T) {
	root, dim := singleProjectFixture(t)
	explicitRescan(t)
	runSingleProjectWatch(t, root, dim)
	watchRescan = false
	if doc := gobDocument(t, root, "other.go"); doc == nil || len(doc.ChunkIDs) == 0 {
		t.Fatal("build did not index other.go")
	}
	gitCalls := forbidGitOnPath(t)
	rules := filepath.Join(root, ".grepaiignore")
	if err := os.WriteFile(rules, []byte("other.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runSingleProjectWatch(t, root, dim)
	st := store.NewGOBStore(config.GetIndexPath(root))
	if err := st.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkRestartChunks(t, st, "main.go", "other.go")
	if c, err := indexer.ReadCoverage(root); err != nil || !c.HasGap(indexer.GapIgnoreRulesChanged) {
		t.Fatalf("missing rescan notice: %+v, %v", c, err)
	}

	// This edit both excludes another file and permits a journaled update.
	if err := os.WriteFile(rules, []byte("main.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config.GetConfigDir(root), "pending-paths"), []byte("\"other.go\"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runSingleProjectWatch(t, root, dim)
	if err := st.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkRestartChunks(t, st, "other.go", "main.go")
	if calls := gitCalls(); calls != "" {
		t.Fatalf("restart ran git: %s", calls)
	}
}

type restartDeleteStore struct {
	*reconcileCountingStore
	deletes int
	fail    error
}

func (s *restartDeleteStore) DeleteByFile(ctx context.Context, path string) error {
	s.deletes++
	if s.fail != nil {
		return s.fail
	}
	return s.VectorStore.DeleteByFile(ctx, path)
}

func TestWorkspaceRestartPrunesChangedExternalRulesOnce(t *testing.T) {
	ctx := context.Background()
	root, _ := singleProjectFixture(t)
	cfg, err := config.Load(root)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ExternalGitignore = filepath.Join(t.TempDir(), "pumpkin.gitignore")
	if err := cfg.Save(root); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.ExternalGitignore, []byte("unused.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	ws := &config.Workspace{Name: "test"}
	project := config.ProjectEntry{Name: "project", Path: root}
	st := &restartDeleteStore{reconcileCountingStore: &reconcileCountingStore{VectorStore: store.NewGOBStore(filepath.Join(t.TempDir(), "shared.gob"))}}
	var checks atomic.Int64
	indexer.SetPathPolicyFactory(func(string) (indexer.PathPolicy, error) {
		return reviewPolicy{func(path string) (bool, error) {
			if path == "main.go" || path == "other.go" {
				checks.Add(1)
			}
			return false, nil
		}}, nil
	})
	t.Cleanup(func() { indexer.SetPathPolicyFactory(nil) })
	prebuildWorkspaceProject(t, ws, project, st)
	checks.Store(0)
	st.lists, st.deletes = 0, 0
	gitCalls := forbidGitOnPath(t)
	backend, err := watcher.NewBackend()
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	restart := func() *workspaceProjectRuntime {
		t.Helper()
		r, w, err := initializeWorkspaceRuntime(ctx, ws, project, &noOpEmbedder{}, st, backend, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := r.symbolStore.Close(); err != nil {
			t.Fatal(err)
		}
		return r
	}
	before := restart()
	if before.idx.Coverage().HasGap(indexer.GapIgnoreRulesChanged) || st.deletes != 0 || checks.Load() != 0 {
		t.Fatalf("unchanged rules caused cleanup: %+v, deletes=%d checks=%d", before.idx.Coverage(), st.deletes, checks.Load())
	}

	if err := os.WriteFile(cfg.ExternalGitignore, []byte("other.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	st.fail = errors.New("delete failed")
	if _, _, err := initializeWorkspaceRuntime(ctx, ws, project, &noOpEmbedder{}, st, backend, true); !errors.Is(err, st.fail) {
		t.Fatalf("delete error lost: %v", err)
	}
	st.fail = nil
	after := restart()
	if !after.idx.Coverage().HasGap(indexer.GapIgnoreRulesChanged) || after.idx.Coverage().HasGap(indexer.GapScopeChanged) {
		t.Fatalf("wrong coverage after changing contents: %+v", after.idx.Coverage())
	}
	checkRestartChunks(t, st, "test/project/main.go", "test/project/other.go")
	if checks.Swap(0) == 0 {
		t.Fatal("rule change skipped source-path checks")
	}
	again := restart()
	if checks.Load() != 0 {
		t.Fatalf("repeated cleanup checked %d paths", checks.Load())
	}
	if got, want := again.idx.IndexedFileCount(), before.idx.IndexedFileCount()-1; got != want {
		t.Fatalf("saved snapshot has %d files, want %d", got, want)
	}
	if st.deletes != 2 || st.lists != 0 || gitCalls() != "" {
		t.Fatalf("want one failed delete and one retry, got deletes=%d lists=%d git=%q", st.deletes, st.lists, gitCalls())
	}
}
