package indexer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/embedder"
)

func runSnapshotGit(t *testing.T, root string, args ...string) string {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", root}, args...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, output)
	}
	return strings.TrimSpace(string(output))
}

func gitReconcileFixture(t *testing.T) (*Indexer, *mockStore, *atomic.Int64) {
	t.Helper()
	return gitReconcileFixtureFiles(t, map[string]string{
		".gitignore": ".grepai/\n",
		"main.go":    "package main\nfunc main() {}\n",
		"other.go":   "package main\nfunc other() {}\n",
	})
}

// gitReconcileFixtureFiles builds the reconcile fixture with an explicit
// committed file set. Omitting ".gitignore" leaves grepai's own .grepai/
// config dir untracked, which is the real-world state of indexed repos.
func gitReconcileFixtureFiles(t *testing.T, files map[string]string) (*Indexer, *mockStore, *atomic.Int64) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	root := t.TempDir()
	runSnapshotGit(t, root, "init")
	runSnapshotGit(t, root, "config", "user.email", "test@example.com")
	runSnapshotGit(t, root, "config", "user.name", "Test")
	for name, text := range files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	runSnapshotGit(t, root, "add", ".")
	runSnapshotGit(t, root, "commit", "-m", "first")
	ignore, err := NewIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(root, ignore)
	st := newMockStore()
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), scanner, time.Time{})
	calls := &atomic.Int64{}
	idx.scanMetadata = func(ctx context.Context) ([]FileMeta, []string, error) {
		calls.Add(1)
		return scanner.ScanMetadataContext(ctx)
	}
	return idx, st, calls
}

// explicitBuild is what an explicit rescan does for the indexer: the full
// walk, then the coverage record.
func explicitBuild(t *testing.T, idx *Indexer) *IndexStats {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(config.GetConfigDir(idx.root), 0755); err != nil {
		t.Fatal(err)
	}
	stats, err := idx.Reconcile(ctx, func(run func() error) error { return run() }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.WriteScanSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := idx.MarkBuilt(stats.FilesFailed); err != nil {
		t.Fatal(err)
	}
	return stats
}

func TestReconcileRemovesIgnoredLeftoverDocuments(t *testing.T) {
	idx, st, calls := gitReconcileFixture(t)
	if explicitBuild(t, idx); calls.Load() != 1 {
		t.Fatal("explicit build did not index the fixture")
	}
	if doc, err := st.GetDocument(context.Background(), "main.go"); err != nil || doc == nil {
		t.Fatalf("initial document: %v, %v", doc, err)
	}
	if err := os.WriteFile(filepath.Join(idx.root, ".grepaiignore"), []byte("main.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	runSnapshotGit(t, idx.root, "add", ".grepaiignore")
	runSnapshotGit(t, idx.root, "commit", "-m", "ignore main.go")
	ignore, err := NewIgnoreMatcher(idx.root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	idx.scanner = NewScanner(idx.root, ignore)
	idx.scanMetadata = func(ctx context.Context) ([]FileMeta, []string, error) {
		calls.Add(1)
		return idx.scanner.ScanMetadataContext(ctx)
	}
	ctx := context.Background()
	var removed []string
	stats, err := idx.Reconcile(ctx, func(run func() error) error { return run() }, func(path string, meta *FileMeta, changed bool) error {
		if meta == nil && changed {
			removed = append(removed, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.FilesRemoved != 1 || len(removed) != 1 || removed[0] != "main.go" {
		t.Fatalf("stats=%+v removed=%v", stats, removed)
	}
	if _, err := os.Stat(filepath.Join(idx.root, "main.go")); err != nil {
		t.Fatalf("ignored file must remain on disk: %v", err)
	}
	if doc, err := st.GetDocument(ctx, "main.go"); err != nil || doc != nil {
		t.Fatalf("ignored document remains: %v, %v", doc, err)
	}
}

func TestReconcileKeepsIndexableFileCreatedAfterEnumeration(t *testing.T) {
	idx, st, _ := gitReconcileFixture(t)
	explicitBuild(t, idx)
	path := filepath.Join(idx.root, "main.go")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	metas, _, err := idx.scanner.ScanMetadataContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, meta := range metas {
		if meta.Path == "main.go" {
			t.Fatal("missing file was enumerated")
		}
	}
	idx.scanMetadata = func(context.Context) ([]FileMeta, []string, error) { return metas, nil, nil }
	applyCount := 0
	stats, err := idx.Reconcile(context.Background(), func(run func() error) error {
		applyCount++
		if applyCount == len(metas)+2 { // Snapshot, each file, then the leftover.
			if err := os.WriteFile(path, []byte("package main\nfunc main() {}\n"), 0644); err != nil {
				return err
			}
		}
		return run()
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if applyCount != len(metas)+2 || stats.FilesRemoved != 0 {
		t.Fatalf("apply calls=%d stats=%+v", applyCount, stats)
	}
	if doc, err := st.GetDocument(context.Background(), "main.go"); err != nil || doc == nil {
		t.Fatalf("newly created file lost its document: %v, %v", doc, err)
	}
}

func TestScannerShouldIndex(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ".grepaiignore"), []byte("ignored.go\n"), 0644); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"build/docs", ".cursor"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"build/docs/hidden.go", ".cursor/hidden.go", "ignored.go", "image.png", "app.min.js", "large.go", "normal.go"} {
		if err := os.WriteFile(filepath.Join(root, path), []byte("test\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Truncate(filepath.Join(root, "large.go"), maxFileSize+1); err != nil {
		t.Fatal(err)
	}
	ignore, err := NewIgnoreMatcher(root, []string{"build", ".cursor"}, "")
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(root, ignore)
	for _, test := range []struct {
		path string
		want bool
	}{
		{"build/docs/hidden.go", false},
		{".cursor/hidden.go", false},
		{"ignored.go", false},
		{"image.png", false},
		{"app.min.js", false},
		{"large.go", false},
		{"gone.go", false},
		{"normal.go", true},
	} {
		t.Run(test.path, func(t *testing.T) {
			if got := scanner.ShouldIndex(test.path); got != test.want {
				t.Fatalf("ShouldIndex(%q)=%v, want %v", test.path, got, test.want)
			}
		})
	}
}

func TestReconcileUsesFreshMetadataAfterLiveEvent(t *testing.T) {
	idx, st, _ := gitReconcileFixture(t)
	explicitBuild(t, idx)
	edited := false
	_, err := idx.Reconcile(context.Background(), func(run func() error) error {
		// First operation reconciles store membership; second follows the walk.
		if !edited {
			edited = true
			return run()
		}
		path := filepath.Join(idx.root, "main.go")
		if err := os.WriteFile(path, []byte("package main\nfunc main() { println(42) }\n"), 0644); err != nil {
			return err
		}
		return run()
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	file, err := idx.scanner.ScanFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if st.documents["main.go"].Hash != file.Hash {
		t.Fatal("old walk overwrote the new file")
	}
}

func TestReconcileFailureDoesNotGrantSnapshot(t *testing.T) {
	idx, _, _ := gitReconcileFixture(t)
	idx.scanMetadata = func(context.Context) ([]FileMeta, []string, error) { return nil, nil, errors.New("walk failed") }
	if _, err := idx.Reconcile(context.Background(), func(run func() error) error { return run() }, nil); err == nil {
		t.Fatal("walk failure was hidden")
	}
	if idx.Coverage().Built {
		t.Fatal("failed walk marked the project built")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := idx.scanner.ScanMetadataContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled walk: %v", err)
	}
}

// poisonEmbedder rejects any text containing poisonMarker the way Ollama
// rejects an input longer than the model context. Every re-chunked piece of a
// file made only of the marker still contains it, so re-chunking never helps.
type poisonEmbedder struct {
	mockEmbedder
	onPoison func(context.Context) error
}

const poisonMarker = "POISON"

func (p *poisonEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	for i, text := range texts {
		if strings.Contains(text, poisonMarker) {
			if p.onPoison != nil {
				return nil, p.onPoison(ctx)
			}
			return nil, embedder.NewContextLengthError(i, 9000, 8192, "input length exceeds the context length")
		}
	}
	return p.mockEmbedder.EmbedBatch(ctx, texts)
}

func TestReconcileSkipsFileThatCannotBeEmbedded(t *testing.T) {
	idx, st, _ := gitReconcileFixtureFiles(t, map[string]string{
		".gitignore": ".grepai/\n",
		"a.go":       "package main\nfunc a() {}\n",
		"bad.go":     strings.Repeat(poisonMarker+" ", 1500) + "\n",
		"z.go":       "package main\nfunc z() {}\n",
	})
	idx.embedder = &poisonEmbedder{}
	var visited []string
	stats, err := idx.Reconcile(context.Background(), func(run func() error) error { return run() },
		func(path string, _ *FileMeta, _ bool) error { visited = append(visited, path); return nil })
	if err != nil {
		t.Fatalf("one unembeddable file aborted the walk: %v", err)
	}
	if stats.FilesFailed != 1 || stats.FilesIndexed != 2 {
		t.Fatalf("stats: indexed=%d failed=%d, want indexed=2 (a.go, z.go) failed=1", stats.FilesIndexed, stats.FilesFailed)
	}
	for _, path := range []string{"a.go", "z.go"} {
		if _, ok := st.documents[path]; !ok {
			t.Errorf("%s was not indexed", path)
		}
	}
	if _, ok := st.documents["bad.go"]; ok {
		t.Error("bad.go has a document despite failing to embed")
	}
	if len(visited) != 3 {
		t.Errorf("onFile visited %v, want a.go, bad.go, z.go", visited)
	}
}

func TestReconcileStopsWhenCanceledDuringEmbedding(t *testing.T) {
	idx, _, _ := gitReconcileFixtureFiles(t, map[string]string{
		".gitignore": ".grepai/\n",
		"a.go":       "package main\nfunc a() {}\n",
		"bad.go":     "package main\n// " + poisonMarker + "\n",
		"z.go":       "package main\nfunc z() {}\n",
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idx.embedder = &poisonEmbedder{onPoison: func(ctx context.Context) error {
		cancel()
		return ctx.Err()
	}}
	_, err := idx.Reconcile(ctx, func(run func() error) error { return run() }, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled reconcile returned %v, want context.Canceled", err)
	}
}

func TestReconcileStopsOnDeadlineErrorFromEmbedder(t *testing.T) {
	idx, _, _ := gitReconcileFixtureFiles(t, map[string]string{
		".gitignore": ".grepai/\n",
		"bad.go":     "package main\n// " + poisonMarker + "\n",
	})
	// The embedder's own request deadline, while the walk's context is still live.
	idx.embedder = &poisonEmbedder{onPoison: func(context.Context) error {
		return fmt.Errorf("ollama: %w", context.DeadlineExceeded)
	}}
	_, err := idx.Reconcile(context.Background(), func(run func() error) error { return run() }, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline error was swallowed: %v", err)
	}
}

func TestReconcileStopsWhenManyFilesFailInARow(t *testing.T) {
	files := map[string]string{".gitignore": ".grepai/\n"}
	for i := 0; i < maxConsecutiveReconcileFailures+2; i++ {
		files[fmt.Sprintf("bad%d.go", i)] = poisonMarker + "\n"
	}
	idx, _, _ := gitReconcileFixtureFiles(t, files)
	idx.embedder = &poisonEmbedder{}
	_, err := idx.Reconcile(context.Background(), func(run func() error) error { return run() },
		func(string, *FileMeta, bool) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "in a row") {
		t.Fatalf("a down embedder did not stop the walk: %v", err)
	}
}
