package indexer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

func TestSymlinkRescanFreshness(t *testing.T) {
	for _, workspace := range []bool{false, true} {
		for _, state := range []string{"legacy", "poisoned", "fresh", "same-time-edit", "equal-time-retarget"} {
			t.Run(map[bool]string{false: "single", true: "workspace"}[workspace]+"/"+state, func(t *testing.T) {
				ctx := context.Background()
				base := t.TempDir()
				root := filepath.Join(base, "root")
				if err := os.Mkdir(root, 0700); err != nil {
					t.Fatal(err)
				}
				target := filepath.Join(base, "target.go")
				oldText := "package test\nfunc Old() {}\n"
				newText := "package test\nfunc New() {}\n"
				stamp := time.Unix(1700000000, 100000000)
				write := func(path, text string, at time.Time) {
					t.Helper()
					if err := os.WriteFile(path, []byte(text), 0600); err != nil {
						t.Fatal(err)
					}
					if err := os.Chtimes(path, at, at); err != nil {
						t.Fatal(err)
					}
				}
				write(target, oldText, stamp)
				alias := filepath.Join(root, "alias.go")
				if err := os.Symlink(target, alias); err != nil {
					t.Fatal(err)
				}
				ignore, err := NewIgnoreMatcher(root, nil, "")
				if err != nil {
					t.Fatal(err)
				}
				scanner := NewScanner(root, ignore)
				var reads atomic.Int64
				scanner.readFile = func(path string) ([]byte, error) { reads.Add(1); return os.ReadFile(path) }
				st := newMockStore()
				emb := newMockEmbedder()
				idx := NewIndexer(root, st, emb, NewChunker(512, 50), scanner, stamp.Add(24*time.Hour))
				old, err := scanner.ScanFile("alias.go")
				if err != nil || old == nil {
					t.Fatalf("old=%v err=%v", old, err)
				}
				if state == "legacy" || state == "poisoned" {
					if err := st.SaveDocument(ctx, store.Document{Path: "alias.go", Hash: old.Hash, ChunkIDs: []string{"old-chunk"}}); err != nil {
						t.Fatal(err)
					}
				} else if _, err := idx.IndexFile(ctx, *old); err != nil {
					t.Fatal(err)
				}
				at := stamp.Add(time.Second)
				if state == "same-time-edit" || state == "equal-time-retarget" {
					at = stamp
				}
				if state == "equal-time-retarget" {
					target = filepath.Join(base, "other.go")
					if err := os.Remove(alias); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(target, alias); err != nil {
						t.Fatal(err)
					}
				}
				write(target, newText, at)
				if state == "poisoned" {
					idx.snapshot.record(FileInfo{Path: "alias.go", Size: int64(len(newText)), ModTimeNano: at.UnixNano(), Hash: old.Hash}, 1)
				}
				rescan := func() *IndexStats {
					t.Helper()
					var stats *IndexStats
					var err error
					if workspace {
						stats, err = idx.Reconcile(ctx, func(run func() error) error { return run() }, func(path string, meta *FileMeta, changed bool) error {
							if meta != nil && (path != "alias.go" || !meta.IsSymlink) {
								t.Errorf("lost alias: path=%s meta=%+v", path, meta)
							}
							return nil
						})
					} else {
						stats, err = idx.IndexAll(ctx)
					}
					if err != nil {
						t.Fatal(err)
					}
					return stats
				}
				reads.Store(0)
				emb.embedCalled = false
				stats := rescan()
				if stats.FilesIndexed != 1 || !emb.embedCalled || reads.Load() != 1 {
					t.Fatalf("stats=%+v embeds=%v reads=%d", stats, emb.embedCalled, reads.Load())
				}
				current, err := scanner.ScanFile("alias.go")
				if err != nil || current == nil {
					t.Fatalf("current=%v err=%v", current, err)
				}
				doc, err := st.GetDocument(ctx, "alias.go")
				if err != nil || doc == nil {
					t.Fatalf("doc=%v err=%v", doc, err)
				}
				if doc.Hash != current.Hash || doc.Hash == old.Hash {
					t.Fatalf("stale alias: %+v", doc)
				}
				found := false
				for _, chunk := range st.chunks {
					if chunk.FilePath == "alias.go" && chunk.FileHash == current.Hash && strings.Contains(chunk.Content, "func New()") && !strings.Contains(chunk.Content, "func Old()") {
						found = true
					}
				}
				if !found {
					t.Fatal("new alias chunks missing")
				}
				reads.Store(0)
				emb.embedCalled = false
				stats = rescan()
				if stats.FilesIndexed != 0 || emb.embedCalled || reads.Load() != 1 {
					t.Fatalf("unchanged stats=%+v embeds=%v reads=%d", stats, emb.embedCalled, reads.Load())
				}
			})
		}
	}
}

func TestSymlinkRestartDoesNoWork(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "main.go": "package main\n"})
	target := filepath.Join(t.TempDir(), "target.go")
	if err := os.WriteFile(target, []byte("package test\nfunc Old() {}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(root, "alias.go")); err != nil {
		t.Fatal(err)
	}
	st := newMockStore()
	buildProject(t, root, st)
	old, ok := st.documents["alias.go"]
	if !ok {
		t.Fatal("build lost alias")
	}
	calls := forbidGit(t)
	if err := os.WriteFile(target, []byte("package test\nfunc New() {}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	expectNoWork(t, restartOnce(t, root, st, nil))
	if st.documents["alias.go"].Hash != old.Hash {
		t.Fatal("restart read unjournaled target")
	}
	if calls() != "" {
		t.Fatal("restart ran git")
	}
}

func TestScannerSymlinkTargetErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	root := t.TempDir()
	locked := filepath.Join(t.TempDir(), "locked")
	if err := os.Mkdir(locked, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locked, "target.go"), []byte("package locked\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0700) })
	if err := os.WriteFile(filepath.Join(root, "good.go"), []byte("package good\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for alias, target := range map[string]string{"loop.go": "loop.go", "locked.go": filepath.Join(locked, "target.go")} {
		if err := os.Symlink(target, filepath.Join(root, alias)); err != nil {
			t.Fatal(err)
		}
	}
	for _, policy := range []bool{false, true} {
		ignore, err := NewIgnoreMatcher(root, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		if policy {
			ignore.policy = &testPolicy{exclude: func(string) (bool, error) { return false, nil }}
		}
		scanner := NewScanner(root, ignore)
		if _, _, err := scanner.ScanMetadataContext(context.Background()); err == nil || IsPathPolicyError(err) {
			t.Fatalf("policy=%v strict target error=%v", policy, err)
		}
		metas, _, err := scanner.ScanMetadata()
		if err != nil || len(metas) != 1 || metas[0].Path != "good.go" {
			t.Fatalf("policy=%v metadata=%+v err=%v", policy, metas, err)
		}
		files, _, err := scanner.Scan()
		if err != nil || len(files) != 1 || files[0].Path != "good.go" {
			t.Fatalf("policy=%v files=%+v err=%v", policy, files, err)
		}
		st := newMockStore()
		idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), scanner, time.Time{})
		if _, err := idx.IndexAll(context.Background()); err != nil {
			t.Fatalf("policy=%v explicit rescan aborted: %v", policy, err)
		}
		if _, ok := st.documents["good.go"]; !ok {
			t.Fatalf("policy=%v good file not indexed", policy)
		}
	}
}

// A removed target leaves no content, so explicit rescans drop the alias.
func TestSymlinkRemovedTargetDropsAlias(t *testing.T) {
	for _, workspace := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "workspace"}[workspace], func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			target := filepath.Join(t.TempDir(), "target.go")
			if err := os.WriteFile(target, []byte("package test\nfunc Old() {}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(root, "alias.go")); err != nil {
				t.Fatal(err)
			}
			ignore, err := NewIgnoreMatcher(root, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			st := newMockStore()
			idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), NewScanner(root, ignore), time.Now().Add(time.Hour))
			if _, err := idx.IndexAll(ctx); err != nil {
				t.Fatal(err)
			}
			if _, ok := st.documents["alias.go"]; !ok {
				t.Fatal("alias not indexed")
			}
			if err := os.Remove(target); err != nil {
				t.Fatal(err)
			}
			var stats *IndexStats
			if workspace {
				stats, err = idx.Reconcile(ctx, func(run func() error) error { return run() }, nil)
			} else {
				stats, err = idx.IndexAll(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := st.documents["alias.go"]; ok || stats.FilesRemoved != 1 {
				t.Fatalf("stale alias kept: stats=%+v", stats)
			}
			for _, chunk := range st.chunks {
				if chunk.FilePath == "alias.go" {
					t.Fatalf("stale alias chunk kept: %+v", chunk)
				}
			}
		})
	}
}

func TestScannerSymlinkTargetsAndAliasRules(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	stamp := time.Unix(1700000000, 123000000)
	text := "package test\nfunc Target() {}\n"
	for _, target := range []string{filepath.Join(root, "ignored.go"), filepath.Join(outside, "target.bin")} {
		if err := os.WriteFile(target, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(target, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	large := filepath.Join(outside, "large")
	if err := os.WriteFile(large, make([]byte, maxFileSize+1), 0600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(outside, "dir")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hidden.go"), []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	for alias, target := range map[string]string{
		"inside.go": filepath.Join(root, "ignored.go"), "outside.go": filepath.Join(outside, "target.bin"),
		"large.go": large, "missing.go": filepath.Join(outside, "missing"), "dir.go": dir,
		"skip.bin": filepath.Join(outside, "target.bin"),
	} {
		if err := os.Symlink(target, filepath.Join(root, alias)); err != nil {
			t.Fatal(err)
		}
	}
	ignore, err := NewIgnoreMatcher(root, []string{"ignored.go"}, "")
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(root, ignore)
	metas, skipped, err := scanner.ScanMetadataContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 2 || len(skipped) != 1 || skipped[0] != "large.go (too large)" {
		t.Fatalf("metas=%+v skipped=%v", metas, skipped)
	}
	for _, m := range metas {
		if !m.IsSymlink || m.Size != int64(len(text)) || m.ModTimeNano != stamp.UnixNano() || (m.Path != "inside.go" && m.Path != "outside.go") {
			t.Fatalf("bad alias metadata: %+v", m)
		}
	}
	files, skipped, err := scanner.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || len(skipped) != 1 {
		t.Fatalf("files=%+v skipped=%v", files, skipped)
	}
	for _, f := range files {
		if f.Content != text || f.Size != int64(len(text)) || f.ModTimeNano != stamp.UnixNano() {
			t.Fatalf("bad target content: %+v", f)
		}
	}
	st := store.NewGOBStore(filepath.Join(outside, "index.gob"))
	if err := st.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	idx := NewIndexer(root, st, newMockEmbedder(), NewChunker(512, 50), scanner, time.Time{})
	if _, err := idx.IndexAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	results, err := st.Search(context.Background(), []float32{0.1, 0.2, 0.3}, 10, store.SearchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, result := range results {
		found[result.Chunk.FilePath] = true
	}
	for _, path := range []string{"inside.go", "outside.go"} {
		if !found[path] {
			t.Fatalf("alias %s absent from search: %+v", path, results)
		}
		doc, err := st.GetDocument(context.Background(), path)
		if err != nil || doc == nil || len(doc.ChunkIDs) == 0 {
			t.Fatalf("alias %s not indexed: doc=%+v err=%v", path, doc, err)
		}
	}
}
