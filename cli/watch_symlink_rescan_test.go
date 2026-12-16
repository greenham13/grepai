package cli

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
)

func TestSymlinkRescanRefreshesSymbolsWithUnchangedVectors(t *testing.T) {
	for _, workspace := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "workspace"}[workspace], func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			target := filepath.Join(t.TempDir(), "target.go")
			stamp := time.Unix(1700000000, 0)
			if err := os.WriteFile(target, []byte("package test\nfunc Fresh() {}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(target, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(root, "alias.go")); err != nil {
				t.Fatal(err)
			}
			ignore, err := indexer.NewIgnoreMatcher(root, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			scanner := indexer.NewScanner(root, ignore)
			emb := &countingEmbedder{}
			vectors := store.NewGOBStore(filepath.Join(t.TempDir(), "index.gob"))
			if err := vectors.Load(ctx); err != nil {
				t.Fatal(err)
			}
			defer vectors.Close()
			cutoff := stamp.Add(24 * time.Hour)
			idx := indexer.NewIndexer(root, vectors, emb, indexer.NewChunker(512, 50), scanner, cutoff)
			file, err := scanner.ScanFile("alias.go")
			if err != nil || file == nil {
				t.Fatalf("file=%v err=%v", file, err)
			}
			if _, err := idx.IndexFile(ctx, *file); err != nil {
				t.Fatal(err)
			}
			symbols := trace.NewGOBSymbolStore(filepath.Join(t.TempDir(), "symbols.gob"))
			if err := symbols.Load(ctx); err != nil {
				t.Fatal(err)
			}
			defer symbols.Close()
			extractor := trace.NewRegexExtractor()
			if err := symbols.SaveFileWithSignature(ctx, "alias.go", "stale", extractor.Version(), []trace.Symbol{{Name: "Old", Kind: trace.KindFunction, File: "alias.go", Line: 2, Language: "go"}}, nil); err != nil {
				t.Fatal(err)
			}
			emb.embedCalls = 0
			emb.embedBatchCalls = 0
			scan := func() {
				t.Helper()
				if workspace {
					r := &workspaceProjectRuntime{idx: idx, scanner: scanner, extractor: extractor, symbolStore: symbols, lastIndexTime: cutoff, tracedLanguages: []string{".go"}}
					if _, err := idx.Reconcile(ctx, func(run func() error) error { return run() }, r.reconcileSymbols(ctx)); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := runInitialScan(ctx, idx, scanner, extractor, symbols, []string{".go"}, cutoff, true, nil, nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			scan()
			old, err := symbols.LookupSymbol(ctx, "Old")
			if err != nil {
				t.Fatal(err)
			}
			fresh, err := symbols.LookupSymbol(ctx, "Fresh")
			if err != nil {
				t.Fatal(err)
			}
			if len(old) != 0 || len(fresh) != 1 || fresh[0].File != "alias.go" {
				t.Fatalf("old=%+v fresh=%+v", old, fresh)
			}
			hash, ok := symbols.GetFileContentHash("alias.go")
			if !ok || hash != file.Hash {
				t.Fatalf("symbol hash=%q want %q", hash, file.Hash)
			}
			// A matching hash must also preserve the saved extractor result.
			sentinel := []trace.Symbol{{Name: "Sentinel", Kind: trace.KindFunction, File: "alias.go", Line: 2, Language: "go"}}
			if err := symbols.SaveFileWithSignature(ctx, "alias.go", file.Hash, extractor.Version(), sentinel, nil); err != nil {
				t.Fatal(err)
			}
			scan()
			kept, err := symbols.LookupSymbol(ctx, "Sentinel")
			if err != nil {
				t.Fatal(err)
			}
			if len(kept) != 1 {
				t.Fatalf("unchanged symbols re-extracted: %+v", kept)
			}
			if emb.embedCalls != 0 || emb.embedBatchCalls != 0 {
				t.Fatalf("unchanged alias embedded: single=%d batch=%d", emb.embedCalls, emb.embedBatchCalls)
			}
		})
	}
}
