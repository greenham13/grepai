package trace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeLazyFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "symbols.gob")
	eager := NewGOBSymbolStore(path)
	ctx := context.Background()
	if err := eager.SaveFile(ctx, "a.go", []Symbol{{Name: "Alpha", File: "a.go", Line: 1}}, []Reference{{SymbolName: "Beta", File: "a.go", Line: 2, CallerName: "Alpha"}}); err != nil {
		t.Fatal(err)
	}
	if err := eager.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLazyStoreLoadsOnlyWhenAQueryNeedsIt(t *testing.T) {
	path := writeLazyFixture(t)
	ctx := context.Background()
	s := NewLazyGOBSymbolStore(path, true)
	s.SetMutationHook(func() {})
	if err := s.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if compacted, err := s.CompactIfSparse(ctx); err != nil || compacted {
		t.Fatalf("CompactIfSparse() = %v, %v", compacted, err)
	}
	if s.Resident() || s.LoadCount() != 0 {
		t.Fatalf("persist/close/compact loaded the index: resident=%v loads=%d", s.Resident(), s.LoadCount())
	}
	syms, err := s.LookupSymbol(ctx, "Alpha")
	if err != nil || len(syms) != 1 {
		t.Fatalf("LookupSymbol() = %v, %v", syms, err)
	}
	if !s.Resident() || s.LoadCount() != 1 {
		t.Fatalf("after lookup: resident=%v loads=%d, want true 1", s.Resident(), s.LoadCount())
	}
}

func TestLazyStoreReleasesOnlyPersistedIdleIndex(t *testing.T) {
	path := writeLazyFixture(t)
	ctx := context.Background()
	clock := time.Unix(1_800_000_000, 0)
	s := NewLazyGOBSymbolStore(path, true)
	s.now = func() time.Time { return clock }

	if err := s.SaveFile(ctx, "b.go", []Symbol{{Name: "Gamma", File: "b.go", Line: 3}}, nil); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Hour)
	if s.ReleaseIfIdle(time.Minute) {
		t.Fatal("released an index with unpersisted changes")
	}
	if err := s.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupSymbol(ctx, "Gamma"); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(30 * time.Second)
	if s.ReleaseIfIdle(time.Minute) {
		t.Fatal("released an index used 30s ago with a 1m idle window")
	}
	clock = clock.Add(31 * time.Second)
	if !s.ReleaseIfIdle(time.Minute) {
		t.Fatal("did not release a persisted index idle past its window")
	}
	if s.Resident() {
		t.Fatal("released store still resident")
	}
	syms, err := s.LookupSymbol(ctx, "Gamma")
	if err != nil || len(syms) != 1 {
		t.Fatalf("reload lost the persisted change: %v, %v", syms, err)
	}
	if s.LoadCount() != 2 {
		t.Fatalf("loads=%d, want 2", s.LoadCount())
	}
}

func TestEagerStoreIsNeverReleased(t *testing.T) {
	s := NewGOBSymbolStore(writeLazyFixture(t))
	if err := s.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.ReleaseIfIdle(0) || !s.Resident() {
		t.Fatal("released an eagerly loaded store")
	}
}

func TestLazyReaderReturnsLoadError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "symbols.gob")
	if err := os.WriteFile(path, []byte("not a gob"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := NewLazyGOBSymbolStore(path, false)
	if _, err := s.LookupCallers(context.Background(), "Alpha"); err == nil {
		t.Fatal("LookupCallers() on an unreadable index returned no error")
	}
	if s.Resident() {
		t.Fatal("failed load left the reader resident")
	}
}

func TestLazyWriterRebuildsUnreadableIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "symbols.gob")
	if err := os.WriteFile(path, []byte("not a gob"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s := NewLazyGOBSymbolStore(path, true)
	var failures []error
	s.SetLoadFailureHook(func(err error) { failures = append(failures, err) })
	if s.IsFileIndexed("a.go") {
		t.Fatal("unreadable index reported a file")
	}
	if len(failures) != 1 || failures[0] == nil {
		t.Fatalf("load failure hook calls = %v, want one error", failures)
	}
	if s.ReleaseIfIdle(0) {
		t.Fatal("released an index marked for rewrite")
	}
	if err := s.SaveFile(ctx, "a.go", []Symbol{{Name: "Alpha", File: "a.go", Line: 1}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Persist(ctx); err != nil {
		t.Fatal(err)
	}
	fresh := NewGOBSymbolStore(path)
	if err := fresh.Load(ctx); err != nil {
		t.Fatalf("rewritten index does not load: %v", err)
	}
	if !fresh.IsFileIndexed("a.go") {
		t.Fatal("rewritten index lost the saved file")
	}
	if len(failures) != 1 {
		t.Fatalf("hook ran again: %d", len(failures))
	}
}

func TestLazyReaderMissingIndexIsEmpty(t *testing.T) {
	s := NewLazyGOBSymbolStore(filepath.Join(t.TempDir(), "symbols.gob"), false)
	syms, err := s.LookupSymbol(context.Background(), "Alpha")
	if err != nil || len(syms) != 0 {
		t.Fatalf("LookupSymbol() = %v, %v", syms, err)
	}
	if errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing index surfaced as an error")
	}
}

// The decoded snapshot must be freed while the per-file groups are built,
// not kept alongside them until loading ends.
func TestApplyBaseDropsDecodedLists(t *testing.T) {
	data := gobSymbolData{Index: SymbolIndex{
		Symbols:    map[string][]Symbol{"A": {{Name: "A", File: "a.go"}, {Name: "A", File: "b.go"}}},
		References: map[string][]Reference{"B": {{SymbolName: "B", File: "a.go", CallerName: "A"}}},
		CallGraph:  []CallEdge{{Caller: "A", Callee: "B", File: "a.go"}},
	}}
	s := NewGOBSymbolStore(filepath.Join(t.TempDir(), "symbols.gob"))
	s.applyBaseUnlocked(&data, make(symbolStrings))
	if len(data.Index.Symbols) != 0 || len(data.Index.References) != 0 || data.Index.CallGraph != nil {
		t.Fatalf("decoded lists still referenced: %d symbols, %d refs, %d edges", len(data.Index.Symbols), len(data.Index.References), len(data.Index.CallGraph))
	}
	if s.totalSymbols != 2 || s.totalRefs != 1 || len(s.edges["a.go"]) != 1 {
		t.Fatalf("groups: symbols=%d refs=%d edges=%v", s.totalSymbols, s.totalRefs, s.edges)
	}
}
