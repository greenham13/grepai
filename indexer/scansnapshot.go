package indexer

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/yoanbernabeu/grepai/config"
)

const scanSnapshotInterval = 5 * time.Second

type scanSnapshotEntry struct {
	ModTime int64 // Nanoseconds, unlike the store's second-resolution timestamps.
	Size    int64
	Hash    string
	Chunks  int
}

// scanSnapshot is only a local optimization; the vector store remains authoritative.
// The mutex covers concurrent scan workers and serializes atomic file replacement.
type scanSnapshot struct {
	mu         sync.Mutex
	path       string
	entries    map[string]scanSnapshotEntry
	dirty      bool
	onMutation func()
	lastSave   time.Time
	// onDisk is false until the file exists, so a completed scan that changed
	// nothing (an empty or unchanged project) still writes it once.
	onDisk bool
	// pending is the write-ahead journal; a save commits the entries whose
	// result this snapshot holds.
	pending *pendingJournal
	// legacy carries what a file written before coverage.json held: whether
	// it had a completed-scan receipt, and its recheck list.
	legacy legacySnapshotState
}

type legacySnapshotState struct {
	built   bool
	scope   string
	dirty   []string
	modTime time.Time
}

// scanSnapshotMeta is the optional third gob value of files written by older
// builds: the paths their receipt wanted rechecked.
type scanSnapshotMeta struct {
	GitDirty []string
}

func loadScanSnapshot(root string) *scanSnapshot {
	s := &scanSnapshot{path: filepath.Join(config.GetConfigDir(root), "scan-snapshot.gob"), entries: make(map[string]scanSnapshotEntry)}
	f, err := os.Open(s.path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("Starting without scan snapshot %s: %v", s.path, err)
		}
		return s
	}
	defer f.Close()
	var entries map[string]scanSnapshotEntry
	decoder := gob.NewDecoder(f)
	if err := decoder.Decode(&entries); err != nil {
		log.Printf("Ignoring corrupt scan snapshot %s: %v", s.path, err)
		return s
	}
	if entries != nil {
		s.entries = entries
	}
	s.onDisk = true
	// Old single-project builds saved entries but no git receipt. A named
	// store plus those entries proves saved work, not full coverage.
	if len(entries) > 0 {
		if namedStoreHoldsWork(root) {
			s.legacy.built = true
			if snapshotInfo, err := f.Stat(); err == nil {
				s.legacy.modTime = snapshotInfo.ModTime()
			}
		}
	}
	var receipt GitScanState
	if err := decoder.Decode(&receipt); err != nil {
		return s
	}
	if receipt.HEAD == "" && !receipt.NonGit {
		return s
	}
	s.legacy.built, s.legacy.scope = true, receipt.Scope
	if info, err := f.Stat(); err == nil {
		s.legacy.modTime = info.ModTime()
	}
	var meta scanSnapshotMeta
	if err := decoder.Decode(&meta); err == nil {
		s.legacy.dirty = meta.GitDirty
	}
	return s
}

// namedStoreHoldsWork: a nonempty local index.gob, or a configured Qdrant or
// Postgres store, which keeps its documents outside .grepai (F-832). Entries
// are recorded only after the store accepted them. One small read, no walk.
func namedStoreHoldsWork(root string) bool {
	if info, err := os.Stat(filepath.Join(config.GetConfigDir(root), "index.gob")); err == nil && info.Mode().IsRegular() && info.Size() > 0 {
		return true
	}
	cfg, err := config.Load(root)
	if err != nil {
		return false
	}
	return cfg.Store.Backend == "qdrant" || cfg.Store.Backend == "postgres"
}

func (s *scanSnapshot) get(path string) (scanSnapshotEntry, bool) {
	if s == nil {
		return scanSnapshotEntry{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[path]
	return entry, ok
}

// SetMutationHook notifies the watch owner after snapshot changes. The hook
// runs under the snapshot lock and must not call back into the indexer.
func (idx *Indexer) SetMutationHook(hook func()) {
	if idx == nil || idx.snapshot == nil {
		return
	}
	idx.snapshot.mu.Lock()
	defer idx.snapshot.mu.Unlock()
	idx.snapshot.onMutation = hook
}

func (s *scanSnapshot) markDirty() {
	s.dirty = true
	if s.onMutation != nil {
		s.onMutation()
	}
}

func (s *scanSnapshot) record(file FileInfo, chunks int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := scanSnapshotEntry{ModTime: file.ModTimeNano, Size: file.Size, Hash: file.Hash, Chunks: chunks}
	if old, ok := s.entries[file.Path]; !ok || old != entry {
		s.entries[file.Path] = entry
		s.markDirty()
	}
}

func (s *scanSnapshot) remove(path string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[path]; ok {
		delete(s.entries, path)
		s.markDirty()
	}
}

// Reconcile even partially rebuilt stores, using the existing ListDocuments call.
func (s *scanSnapshot) reconcile(documents map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(documents) == 0 && len(s.entries) > 0 {
		log.Printf("Discarding scan snapshot %s: vector store is empty", s.path)
	}
	for path := range s.entries {
		if !documents[path] {
			delete(s.entries, path)
			s.markDirty()
		}
	}
}

func (s *scanSnapshot) save(force bool, beforeSave ...func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Every record() ran under this lock, so each entry resolved by now has
	// its result in s.entries.
	var resolved map[string]uint64
	if s.pending != nil {
		resolved = s.pending.resolved()
	}
	if !s.dirty {
		// Nothing to write: those paths were verified unchanged, so the saved
		// snapshot and store already describe them.
		return s.pending.commit(resolved)
	}
	if !force && time.Since(s.lastSave) < scanSnapshotInterval {
		return nil
	}
	// Local stores must be durable before the cache can claim these files
	// are indexed. Otherwise a crash can leave a new snapshot over an old,
	// nonempty vector store.
	for _, persist := range beforeSave {
		if err := persist(); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), ".scan-snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	encoder := gob.NewEncoder(f)
	if err := encoder.Encode(s.entries); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), s.path); err != nil {
		return err
	}
	s.dirty = false
	s.onDisk = true
	s.lastSave = time.Now()
	// Only now are the document and its snapshot entry both durable.
	return s.pending.commit(resolved)
}

// PersistScanSnapshot coalesces event writes; force flushes after scans and on
// periodic persistence/shutdown, including a final event inside the interval.
func (idx *Indexer) PersistScanSnapshot(ctx context.Context, force bool) error {
	if idx == nil || idx.snapshot == nil {
		return nil
	}
	if err := idx.snapshot.save(force, func() error { return idx.store.Persist(ctx) }); err != nil {
		return fmt.Errorf("persist scan snapshot: %w", err)
	}
	if err := idx.coverage.syncPending(); err != nil {
		return fmt.Errorf("save coverage record: %w", err)
	}
	return nil
}

// WriteScanSnapshot persists the snapshot after a completed scan, writing the
// file even when the scan changed nothing but no file exists yet, so an empty
// project has a saved snapshot too.
func (idx *Indexer) WriteScanSnapshot(ctx context.Context) error {
	if idx == nil || idx.snapshot == nil {
		return nil
	}
	idx.snapshot.mu.Lock()
	if !idx.snapshot.onDisk {
		idx.snapshot.dirty = true
	}
	idx.snapshot.mu.Unlock()
	return idx.PersistScanSnapshot(ctx, true)
}
