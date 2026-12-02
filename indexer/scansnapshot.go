package indexer

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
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
	gitState   GitScanState
	// gitDirty is the receipt's journal: paths git reported dirty at the
	// receipt's scan plus every path a live event changed since. A later
	// start rechecks exactly these (porcelain names paths, not contents, and
	// a live edit reverted while no watcher ran leaves git clean).
	gitDirty map[string]struct{}
	// onDisk is false until the file exists, so a completed scan that changed
	// nothing (an empty or unchanged project) still writes it once.
	onDisk bool
}

// scanSnapshotMeta is the optional third gob value; older files end before it.
type scanSnapshotMeta struct {
	GitDirty []string
}

func loadScanSnapshot(root string) *scanSnapshot {
	s := &scanSnapshot{path: filepath.Join(config.GetConfigDir(root), "scan-snapshot.gob"), entries: make(map[string]scanSnapshotEntry)}
	f, err := os.Open(s.path)
	if err != nil {
		log.Printf("Starting without scan snapshot %s: %v", s.path, err)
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
	if err := decoder.Decode(&s.gitState); err != nil {
		if !errors.Is(err, io.EOF) {
			log.Printf("Ignoring git scan state %s: %v", s.path, err)
		}
		s.gitState = GitScanState{}
		return s
	}
	var meta scanSnapshotMeta
	if err := decoder.Decode(&meta); err != nil {
		// A receipt without its dirty list cannot say which paths to recheck.
		if !s.gitState.Clean && !s.gitState.NonGit {
			s.gitState = GitScanState{}
		}
		if !errors.Is(err, io.EOF) {
			log.Printf("Ignoring git scan state %s: %v", s.path, err)
			s.gitState = GitScanState{}
		}
		return s
	}
	s.gitDirty = make(map[string]struct{}, len(meta.GitDirty))
	for _, p := range meta.GitDirty {
		s.gitDirty[p] = struct{}{}
	}
	return s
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
		s.journal(file.Path)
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
		s.journal(path)
		delete(s.entries, path)
		s.markDirty()
	}
}

// journal keeps a git receipt valid across a live change by adding the path
// to the receipt's recheck list. A non-git receipt has nothing to recheck
// against, so the live change is simply part of the saved state.
func (s *scanSnapshot) journal(path string) {
	if s.gitState.HEAD == "" {
		if !s.gitState.NonGit {
			s.gitState, s.gitDirty = GitScanState{}, nil
		}
		return
	}
	if s.gitDirty == nil {
		s.gitDirty = make(map[string]struct{})
	}
	s.gitDirty[path] = struct{}{}
}

func (s *scanSnapshot) dirtyList() []string {
	list := make([]string, 0, len(s.gitDirty))
	for p := range s.gitDirty {
		list = append(list, p)
	}
	sort.Strings(list)
	return list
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
			s.gitState, s.gitDirty = GitScanState{}, nil
			delete(s.entries, path)
			s.markDirty()
		}
	}
}

func (s *scanSnapshot) save(force bool, beforeSave ...func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty || (!force && time.Since(s.lastSave) < scanSnapshotInterval) {
		return nil
	}
	// Local stores must be durable before the cache can claim these files
	// are indexed. Otherwise a crash can leave a new snapshot over an old,
	// nonempty vector store, which ListDocuments cannot detect.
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
	if err := encoder.Encode(s.gitState); err != nil {
		_ = f.Close()
		return err
	}
	if err := encoder.Encode(scanSnapshotMeta{GitDirty: s.dirtyList()}); err != nil {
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
	return nil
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
	return nil
}

// WriteScanSnapshot persists the snapshot after a completed scan, writing the
// file even when the scan changed nothing but no file exists yet: without it
// an empty project logs "Starting without scan snapshot" and walks on every
// start.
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
