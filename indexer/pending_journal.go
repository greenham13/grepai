package indexer

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/yoanbernabeu/grepai/config"
)

// pendingJournal is the write-ahead list of paths a live event named whose
// index update is not yet durable. A path is appended before its file is
// indexed and leaves the file only after the scan snapshot holding its result
// (and the store behind it) was saved. A crash in between leaves the path
// here, and the next start rechecks exactly these paths: no scan is needed to
// find them.
type pendingJournal struct {
	mu   sync.Mutex
	path string
	// entries maps a path to the sequence at which it was resolved; 0 means
	// unresolved. The sequence keeps a commit from clearing an entry that was
	// journaled again after the snapshot it belongs to was captured.
	entries map[string]uint64
	seq     uint64
}

func pendingJournalPath(root string) string {
	return filepath.Join(config.GetConfigDir(root), "pending-paths")
}

func loadPendingJournal(root string) *pendingJournal {
	j := &pendingJournal{path: pendingJournalPath(root), entries: make(map[string]uint64)}
	f, err := os.Open(j.path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("Warning: cannot read pending changes %s: %v", j.path, err)
		}
		return j
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		// A torn last line (crash mid-append) does not unquote; the event it
		// named falls inside the unobserved window the restart records.
		if p, err := strconv.Unquote(line); err == nil && p != "" {
			j.entries[p] = 0
		}
	}
	if err := scanner.Err(); err != nil {
		log.Printf("Warning: cannot read pending changes %s: %v", j.path, err)
	}
	return j
}

// add journals a path before its index update starts.
func (j *pendingJournal) add(path string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, known := j.entries[path]; known {
		// Already on disk; only its resolution is withdrawn.
		j.entries[path] = 0
		return nil
	}
	f, err := os.OpenFile(j.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(strconv.Quote(path) + "\n"); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	j.entries[path] = 0
	return nil
}

// resolve marks a path's index update as applied in memory. It stays in the
// file until commit.
func (j *pendingJournal) resolve(path string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, known := j.entries[path]; known {
		j.seq++
		j.entries[path] = j.seq
	}
}

// resolved returns the entries whose update was applied, with the sequence
// each was resolved at.
func (j *pendingJournal) resolved() map[string]uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out map[string]uint64
	for p, seq := range j.entries {
		if seq != 0 {
			if out == nil {
				out = make(map[string]uint64)
			}
			out[p] = seq
		}
	}
	return out
}

// commit drops the given resolved entries, now durable, and rewrites the file
// with what remains. An entry journaled or resolved again since stays.
func (j *pendingJournal) commit(resolved map[string]uint64) error {
	if j == nil || len(resolved) == 0 {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	dropped := false
	for p, seq := range resolved {
		if j.entries[p] == seq {
			delete(j.entries, p)
			dropped = true
		}
	}
	if !dropped {
		return nil
	}
	return j.rewriteLocked()
}

func (j *pendingJournal) rewriteLocked() error {
	if len(j.entries) == 0 {
		if err := os.Remove(j.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	paths := make([]string, 0, len(j.entries))
	for p := range j.entries {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	f, err := os.CreateTemp(filepath.Dir(j.path), ".pending-paths-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	w := bufio.NewWriter(f)
	for _, p := range paths {
		if _, err := w.WriteString(strconv.Quote(p) + "\n"); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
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
	return os.Rename(f.Name(), j.path)
}

// seed adds paths carried over from an older build's journal and writes the
// file once, so they survive until they are rechecked.
func (j *pendingJournal) seed(paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	added := false
	for _, p := range paths {
		if _, known := j.entries[p]; !known {
			j.entries[p] = 0
			added = true
		}
	}
	if !added {
		return nil
	}
	return j.rewriteLocked()
}

// list returns every journaled path, sorted.
func (j *pendingJournal) list() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	paths := make([]string, 0, len(j.entries))
	for p := range j.entries {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}

// unresolved counts the paths whose index update has not been applied: an
// event still being handled, a failed embed, or entries left by a crash. A
// path that was applied and only waits for the next snapshot save is not
// counted: the index already holds it.
func (j *pendingJournal) unresolved() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	n := 0
	for _, seq := range j.entries {
		if seq == 0 {
			n++
		}
	}
	return n
}

// JournalPending records that a live event named this path, before the index
// is touched. The path stays journaled until its result is durably saved.
func (idx *Indexer) JournalPending(path string) error {
	if err := idx.pending.add(path); err != nil {
		return fmt.Errorf("journal pending change %s: %w", path, err)
	}
	return nil
}

// ResolvePending marks a journaled path as applied: indexed, removed, or
// verified unchanged. It leaves the journal file with the next snapshot save.
func (idx *Indexer) ResolvePending(path string) { idx.pending.resolve(path) }

// PendingPaths lists the journaled paths a start must recheck.
func (idx *Indexer) PendingPaths() []string { return idx.pending.list() }
