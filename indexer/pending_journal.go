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

// PendingToken names one admission generation of a journaled path. The zero
// value matches nothing.
type PendingToken uint64

type pendingEntry struct {
	// gen changes each time the path is admitted again.
	gen uint64
	// resolved is the sequence at which the update was applied; 0 means
	// unresolved. It keeps a commit from clearing an entry that was admitted
	// or resolved again after the snapshot it belongs to was captured.
	resolved uint64
}

// pendingJournal is the write-ahead list of paths a live event named whose
// index update is not yet durable. A path is appended, and synced, when the
// watcher accepts its event: before it waits in any queue. It leaves the file
// only after the scan snapshot holding its result (and the store behind it)
// was saved. A crash in between leaves the path here, and the next start
// rechecks exactly these paths: no scan is needed to find them.
type pendingJournal struct {
	mu      sync.Mutex
	path    string
	entries map[string]pendingEntry
	gen     uint64
	seq     uint64
	// repair: the file may end in a torn line. The next write replaces the
	// whole file, so no new line is glued to the torn one.
	repair bool
	// appendFile and syncDir are test seams for the durable writes.
	appendFile func(path string, data []byte) error
	syncDir    func(dir string) error
	// beforeCapture is a test seam: it runs before admitUnder reads the
	// entries, while the caller still holds the snapshot lock.
	beforeCapture func()
}

func pendingJournalPath(root string) string {
	return filepath.Join(config.GetConfigDir(root), "pending-paths")
}

func loadPendingJournal(root string) *pendingJournal {
	j := &pendingJournal{path: pendingJournalPath(root), entries: make(map[string]pendingEntry), appendFile: appendDurable, syncDir: syncDir}
	paths, err := readPendingPaths(root)
	if err != nil {
		log.Printf("Warning: cannot read pending changes %s: %v", j.path, err)
		// Only parsed bytes prove corruption; an I/O failure must not
		// cause a later admission to replace unread existing entries.
		j.repair = paths != nil
	}
	for p := range paths {
		j.gen++
		j.entries[p] = pendingEntry{gen: j.gen}
	}
	return j
}

// readPendingPaths is the disk reader shared by startup and external coverage.
// A single open reads either side of atomic replacement. An append may end in
// a partial record: return the valid paths for startup repair, but also an
// error so external coverage never reports a partial count as complete.
func readPendingPaths(root string) (map[string]struct{}, error) {
	path := pendingJournalPath(root)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	paths := make(map[string]struct{})
	var parseErr error
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		parseErr = fmt.Errorf("read %s: incomplete final pending record", path)
	}
	for n, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		p, err := strconv.Unquote(line)
		if err != nil || p == "" {
			if parseErr == nil {
				parseErr = fmt.Errorf("read %s: invalid pending record at line %d", path, n+1)
			}
			continue
		}
		paths[p] = struct{}{}
	}
	return paths, parseErr
}

// appendDurable appends data and syncs it. A new file's folder entry is
// synced too, or a power loss could drop the whole file.
func appendDurable(path string, data []byte) error {
	_, statErr := os.Lstat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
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
	if created {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

// admit journals paths an accepted event named. Every path gets a new
// generation and loses its resolution, so a completion that started earlier
// cannot clear it. Paths not yet in the file are written in one synced
// append. On error those paths are not journaled; known paths keep their new
// generation.
func (j *pendingJournal) admit(paths []string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.admitLocked(paths)
}

// admitUnder admits paths plus every entry already journaled inside one of
// dirs, in one step. The caller holds the snapshot lock, so no completion
// can be committed between its snapshot read and this one.
func (j *pendingJournal) admitUnder(paths, dirs []string) error {
	if j.beforeCapture != nil {
		j.beforeCapture()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for p := range j.entries {
		if underAnyDir(p, dirs) {
			paths = append(paths, p)
		}
	}
	return j.admitLocked(paths)
}

// under lists the journaled paths inside dir.
func (j *pendingJournal) under(dir string) []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	var paths []string
	for p := range j.entries {
		if underAnyDir(p, []string{dir}) {
			paths = append(paths, p)
		}
	}
	return paths
}

func underAnyDir(path string, dirs []string) bool {
	for _, dir := range dirs {
		if strings.HasPrefix(path, filepath.Clean(dir)+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func (j *pendingJournal) admitLocked(paths []string) error {
	var fresh []string
	for _, p := range paths {
		if p == "" {
			continue
		}
		j.gen++
		if _, known := j.entries[p]; known {
			j.entries[p] = pendingEntry{gen: j.gen}
			continue
		}
		fresh = append(fresh, p)
		// Claimed now so a repeat inside this batch is not written twice;
		// withdrawn below if the write fails.
		j.entries[p] = pendingEntry{gen: j.gen}
	}
	if len(fresh) == 0 {
		return nil
	}
	var err error
	if j.repair {
		if err = j.rewriteLocked(); err == nil {
			j.repair = false
		}
	} else {
		var data strings.Builder
		for _, p := range fresh {
			data.WriteString(strconv.Quote(p))
			data.WriteByte('\n')
		}
		if err = j.appendFile(j.path, []byte(data.String())); err != nil {
			// Part of the append may be on disk.
			j.repair = true
		}
	}
	if err != nil {
		for _, p := range fresh {
			delete(j.entries, p)
		}
		return err
	}
	return nil
}

// begin is called by the writer before it reads the path. It returns the
// generation the coming result will cover and withdraws any earlier
// resolution. A path no event admitted (a replay, or an admission whose
// journal write failed) is journaled here.
func (j *pendingJournal) begin(path string) (PendingToken, error) {
	j.mu.Lock()
	if entry, known := j.entries[path]; known {
		entry.resolved = 0
		j.entries[path] = entry
		j.mu.Unlock()
		return PendingToken(entry.gen), nil
	}
	j.mu.Unlock()
	if err := j.admit([]string{path}); err != nil {
		return 0, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return PendingToken(j.entries[path].gen), nil
}

// resolve marks a path's index update as applied in memory, unless the path
// was admitted again after token was taken. It stays in the file until commit.
func (j *pendingJournal) resolve(path string, token PendingToken) {
	j.mu.Lock()
	defer j.mu.Unlock()
	entry, known := j.entries[path]
	if !known || token == 0 || entry.gen != uint64(token) {
		return
	}
	j.seq++
	entry.resolved = j.seq
	j.entries[path] = entry
}

// dismiss resolves a path at its current generation without journaling it:
// the writer decided there is nothing to apply (the rules exclude it now).
func (j *pendingJournal) dismiss(path string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if entry, known := j.entries[path]; known {
		j.seq++
		entry.resolved = j.seq
		j.entries[path] = entry
	}
}

// resolved returns the entries whose update was applied, with the sequence
// each was resolved at.
func (j *pendingJournal) resolved() map[string]uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out map[string]uint64
	for p, entry := range j.entries {
		if entry.resolved != 0 {
			if out == nil {
				out = make(map[string]uint64)
			}
			out[p] = entry.resolved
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
		if entry, known := j.entries[p]; known && entry.resolved == seq {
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
		j.repair = false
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
	if err := os.Rename(f.Name(), j.path); err != nil {
		return err
	}
	// The replacement is durable only once the folder entry is. Until then
	// the next write must replace and sync again.
	if err := j.syncDir(filepath.Dir(j.path)); err != nil {
		j.repair = true
		return err
	}
	j.repair = false
	return nil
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
			j.gen++
			j.entries[p] = pendingEntry{gen: j.gen}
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
// event waiting for or held by the writer, a failed embed, or entries left
// by a crash. A
// path that was applied and only waits for the next snapshot save is not
// counted: the index already holds it.
func (j *pendingJournal) unresolved() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	n := 0
	for _, entry := range j.entries {
		if entry.resolved == 0 {
			n++
		}
	}
	return n
}

// JournalPending records that an accepted live event named this path. The
// path stays journaled until its result is durably saved.
func (idx *Indexer) JournalPending(path string) error {
	return idx.JournalPendingBatch([]string{path})
}

// JournalPendingBatch journals every path of one admission batch with a
// single synced write. It must return before any of them waits in a queue.
func (idx *Indexer) JournalPendingBatch(paths []string) error {
	if err := idx.pending.admit(paths); err != nil {
		return fmt.Errorf("journal %d pending change(s): %w", len(paths), err)
	}
	return nil
}

// JournalAccepted journals one admission batch: the named files, plus every
// file known inside a removed folder. Known means indexed (the snapshot) or
// already journaled: a file being indexed right now has left the snapshot
// and is found only in the journal. Both are read and the batch is admitted
// under the snapshot lock, the order a snapshot save uses, so a completion
// cannot be saved and committed in between and clear a file unseen. Memory
// only; no folder is listed.
func (idx *Indexer) JournalAccepted(files, removedDirs []string) error {
	if len(removedDirs) == 0 {
		return idx.JournalPendingBatch(files)
	}
	idx.snapshot.mu.Lock()
	defer idx.snapshot.mu.Unlock()
	paths := append([]string{}, files...)
	var indexed []string
	for p := range idx.snapshot.entries {
		if underAnyDir(p, removedDirs) {
			indexed = append(indexed, p)
		}
	}
	sort.Strings(indexed)
	if err := idx.pending.admitUnder(append(paths, indexed...), removedDirs); err != nil {
		return fmt.Errorf("journal pending change(s) for %d file(s) and %d removed folder(s): %w", len(files), len(removedDirs), err)
	}
	return nil
}

// BeginPending is called by the writer before it reads a path. The token it
// returns resolves the path only if no later event names it meanwhile.
func (idx *Indexer) BeginPending(path string) (PendingToken, error) {
	token, err := idx.pending.begin(path)
	if err != nil {
		return 0, fmt.Errorf("journal pending change %s: %w", path, err)
	}
	return token, nil
}

// ResolvePending marks a journaled path as applied: indexed, removed, or
// verified unchanged. A path admitted again since token was taken stays
// pending. It leaves the journal file with the next snapshot save.
func (idx *Indexer) ResolvePending(path string, token PendingToken) {
	idx.pending.resolve(path, token)
}

// DismissPending resolves a journaled path the writer has nothing to do for.
func (idx *Indexer) DismissPending(path string) { idx.pending.dismiss(path) }

// PendingPaths lists the journaled paths a start must recheck.
func (idx *Indexer) PendingPaths() []string { return idx.pending.list() }
