package indexer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// StartupPlanKind says what a watcher start does for one project. No kind
// lets a start decide on its own to scan: a build happens only when the
// caller was explicitly asked for one.
type StartupPlanKind int

const (
	// StartupNone: nothing saved names work. No file is touched.
	StartupNone StartupPlanKind = iota
	// StartupPaths: recheck only the journaled paths.
	StartupPaths
	// StartupBuild: the explicit build the caller requested.
	StartupBuild
)

// StartupPlan is the per-project startup decision. It is made from saved
// state alone: the coverage record and the pending journal. It runs no git
// command, lists no folder and reads nothing from the store.
type StartupPlan struct {
	Kind   StartupPlanKind
	Paths  []string
	Reason string
}

// PlanStartup decides what a watcher start does. rebuild is true only when
// the user explicitly asked to build or rescan this project. Without it an
// unbuilt project stays unbuilt and a built one replays its journal.
func (idx *Indexer) PlanStartup(rebuild bool) StartupPlan {
	if rebuild {
		return StartupPlan{Kind: StartupBuild, Reason: "explicit rescan"}
	}
	if !idx.Coverage().Built {
		return StartupPlan{Kind: StartupNone, Reason: "not built"}
	}
	if paths := idx.PendingPaths(); len(paths) > 0 {
		return StartupPlan{Kind: StartupPaths, Paths: paths, Reason: "saved changes"}
	}
	return StartupPlan{Kind: StartupNone}
}

// ApplyRuleFileChange handles a live event on one .gitignore or .grepaiignore:
// it re-reads that file, drops every indexed file the new rules exclude
// (decided from the saved snapshot, no file is read), and records that files
// the new rules include cannot be found without an explicit rescan. remove
// deletes one path from every index the caller keeps.
func (idx *Indexer) ApplyRuleFileChange(rel string, remove func(path string) error) (int, error) {
	changed, err := idx.scanner.ignore.ReloadRuleFile(rel)
	if err != nil {
		return 0, fmt.Errorf("reload %s: %w", filepath.ToSlash(rel), err)
	}
	if !changed {
		return 0, nil
	}
	removed, err := idx.PruneExcluded(remove)
	if err != nil {
		return removed, err
	}
	return removed, idx.AddCoverageGap(GapIgnoreRulesChanged, fmt.Sprintf("%s changed; files it newly includes are not indexed until an explicit rescan", filepath.ToSlash(rel)))
}

// PruneExcluded removes every indexed file the current rules and path policy
// exclude. It decides from the saved snapshot's paths: no file is read.
func (idx *Indexer) PruneExcluded(remove func(path string) error) (int, error) {
	idx.snapshot.mu.Lock()
	paths := make([]string, 0, len(idx.snapshot.entries))
	for p := range idx.snapshot.entries {
		paths = append(paths, p)
	}
	idx.snapshot.mu.Unlock()
	sort.Strings(paths)
	removed := 0
	for _, p := range paths {
		allowed, err := idx.scanner.AllowsPath(p)
		if err != nil {
			return removed, err
		}
		if allowed {
			continue
		}
		if err := remove(p); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// maxGapDetailPaths bounds how many kept paths one gap detail names.
const maxGapDetailPaths = 10

// DirRemoval is the outcome of ApplyDirRemoval.
type DirRemoval struct {
	// Removed: indexed paths proven gone and dropped from every index.
	Removed int
	// Kept: indexed paths left in place because they could not be proven
	// gone. Each is named in the coverage gap.
	Kept []string
	// Failed: proven-gone paths whose removal failed. They stay journaled
	// and are retried at the next start.
	Failed int
}

// ApplyDirRemoval settles the indexed files under a watched directory that
// was removed or moved out. The paths come from the saved snapshot: no
// folder is listed. Each one is dropped only when Lstat proves it absent;
// one that exists again or cannot be checked is kept and disclosed as a
// GapRemovedDirUnverified gap. remove deletes one path from every index the
// caller keeps; each removal is journaled first so a crash replays it.
func (idx *Indexer) ApplyDirRemoval(dir string, remove func(path string) error) (DirRemoval, error) {
	var result DirRemoval
	var firstErr error
	var uncertain []string
	if _, err := os.Lstat(filepath.Join(idx.root, dir)); err == nil {
		uncertain = append(uncertain, fmt.Sprintf("%s exists again; what is inside it now is not indexed until an explicit rescan", filepath.ToSlash(dir)))
	} else if !errors.Is(err, os.ErrNotExist) {
		uncertain = append(uncertain, fmt.Sprintf("%s could not be checked: %v", filepath.ToSlash(dir), err))
	}
	// Kept paths were journaled when the folder event was accepted. They are
	// resolved only once the gap that discloses them is saved.
	keptTokens := make(map[string]PendingToken)
	for _, known := range idx.knownPathsUnder(dir) {
		rel := known.path
		// Taken before the path is checked, so an event that names it from
		// here on keeps it pending.
		token, journalErr := idx.BeginPending(rel)
		if journalErr != nil {
			// Without the journal a crash mid-removal would leave the entry
			// with nothing to replay it; keep it and disclose it instead.
			result.Kept = append(result.Kept, rel)
			uncertain = append(uncertain, fmt.Sprintf("%s could not be journaled: %v", filepath.ToSlash(rel), journalErr))
			continue
		}
		_, err := os.Lstat(filepath.Join(idx.root, rel))
		if !known.indexed && !errors.Is(err, os.ErrNotExist) {
			// Journaled but never indexed (being retried): nothing to keep
			// or drop here. It stays pending for its own replay.
			continue
		}
		if err == nil {
			result.Kept = append(result.Kept, rel)
			keptTokens[rel] = token
			uncertain = append(uncertain, filepath.ToSlash(rel)+" still exists")
			continue
		}
		// Only "no such file" proves absence. ENOTDIR, permission and IO
		// errors leave the entry in place.
		if !errors.Is(err, os.ErrNotExist) {
			result.Kept = append(result.Kept, rel)
			keptTokens[rel] = token
			uncertain = append(uncertain, fmt.Sprintf("%s could not be checked: %v", filepath.ToSlash(rel), err))
			continue
		}
		if err := remove(rel); err != nil {
			result.Failed++
			if firstErr == nil {
				firstErr = fmt.Errorf("remove %s: %w", filepath.ToSlash(rel), err)
			}
			continue
		}
		idx.ResolvePending(rel, token)
		result.Removed++
	}
	if len(uncertain) > 0 {
		listed := uncertain
		if len(listed) > maxGapDetailPaths {
			listed = append(listed[:maxGapDetailPaths:maxGapDetailPaths], fmt.Sprintf("and %d more", len(uncertain)-maxGapDetailPaths))
		}
		detail := fmt.Sprintf("%s was removed or moved out while watching; kept index entries not proven gone: %s", filepath.ToSlash(dir), strings.Join(listed, "; "))
		if err := idx.AddCoverageGap(GapRemovedDirUnverified, detail); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return result, firstErr
		}
	}
	for rel, token := range keptTokens {
		idx.ResolvePending(rel, token)
	}
	return result, firstErr
}

type knownPath struct {
	path string
	// indexed: the snapshot holds it. Otherwise it is only journaled.
	indexed bool
}

// knownPathsUnder lists, sorted, the paths inside dir that the snapshot or
// the pending journal names. It reads memory only; no folder is listed.
func (idx *Indexer) knownPathsUnder(dir string) []knownPath {
	if idx.snapshot == nil {
		return nil
	}
	known := make(map[string]bool)
	idx.snapshot.mu.Lock()
	for p := range idx.snapshot.entries {
		if underAnyDir(p, []string{dir}) {
			known[p] = true
		}
	}
	for _, p := range idx.pending.under(dir) {
		if !known[p] {
			known[p] = false
		}
	}
	idx.snapshot.mu.Unlock()
	paths := make([]knownPath, 0, len(known))
	for p, indexed := range known {
		paths = append(paths, knownPath{path: p, indexed: indexed})
	}
	sort.Slice(paths, func(i, j int) bool { return paths[i].path < paths[j].path })
	return paths
}

// IsRuleFile reports whether a path is a .gitignore or .grepaiignore.
func IsRuleFile(rel string) bool { return isRuleFile(rel) }

// ReconcilePaths rechecks the listed paths: each is indexed, kept or removed
// exactly as a full walk would decide for it, and no other file is read.
// A path whose update succeeded is resolved in the pending journal; one that
// failed stays journaled. apply and onFile follow ReconcileWithDocuments.
func (idx *Indexer) ReconcilePaths(ctx context.Context, paths []string, apply func(func() error) error, onFile func(string, *FileMeta, bool) error) (*IndexStats, error) {
	start := time.Now()
	stats := &IndexStats{}
	failures := 0
	for _, rel := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rel := rel
		failedBefore := stats.FilesFailed
		var token PendingToken
		err := apply(func() error {
			// Taken on the writer, before the file is read: a live event
			// that names the path from here on keeps it pending.
			var journalErr error
			if token, journalErr = idx.BeginPending(rel); journalErr != nil {
				// The path is still rechecked; it just has no entry to clear.
				log.Printf("Warning: %v", journalErr)
			}
			keep, err := idx.scanner.ShouldIndexChecked(rel)
			if err != nil {
				return err
			}
			if !keep {
				if _, indexed := idx.snapshot.get(rel); !indexed {
					return nil
				}
				if err := idx.RemoveFile(ctx, rel); err != nil {
					return err
				}
				stats.FilesRemoved++
				if onFile != nil {
					return onFile(rel, nil, true)
				}
				return nil
			}
			info, err := os.Stat(filepath.Join(idx.root, rel))
			if err != nil {
				return err
			}
			meta := FileMeta{Path: rel, Size: info.Size(), ModTime: info.ModTime().Unix(), ModTimeNano: info.ModTime().UnixNano()}
			return idx.reconcileFile(ctx, meta, stats, &failures, onFile)
		})
		if err != nil {
			return nil, err
		}
		if stats.FilesFailed == failedBefore {
			idx.ResolvePending(rel, token)
		}
	}
	stats.Duration = time.Since(start)
	return stats, nil
}

// reconcileFile indexes one enumerated file when its saved state differs.
// Runs inside apply. Shared by the walk and the path-only reconcile.
func (idx *Indexer) reconcileFile(ctx context.Context, meta FileMeta, stats *IndexStats, consecutiveFailures *int, onFile func(string, *FileMeta, bool) error) error {
	decision, err := idx.decideFileScanChecked(ctx, meta, true)
	if err != nil {
		return err
	}
	if decision.file != nil {
		chunks, err := idx.IndexFile(ctx, *decision.file)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			// One unembeddable file (e.g. a line longer than the model context)
			// must not abort the walk; the full scan skips it the same way.
			// Symbols do not depend on embeddings, so onFile still runs.
			log.Printf("Failed to index %s: %v", meta.Path, err)
			stats.FilesFailed++
			*consecutiveFailures++
			// Many failures in a row means the embedder or store is down,
			// not one bad file: stop instead of paying retries per file.
			if *consecutiveFailures >= maxConsecutiveReconcileFailures {
				return fmt.Errorf("reconcile stopped after %d files failed in a row: %w", *consecutiveFailures, err)
			}
		} else {
			*consecutiveFailures = 0
			stats.FilesIndexed++
			stats.ChunksCreated += chunks
		}
	} else {
		stats.FilesSkipped++
	}
	if onFile != nil {
		return onFile(meta.Path, &meta, decision.file != nil)
	}
	return nil
}

// IndexedFileCount is the number of files the scan snapshot holds.
func (idx *Indexer) IndexedFileCount() int {
	if idx == nil || idx.snapshot == nil {
		return 0
	}
	idx.snapshot.mu.Lock()
	defer idx.snapshot.mu.Unlock()
	return len(idx.snapshot.entries)
}
