package indexer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// StartupPlanKind says how much of a project a watcher start must look at.
type StartupPlanKind int

const (
	// StartupSkip: saved state proves nothing changed; no file is touched.
	StartupSkip StartupPlanKind = iota
	// StartupPaths: only the listed paths can differ from the saved state.
	StartupPaths
	// StartupFull: saved state cannot bound the change; walk the project.
	StartupFull
)

// StartupPlan is the per-project startup decision, made from the scan
// snapshot, its git receipt and journal, git's own HEAD/status, and the
// shared store listing. Reason explains a full walk in the log.
type StartupPlan struct {
	Kind   StartupPlanKind
	Paths  []string
	HEAD   string
	Reason string
}

// maxStartupPaths bounds a path-only reconcile; beyond it a walk is cheaper
// than one apply round-trip per path.
const maxStartupPaths = 20000

// PlanStartupReconcile decides what a watcher start must check. Candidates
// are the receipt's journal (paths dirty at the last scan plus paths changed
// live since), the paths git reports dirty now, and files changed between
// the receipt's HEAD and the current HEAD. Every other file is byte-for-byte
// what git had at the receipt, which the snapshot already describes.
// list supplies the project's documents (relative paths) from the store.
func (idx *Indexer) PlanStartupReconcile(ctx context.Context, list func(context.Context) ([]string, error)) StartupPlan {
	full := func(format string, args ...any) StartupPlan {
		return StartupPlan{Kind: StartupFull, Reason: fmt.Sprintf(format, args...)}
	}
	// Git does not report edits to files re-included from ignored trees.
	if idx.scanner.ignore.HasGrepaiNegations() {
		return full(".grepaiignore re-includes gitignored paths")
	}
	s := idx.snapshot
	s.mu.Lock()
	previous := s.gitState
	journal := s.dirtyList()
	s.mu.Unlock()
	if previous.HEAD == "" && !previous.NonGit {
		return full("no completed scan receipt")
	}
	if previous.Scope != idx.reconciliationScope() {
		return full("scan rules changed")
	}
	current, dirty, err := readGitScanState(ctx, idx.root)
	switch {
	case errors.Is(err, errNotGitRepo):
		if !previous.NonGit {
			return full("project is no longer a git work tree")
		}
		// Not a git work tree: the saved snapshot is the only record. Live
		// events keep it current while a watcher runs.
		if reason := idx.membershipGap(ctx, list); reason != "" {
			return full("%s", reason)
		}
		return StartupPlan{Kind: StartupSkip}
	case err != nil:
		return full("git probe failed: %v", err)
	case previous.NonGit:
		return full("project became a git work tree")
	}
	candidates := map[string]struct{}{}
	for _, p := range journal {
		candidates[p] = struct{}{}
	}
	for _, p := range dirty {
		candidates[p] = struct{}{}
	}
	if current.HEAD != previous.HEAD {
		changed, err := gitChangedPaths(ctx, idx.root, previous.HEAD, current.HEAD)
		if err != nil {
			return full("cannot diff %s..%s: %v", short(previous.HEAD), short(current.HEAD), err)
		}
		for _, p := range changed {
			candidates[p] = struct{}{}
		}
	}
	if len(candidates) > maxStartupPaths {
		return full("%d changed paths", len(candidates))
	}
	paths := make([]string, 0, len(candidates))
	for p := range candidates {
		paths = append(paths, filepath.FromSlash(strings.TrimSuffix(p, "/")))
	}
	sort.Strings(paths)
	for _, p := range paths {
		// A nested repository or submodule shows as one folder entry.
		if info, err := os.Lstat(filepath.Join(idx.root, p)); err == nil && info.IsDir() {
			return full("nested repository %s changed", filepath.ToSlash(p))
		}
		if isRuleFile(p) && idx.ruleFileChanged(p) {
			changed, err := idx.scanner.ignore.RefreshRuleFiles()
			if err != nil {
				return full("reload ignore rules: %v", err)
			}
			if changed {
				return full("ignore rules changed (%s)", filepath.ToSlash(p))
			}
		}
	}
	// Drop candidates whose saved state already matches: an unindexable path
	// the snapshot does not hold, or a file whose stat equals its entry.
	// What remains is real work; an unchanged dirty tree becomes a skip.
	pending := paths[:0]
	for _, p := range paths {
		keep, err := idx.scanner.ShouldIndexChecked(p)
		if err != nil {
			return full("check %s: %v", filepath.ToSlash(p), err)
		}
		entry, indexed := s.get(p)
		if !keep && !indexed {
			continue
		}
		if keep && indexed && entry.Chunks > 0 {
			if info, err := os.Stat(filepath.Join(idx.root, p)); err == nil && info.ModTime().UnixNano() == entry.ModTime && info.Size() == entry.Size {
				continue
			}
		}
		pending = append(pending, p)
	}
	paths = pending
	if reason := idx.membershipGap(ctx, list); reason != "" {
		return full("%s", reason)
	}
	if len(paths) == 0 {
		return StartupPlan{Kind: StartupSkip, HEAD: current.HEAD}
	}
	return StartupPlan{Kind: StartupPaths, Paths: paths, HEAD: current.HEAD}
}

// ruleFileChanged compares one rule file git reported with the loaded copy.
func (idx *Indexer) ruleFileChanged(rel string) bool {
	if excluded, err := idx.scanner.ignore.ruleFileExcluded(rel); err != nil || excluded {
		return err != nil
	}
	loaded, ok := idx.scanner.ignore.RuleFile(rel)
	content, err := os.ReadFile(filepath.Join(idx.root, rel))
	if err != nil {
		return ok || !os.IsNotExist(err)
	}
	return !ok || !bytes.Equal(loaded, content)
}

// membershipGap checks the snapshot against the authoritative store: every
// snapshot entry must have a document and vice versa. An emptied or rebuilt
// store therefore always walks. A stale list can only force an extra walk.
func (idx *Indexer) membershipGap(ctx context.Context, list func(context.Context) ([]string, error)) string {
	if list == nil {
		list = idx.store.ListDocuments
	}
	documents, err := list(ctx)
	if err != nil {
		return fmt.Sprintf("list documents: %v", err)
	}
	present := make(map[string]bool, len(documents))
	for _, path := range documents {
		if idx.scanner.ignore.policy != nil {
			excluded, err := idx.scanner.ignore.policyExcluded(path)
			if err != nil || excluded {
				return "path policy excludes an indexed document"
			}
		}
		present[path] = true
	}
	s := idx.snapshot
	s.mu.Lock()
	defer s.mu.Unlock()
	for path, entry := range s.entries {
		if !present[path] || entry.Chunks == 0 {
			return "store is missing snapshot documents"
		}
	}
	if len(s.entries) != len(present) {
		return "store holds documents the snapshot does not"
	}
	return ""
}

// gitChangedPaths lists files that differ between two commits, relative to
// root. It fails when either commit is gone (for example after a gc).
func gitChangedPaths(ctx context.Context, root, from, to string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, gitProbeTimeout())
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "-C", root, "diff", "--name-only", "-z", "--no-renames", "--relative", from, to, "--")
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	cmd.WaitDelay = 100 * time.Millisecond
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return splitNUL(out), nil
}

func short(head string) string {
	if len(head) > 7 {
		return head[:7]
	}
	return head
}

// ReconcilePaths is the path-only startup reconcile: each listed path is
// indexed, kept or removed exactly as a full walk would decide for it, and no
// other file is read. apply and onFile follow ReconcileWithDocuments.
func (idx *Indexer) ReconcilePaths(ctx context.Context, paths []string, apply func(func() error) error, onFile func(string, *FileMeta, bool) error) (*IndexStats, error) {
	start := time.Now()
	stats := &IndexStats{}
	failures := 0
	for _, rel := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rel := rel
		err := apply(func() error {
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

// CanSkipReconciliation reports whether a start may skip this project
// entirely, using the store's own document listing.
func (idx *Indexer) CanSkipReconciliation(ctx context.Context) (string, bool) {
	plan := idx.PlanStartupReconcile(ctx, nil)
	return plan.HEAD, plan.Kind == StartupSkip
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
