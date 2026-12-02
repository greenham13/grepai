package indexer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/yoanbernabeu/grepai/config"
)

// GitScanState describes the work tree at a completed scan. Dirty porcelain
// lists paths, not contents: a second edit can leave it unchanged, so the
// startup plan rechecks every path git reported dirty at either scan.
// NonGit marks a completed scan of a root that is not a git work tree.
type GitScanState struct {
	HEAD         string
	StatusHash   string
	IndexModTime int64
	IndexSize    int64
	Clean        bool
	Scope        string
	NonGit       bool
}

// SetReconciliationScope binds the receipt to the caller's scan configuration.
// Set it before starting the event writer or reconciliation worker.
func (idx *Indexer) SetReconciliationScope(scope string) { idx.reconcileScope = scope }

// gitProbeTimeout bounds one git command. The old 2 s limit killed `git
// status` on large repositories under load, which forced a full walk (far
// more work than the probe); GREPAI_GIT_PROBE_TIMEOUT overrides.
func gitProbeTimeout() time.Duration {
	if value := os.Getenv("GREPAI_GIT_PROBE_TIMEOUT"); value != "" {
		if d, err := time.ParseDuration(value); err == nil && d > 0 {
			return d
		}
	}
	return 60 * time.Second
}

func ReadGitScanState(ctx context.Context, root string) (GitScanState, error) {
	state, _, err := readGitScanState(ctx, root)
	return state, err
}

// readGitScanState also returns every path `git status` reports (untracked
// files listed one by one; both sides of a rename). A root that is not a git
// work tree returns errNotGitRepo.
func readGitScanState(ctx context.Context, root string) (GitScanState, []string, error) {
	ctx, cancel := context.WithTimeout(ctx, gitProbeTimeout())
	defer cancel()
	run := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", root}, args...)...)
		// status must not refresh/write the index during this read-only probe.
		cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
		cmd.WaitDelay = 100 * time.Millisecond
		return cmd.Output()
	}
	if _, err := os.Stat(root); err != nil {
		return GitScanState{}, nil, err
	}
	out, err := run("rev-parse", "--is-inside-work-tree", "--show-prefix")
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if err != nil || len(lines) == 0 || lines[0] != "true" {
		if ctx.Err() != nil {
			return GitScanState{}, nil, ctx.Err()
		}
		var exitErr *exec.ExitError
		if err == nil || errors.As(err, &exitErr) {
			return GitScanState{}, nil, errNotGitRepo
		}
		return GitScanState{}, nil, err
	}
	prefix := ""
	if len(lines) > 1 {
		prefix = lines[1]
	}
	head, err := run("rev-parse", "--verify", "HEAD")
	if err != nil {
		return GitScanState{}, nil, err
	}
	index, err := run("rev-parse", "--git-path", "index")
	if err != nil {
		return GitScanState{}, nil, err
	}
	path := strings.TrimSpace(string(index))
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	before, err := os.Stat(path)
	if err != nil {
		return GitScanState{}, nil, err
	}
	// grepai's own config directory is untracked in every indexed repo (it
	// holds scan-snapshot.gob and friends), so exclude it with one pathspec
	// when it lives inside root. Everything else git reports is a candidate.
	statusArgs := []string{"status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames", "--", "."}
	if rel, err := filepath.Rel(root, config.GetConfigDir(root)); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(filepath.ToSlash(rel), "../") {
		statusArgs = append(statusArgs, ":(exclude)"+filepath.ToSlash(rel))
	}
	status, err := run(statusArgs...)
	if err != nil {
		return GitScanState{}, nil, err
	}
	after, err := os.Stat(path)
	if err != nil {
		return GitScanState{}, nil, err
	}
	if before.ModTime() != after.ModTime() || before.Size() != after.Size() {
		return GitScanState{}, nil, fmt.Errorf("git index changed during probe")
	}
	state := GitScanState{HEAD: strings.TrimSpace(string(head)), StatusHash: fmt.Sprintf("%x", sha256.Sum256(status)), IndexModTime: after.ModTime().UnixNano(), IndexSize: after.Size(), Clean: len(status) == 0}
	return state, porcelainPaths(status, prefix), nil
}

// porcelainPaths parses `status --porcelain=v1 -z --no-renames` entries
// ("XY path"). Porcelain paths are relative to the repository top level;
// prefix (rev-parse --show-prefix) makes them relative to root.
func porcelainPaths(status []byte, prefix string) []string {
	var paths []string
	for _, entry := range splitNUL(status) {
		if len(entry) < 4 {
			continue
		}
		p := entry[3:]
		if prefix != "" {
			if !strings.HasPrefix(p, prefix) {
				continue
			}
			p = strings.TrimPrefix(p, prefix)
		}
		paths = append(paths, p)
	}
	return paths
}

// CompleteGitScan only grants a receipt when git stayed stable for the whole
// scan. Callers must not call it after a partial or failed scan. A root that
// is not a git work tree gets a NonGit receipt bound to the scan scope.
func (idx *Indexer) CompleteGitScan(ctx context.Context, before GitScanState) error {
	after, dirty, err := readGitScanState(ctx, idx.root)
	switch {
	case errors.Is(err, errNotGitRepo) && before.NonGit:
		after = GitScanState{NonGit: true}
	case err != nil || before.HEAD == "" || before != after:
		return idx.WriteScanSnapshot(ctx)
	}
	idx.snapshot.mu.Lock()
	after.Scope = idx.reconciliationScope()
	idx.snapshot.gitState = after
	idx.snapshot.gitDirty = make(map[string]struct{}, len(dirty))
	for _, p := range dirty {
		idx.snapshot.gitDirty[p] = struct{}{}
	}
	idx.snapshot.markDirty()
	idx.snapshot.mu.Unlock()
	return idx.WriteScanSnapshot(ctx)
}

// ReadScanStart records git state before a walk, for CompleteGitScan.
func ReadScanStart(ctx context.Context, root string) GitScanState {
	state, _, err := readGitScanState(ctx, root)
	if errors.Is(err, errNotGitRepo) {
		return GitScanState{NonGit: true}
	}
	return state
}
