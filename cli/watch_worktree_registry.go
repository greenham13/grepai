package cli

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sort"

	"github.com/fsnotify/fsnotify"
	"github.com/yoanbernabeu/grepai/config"
)

// The linked worktrees a project watches are a saved fact. A restart reads
// the registry; `git worktree list` runs only for an explicit rescan or when
// git's own worktree folder reports a change.

func worktreeRegistryPath(projectRoot string) string {
	return filepath.Join(config.GetConfigDir(projectRoot), "worktrees.json")
}

func loadWorktreeRegistry(projectRoot string) ([]string, bool) {
	raw, err := os.ReadFile(worktreeRegistryPath(projectRoot))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("Warning: cannot read worktree registry for %s: %v", projectRoot, err)
		}
		return nil, false
	}
	var worktrees []string
	if err := json.Unmarshal(raw, &worktrees); err != nil {
		log.Printf("Warning: ignoring unreadable worktree registry for %s: %v", projectRoot, err)
		return nil, false
	}
	return worktrees, true
}

func saveWorktreeRegistry(projectRoot string, worktrees []string) error {
	sorted := append([]string{}, worktrees...)
	sort.Strings(sorted)
	raw, err := json.Marshal(sorted)
	if err != nil {
		return err
	}
	return writeFileAtomic(worktreeRegistryPath(projectRoot), append(raw, '\n'))
}

// refreshWorktreeRegistry runs the real discovery and saves its result.
func refreshWorktreeRegistry(projectRoot string) []string {
	worktrees := discoverWorktreesForWatch(projectRoot)
	if _, err := os.Stat(config.GetConfigDir(projectRoot)); err == nil {
		if err := saveWorktreeRegistry(projectRoot, worktrees); err != nil {
			log.Printf("Warning: cannot save worktree registry for %s: %v", projectRoot, err)
		}
	}
	return worktrees
}

// knownWorktreesForWatch returns the linked worktrees a start watches: the
// saved registry, or a fresh discovery when the user asked for a rescan.
// Without either, none: a start does not discover.
func knownWorktreesForWatch(projectRoot string) []string {
	if watchRescan {
		return refreshWorktreeRegistry(projectRoot)
	}
	saved, ok := loadWorktreeRegistry(projectRoot)
	if !ok {
		return nil
	}
	// The opt-out applies to a saved registry too.
	if cfg, err := config.Load(projectRoot); err != nil || !cfg.Watch.WorktreeDiscoveryEnabled() {
		return nil
	}
	worktrees := make([]string, 0, len(saved))
	for _, path := range saved {
		if info, err := os.Stat(path); err == nil && info.IsDir() {
			worktrees = append(worktrees, path)
		}
	}
	return worktrees
}

// gitWorktreeChanges reports when git adds or removes a linked worktree of
// mainRoot. It watches two folders (.git and .git/worktrees); it does not
// poll. A linked worktree (.git is a file) never discovers, so it gets no
// source. The channel is nil when no source can be set up: then the watched
// set stays as it is until the next explicit rescan.
func gitWorktreeChanges(ctx context.Context, mainRoot string) <-chan struct{} {
	gitDir := filepath.Join(mainRoot, ".git")
	if info, err := os.Stat(gitDir); err != nil || !info.IsDir() {
		return nil
	}
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		log.Printf("Warning: worktree changes of %s will not be noticed: %v", mainRoot, err)
		return nil
	}
	if err := fsw.Add(gitDir); err != nil {
		log.Printf("Warning: worktree changes of %s will not be noticed: %v", mainRoot, err)
		_ = fsw.Close()
		return nil
	}
	worktreesDir := filepath.Join(gitDir, "worktrees")
	// Absent until the first `git worktree add`; its creation is seen on gitDir.
	if err := fsw.Add(worktreesDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("Warning: cannot watch %s: %v", worktreesDir, err)
	}
	changes := make(chan struct{}, 1)
	go func() {
		defer fsw.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-fsw.Events:
				if !ok {
					return
				}
				// .git itself changes on every git command; only the
				// worktrees folder and its direct entries matter.
				if event.Name != worktreesDir && filepath.Dir(event.Name) != worktreesDir {
					continue
				}
				if event.Name == worktreesDir && event.Has(fsnotify.Create) {
					if err := fsw.Add(worktreesDir); err != nil {
						log.Printf("Warning: cannot watch %s: %v", worktreesDir, err)
					}
				}
				if !event.Has(fsnotify.Create) && !event.Has(fsnotify.Remove) && !event.Has(fsnotify.Rename) {
					continue
				}
				select {
				case changes <- struct{}{}:
				default:
				}
			case err, ok := <-fsw.Errors:
				if !ok {
					return
				}
				log.Printf("Warning: worktree watch of %s: %v", mainRoot, err)
			}
		}
	}()
	return changes
}
