package cli

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/watcher"
)

type reconcileOperation struct {
	run  func() error
	done chan error
}

// Each project has one writer. Live events have priority over reconciliation
// work; the walk itself and git probes run off this writer, without store locks.
func startWorkspaceProjectWriter(ctx context.Context, fence *watchMutationFence, runtime *workspaceProjectRuntime) watchMutationWorker {
	runtime.reconcileOps = make(chan reconcileOperation)
	return startWatchMutationWorker(ctx, fence, func(ctx context.Context) {
		var events <-chan watcher.FileEvent
		if runtime.watcher != nil {
			events = runtime.watcher.Events()
		}
		handle := func(event watcher.FileEvent) bool {
			err := handleFileEvent(ctx, runtime.idx, runtime.scanner, runtime.extractor,
				runtime.symbolStore, runtime.rpgEncoder, runtime.vectorStore,
				runtime.tracedLanguages, runtime.project.Path, runtime.cfg,
				&runtime.lastConfigWrite, runtime.manager, event, nil, nil, runtime.processor)
			if err != nil {
				fence.reportWorkerError(err)
				return false
			}
			return true
		}
		for {
			if ctx.Err() != nil {
				return
			}
			// Drain live events before admitting each low-priority operation.
			select {
			case event, ok := <-events:
				if !ok {
					events = nil
				} else {
					if !handle(event) {
						return
					}
				}
				continue
			default:
			}
			select {
			case <-ctx.Done():
				return
			case event, ok := <-events:
				if !ok {
					events = nil
				} else {
					if !handle(event) {
						return
					}
				}
			case op := <-runtime.reconcileOps:
				// An event may have arrived alongside the request. Let it go first.
				for events != nil {
					select {
					case event, ok := <-events:
						if !ok {
							events = nil
						} else {
							if !handle(event) {
								return
							}
						}
					default:
						goto drained
					}
					if ctx.Err() != nil {
						return
					}
				}
			drained:
				if ctx.Err() != nil {
					return
				}
				err := op.run()
				// The caller may already have returned on cancellation.
				reportPolicyWalkError(fence, runtime.project.Path, err)
				op.done <- err
			}
		}
	})
}

func (r *workspaceProjectRuntime) applyReconcile(ctx context.Context, run func() error) error {
	op := reconcileOperation{run: run, done: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r.reconcileOps <- op:
	}
	select {
	case <-ctx.Done():
		// The writer may still be inside run. The owner waits for all writers
		// before closing stores; no background writer outlives shutdown.
		return ctx.Err()
	case err := <-op.done:
		return err
	}
}

func reconcileDuration(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		log.Printf("Warning: invalid %s=%q; using %s", name, value, fallback)
		return fallback
	}
	return duration
}

func waitReconcile(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

// runStartupReconciliation is the only workspace startup worker. Plans also
// wait for the grace period: no git processes or index walks block ready.
// Path-only plans run first (they are cheap); full walks follow, paced.
func runStartupReconciliation(ctx context.Context, projects []*workspaceProjectRuntime, delay, pace time.Duration,
	plan func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan,
	walk func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error) {
	if !waitReconcile(ctx, delay) {
		return
	}
	type queued struct {
		project *workspaceProjectRuntime
		plan    indexer.StartupPlan
	}
	var pathsQueue, fullQueue []queued
	skipped := 0
	for _, project := range projects {
		if ctx.Err() != nil {
			return
		}
		p := plan(ctx, project)
		switch p.Kind {
		case indexer.StartupSkip:
			skipped++
			head := p.HEAD
			if len(head) > 6 {
				head = head[:6]
			}
			log.Printf("[%s] reconciliation skipped: saved state unchanged (HEAD %s)", project.project.Name, head)
		case indexer.StartupPaths:
			pathsQueue = append(pathsQueue, queued{project, p})
		default:
			log.Printf("[%s] reconciliation needs a walk: %s", project.project.Name, p.Reason)
			fullQueue = append(fullQueue, queued{project, p})
		}
	}
	// Pumpkin's runtime parses this exact line and counts one "Initial scan
	// complete" per queued project, so path-only checks count as queued.
	log.Printf("reconciliation queued: %d project(s) need a walk, %d skipped via git state", len(fullQueue)+len(pathsQueue), skipped)
	log.Printf("reconciliation plan: %d full walk(s), %d changed-path check(s)", len(fullQueue), len(pathsQueue))
	for _, q := range pathsQueue {
		if ctx.Err() != nil {
			return
		}
		if err := walk(ctx, q.project, q.plan); err != nil && ctx.Err() == nil {
			log.Printf("[%s] reconciliation failed: %v", q.project.project.Name, err)
		}
	}
	for i, q := range fullQueue {
		if i > 0 && !waitReconcile(ctx, pace) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		if err := walk(ctx, q.project, q.plan); err != nil && ctx.Err() == nil {
			log.Printf("[%s] reconciliation failed: %v", q.project.project.Name, err)
		}
	}
}

// sharedDocumentList is one lazily loaded read of the shared workspace
// collection, owned by the single startup queue worker. Both the git-skip
// checks and the walks read from it, so a startup queue over hundreds of
// projects lists the collection once instead of once per project. On a
// collection of millions of points each listing is hundreds of megabytes of
// transient allocation, and the watcher runs under a small memory limit.
// release drops the list once the queue finishes so it can be collected.
type sharedDocumentList struct {
	store     store.VectorStore
	listed    bool
	documents []string
	listErr   error
}

func newSharedDocumentList(shared store.VectorStore) *sharedDocumentList {
	return &sharedDocumentList{store: shared}
}

// forProject returns the shared listing filtered to one project's prefix,
// loading the shared list on first use. The result is relative to the
// project root, exactly as the project's own store.ListDocuments would be.
func (l *sharedDocumentList) forProject(ctx context.Context, prefixed *projectPrefixStore) ([]string, error) {
	if !l.listed {
		l.documents, l.listErr = l.store.ListDocuments(ctx)
		l.listed = true
	}
	if l.listErr != nil {
		return nil, l.listErr
	}
	return prefixed.filterDocuments(l.documents), nil
}

// release forgets the shared list. A later use loads it again.
func (l *sharedDocumentList) release() {
	l.documents = nil
	l.listErr = nil
	l.listed = false
}

// workspaceReconciliationPlanner is owned by the single queue worker. It loads
// the shared collection once, lazily, when a plan first needs the store
// membership check. Each project checks its snapshot against its documents.
func workspaceReconciliationPlanner(shared store.VectorStore) func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan {
	return workspaceReconciliationPlannerWithList(newSharedDocumentList(shared))
}

func workspaceReconciliationPlannerWithList(list *sharedDocumentList) func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan {
	return func(ctx context.Context, r *workspaceProjectRuntime) indexer.StartupPlan {
		if !r.auxiliaryIndexesLoaded {
			return indexer.StartupPlan{Kind: indexer.StartupFull, Reason: "symbol or RPG index missing"}
		}
		prefixed, ok := r.vectorStore.(*projectPrefixStore)
		if !ok {
			return r.idx.PlanStartupReconcile(ctx, nil)
		}
		return r.idx.PlanStartupReconcile(ctx, func(ctx context.Context) ([]string, error) {
			return list.forProject(ctx, prefixed)
		})
	}
}

// workspaceReconciliationWalker reconciles one project with the shared
// listing: only the planned paths, or a full walk.
func workspaceReconciliationWalker(list *sharedDocumentList) func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error {
	return func(ctx context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
		if plan.Kind == indexer.StartupPaths {
			return reconcileWorkspaceProjectPaths(ctx, r, plan.Paths)
		}
		prefixed, ok := r.vectorStore.(*projectPrefixStore)
		if !ok {
			return reconcileWorkspaceProject(ctx, r)
		}
		return reconcileWorkspaceProjectWithDocuments(ctx, r, func(ctx context.Context) ([]string, error) {
			return list.forProject(ctx, prefixed)
		})
	}
}

// runSharedStartupReconciliation runs one startup queue over projects with a
// single shared collection read, and releases that read when the queue ends.
func runSharedStartupReconciliation(ctx context.Context, projects []*workspaceProjectRuntime, delay, pace time.Duration, shared store.VectorStore) {
	list := newSharedDocumentList(shared)
	defer list.release()
	runStartupReconciliation(ctx, projects, delay, pace,
		workspaceReconciliationPlannerWithList(list),
		workspaceReconciliationWalker(list))
}

func startWorkspaceReconciliation(ctx context.Context, fence *watchMutationFence, shared store.VectorStore, runtimes map[string]*workspaceProjectRuntime, staleRequests <-chan struct{}, symbolRebuilds <-chan *workspaceProjectRuntime) watchMutationWorker {
	projects := make([]*workspaceProjectRuntime, 0, len(runtimes))
	for _, project := range runtimes {
		projects = append(projects, project)
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].project.Name < projects[j].project.Name })
	stale := projectsWithoutLiveWatch(runtimes)
	fullWalk := func(reason string) func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan {
		return func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan {
			return indexer.StartupPlan{Kind: indexer.StartupFull, Reason: reason}
		}
	}
	ownWalk := policyWalk(fence, func(ctx context.Context, r *workspaceProjectRuntime, _ indexer.StartupPlan) error {
		return reconcileWorkspaceProject(ctx, r)
	})
	return startWatchMutationWorker(ctx, fence, func(ctx context.Context) {
		list := newSharedDocumentList(shared)
		runStartupReconciliation(ctx, projects,
			reconcileDuration("GREPAI_STARTUP_RECONCILE_DELAY", 15*time.Second),
			reconcileDuration("GREPAI_STARTUP_RECONCILE_PACE", 250*time.Millisecond),
			workspaceReconciliationPlannerWithList(list), policyWalk(fence, workspaceReconciliationWalker(list)))
		list.release()
		for {
			select {
			case <-ctx.Done():
				return
			case <-staleRequests:
				runStartupReconciliation(ctx, stale, 0,
					reconcileDuration("GREPAI_STARTUP_RECONCILE_PACE", 250*time.Millisecond),
					fullWalk("live watch unavailable"), ownWalk)
			case r := <-symbolRebuilds:
				rebuildSymbolIndex(ctx, r, ownWalk)
			}
		}
	})
}

// rebuildSymbolIndex fully walks a project whose symbol index could not be
// read; every traced file is extracted again into the emptied index.
func rebuildSymbolIndex(ctx context.Context, r *workspaceProjectRuntime, walk func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error) {
	runStartupReconciliation(ctx, []*workspaceProjectRuntime{r}, 0, 0,
		func(context.Context, *workspaceProjectRuntime) indexer.StartupPlan {
			return indexer.StartupPlan{Kind: indexer.StartupFull, Reason: "symbol index unreadable"}
		},
		walk)
}

// reconcileWorkspaceProject walks one project, listing its documents from its
// own store. Live (non-startup) reconciles use this path.
func reconcileWorkspaceProject(ctx context.Context, r *workspaceProjectRuntime) error {
	return reconcileWorkspaceProjectWithDocuments(ctx, r, nil)
}

// reconcileWorkspaceProjectWithDocuments walks one project. A nil list means
// the project's own store listing; the startup queue supplies a shared one.
func reconcileWorkspaceProjectWithDocuments(ctx context.Context, r *workspaceProjectRuntime, list func(context.Context) ([]string, error)) error {
	before := indexer.ReadScanStart(ctx, r.project.Path)
	apply := func(run func() error) error { return r.applyReconcile(ctx, run) }
	stats, err := r.idx.ReconcileWithDocuments(ctx, list, apply, r.reconcileSymbols(ctx))
	if err != nil {
		return err
	}
	return r.finishReconcile(ctx, before, stats, true)
}

// reconcileWorkspaceProjectPaths checks only the paths the startup plan
// named; no other file in the project is listed, read or hashed.
func reconcileWorkspaceProjectPaths(ctx context.Context, r *workspaceProjectRuntime, paths []string) error {
	before := indexer.ReadScanStart(ctx, r.project.Path)
	apply := func(run func() error) error { return r.applyReconcile(ctx, run) }
	stats, err := r.idx.ReconcilePaths(ctx, paths, apply, r.reconcileSymbols(ctx))
	if err != nil {
		return err
	}
	log.Printf("[%s] checking %d changed path(s)", r.project.Name, len(paths))
	return r.finishReconcile(ctx, before, stats, false)
}

// reconcileSymbols keeps the symbol store in step with each reconciled file.
func (r *workspaceProjectRuntime) reconcileSymbols(ctx context.Context) func(string, *indexer.FileMeta, bool) error {
	return func(path string, meta *indexer.FileMeta, changed bool) error {
		if meta == nil {
			return r.symbolStore.DeleteFile(ctx, path)
		}
		if !isTracedLanguage(strings.ToLower(filepath.Ext(path)), r.tracedLanguages) {
			return nil
		}
		if !changed && !r.lastIndexTime.IsZero() && !time.Unix(meta.ModTime, 0).After(r.lastIndexTime) && r.symbolStore.IsFileIndexed(path) {
			if version, ok := r.symbolStore.GetFileExtractorVersion(path); ok && version == r.extractor.Version() {
				return nil
			}
		}
		file, err := r.scanner.ScanFile(path)
		if err != nil {
			return err
		}
		if file == nil {
			return nil
		}
		hash, hashOK := r.symbolStore.GetFileContentHash(path)
		version, versionOK := r.symbolStore.GetFileExtractorVersion(path)
		if hashOK && versionOK && hash == file.Hash && version == r.extractor.Version() {
			return nil
		}
		symbols, refs, err := extractSymbolsWithFramework(ctx, r.extractor, path, file.Content, r.processor)
		if err != nil {
			return err
		}
		return r.symbolStore.SaveFileWithSignature(ctx, path, file.Hash, r.extractor.Version(), symbols, refs)
	}
}

// finishReconcile persists stores and, when every file succeeded, writes the
// receipt. fullScope also re-checks every symbol-indexed file against the
// scan rules; a path-only check leaves the rules unchanged by construction.
func (r *workspaceProjectRuntime) finishReconcile(ctx context.Context, before indexer.GitScanState, stats *indexer.IndexStats, fullScope bool) error {
	apply := func(run func() error) error { return r.applyReconcile(ctx, run) }
	changed := stats.FilesIndexed > 0 || stats.ChunksCreated > 0 || stats.FilesRemoved > 0
	err := apply(func() error {
		if fullScope {
			if err := reconcileSymbolScope(ctx, r.scanner, r.symbolStore); err != nil {
				return err
			}
		}
		if err := r.symbolStore.Persist(ctx); err != nil {
			return err
		}
		if r.rpgEncoder != nil && (fullScope || changed) {
			if err := r.rpgEncoder.BuildFull(ctx, r.symbolStore, r.vectorStore, nil); err != nil {
				return err
			}
			if err := r.rpgStore.Persist(ctx); err != nil {
				return err
			}
		}
		if stats.FilesIndexed > 0 || stats.ChunksCreated > 0 {
			r.cfg.Watch.LastIndexTime = time.Now()
			if err := r.cfg.Save(r.project.Path); err != nil {
				return fmt.Errorf("save config: %w", err)
			}
		}
		if err := r.idx.WriteScanSnapshot(ctx); err != nil {
			return err
		}
		// Persisted above; startup walks every changed project in turn and
		// must not keep each one's index. A later event loads it again.
		r.symbolStore.ReleaseIfIdle(0)
		return nil
	})
	if err != nil {
		return err
	}
	// A receipt is only written after vector, symbol and RPG stores succeeded.
	// A file that failed to embed has no document and no snapshot entry, so a
	// receipt would let later starts skip it until git changes.
	if stats.FilesFailed == 0 {
		if err := r.idx.CompleteGitScan(ctx, before); err != nil {
			return err
		}
	}
	// Pumpkin reads indexed + skipped as the project's file count, so a
	// path-only check reports every other indexed file as unchanged.
	skipped := stats.FilesSkipped
	if !fullScope {
		skipped = max(0, r.idx.IndexedFileCount()-stats.FilesIndexed)
	}
	log.Printf("[%s] Initial scan complete: %d files indexed, %d chunks created, %d files removed, %d skipped, %d failed (took %s)",
		r.project.Name, stats.FilesIndexed, stats.ChunksCreated, stats.FilesRemoved, skipped, stats.FilesFailed, stats.Duration.Round(time.Millisecond))
	return nil
}
