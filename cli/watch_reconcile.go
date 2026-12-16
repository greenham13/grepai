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

// runStartupQueue is the only workspace startup worker. A start never scans
// on its own: each project either replays the changes its journal names, or
// runs the build the user explicitly asked for (plan.Kind StartupBuild), or
// does nothing. Journal replays run first (they are small); builds follow,
// paced.
func runStartupQueue(ctx context.Context, projects []*workspaceProjectRuntime, delay, pace time.Duration,
	plan func(*workspaceProjectRuntime) indexer.StartupPlan,
	run func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error) {
	if !waitReconcile(ctx, delay) {
		return
	}
	type queued struct {
		project *workspaceProjectRuntime
		plan    indexer.StartupPlan
	}
	var replays, builds []queued
	for _, project := range projects {
		if ctx.Err() != nil {
			return
		}
		p := plan(project)
		switch p.Kind {
		case indexer.StartupPaths:
			replays = append(replays, queued{project, p})
		case indexer.StartupBuild:
			builds = append(builds, queued{project, p})
		}
	}
	// Not "startup: no scan;": that line, with the coverage counts, is
	// printed once when watching begins (workspaceCoverageWriter.announce).
	log.Printf("startup queue: %d replay(s) of saved changes, %d explicit build(s), %d need no work",
		len(replays), len(builds), len(projects)-len(replays)-len(builds))
	if len(builds) > 0 {
		// Pumpkin's runtime parses this exact line and counts one "Initial
		// scan complete" per queued project. It is printed only for explicit
		// builds, each of which really walks its project.
		log.Printf("reconciliation queued: %d project(s) need a walk, 0 skipped via git state", len(builds))
	}
	for _, q := range replays {
		if ctx.Err() != nil {
			return
		}
		if err := run(ctx, q.project, q.plan); err != nil && ctx.Err() == nil {
			log.Printf("[%s] replay of saved changes failed: %v", q.project.project.Name, err)
		}
	}
	for i, q := range builds {
		if i > 0 && !waitReconcile(ctx, pace) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		if err := run(ctx, q.project, q.plan); err != nil && ctx.Err() == nil {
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

// workspaceStartupRunner replays the planned paths, or runs the explicit
// build with the shared listing.
func workspaceStartupRunner(list *sharedDocumentList) func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error {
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

// startWorkspaceStartup runs the startup queue once. Nothing follows it: no
// periodic walk for projects without live watching and no rebuild walk for an
// unreadable symbol index. Those are recorded as coverage gaps instead.
func startWorkspaceStartup(ctx context.Context, fence *watchMutationFence, shared store.VectorStore, runtimes map[string]*workspaceProjectRuntime, onDone func()) watchMutationWorker {
	projects := make([]*workspaceProjectRuntime, 0, len(runtimes))
	for _, project := range runtimes {
		projects = append(projects, project)
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].project.Name < projects[j].project.Name })
	return startWatchMutationWorker(ctx, fence, func(ctx context.Context) {
		list := newSharedDocumentList(shared)
		defer list.release()
		runner := policyWalk(fence, workspaceStartupRunner(list))
		runStartupQueue(ctx, projects,
			reconcileDuration("GREPAI_STARTUP_RECONCILE_DELAY", 15*time.Second),
			reconcileDuration("GREPAI_STARTUP_RECONCILE_PACE", 250*time.Millisecond),
			func(r *workspaceProjectRuntime) indexer.StartupPlan { return r.idx.PlanStartup(r.rebuild) },
			func(ctx context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
				err := runner(ctx, r, plan)
				if onDone != nil {
					onDone()
				}
				return err
			})
	})
}

// reconcileWorkspaceProject walks one project for an explicit build, listing
// its documents from its own store.
func reconcileWorkspaceProject(ctx context.Context, r *workspaceProjectRuntime) error {
	return reconcileWorkspaceProjectWithDocuments(ctx, r, nil)
}

// reconcileWorkspaceProjectWithDocuments is the explicit build of one
// project. A nil list means the project's own store listing; the startup
// queue supplies a shared one.
func reconcileWorkspaceProjectWithDocuments(ctx context.Context, r *workspaceProjectRuntime, list func(context.Context) ([]string, error)) error {
	apply := func(run func() error) error { return r.applyReconcile(ctx, run) }
	stats, err := r.idx.ReconcileWithDocuments(ctx, list, apply, r.reconcileSymbols(ctx))
	if err != nil {
		return err
	}
	return r.finishReconcile(ctx, stats, true)
}

// reconcileWorkspaceProjectPaths rechecks only the journaled paths; no other
// file in the project is listed, read or hashed.
func reconcileWorkspaceProjectPaths(ctx context.Context, r *workspaceProjectRuntime, paths []string) error {
	apply := func(run func() error) error { return r.applyReconcile(ctx, run) }
	stats, err := r.idx.ReconcilePaths(ctx, paths, apply, r.reconcileSymbols(ctx))
	if err != nil {
		return err
	}
	return r.finishReconcile(ctx, stats, false)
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
		if !meta.IsSymlink && !changed && !r.lastIndexTime.IsZero() && !time.Unix(meta.ModTime, 0).After(r.lastIndexTime) && r.symbolStore.IsFileIndexed(path) {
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

// finishReconcile persists stores. fullScope is an explicit build: it also
// re-checks every symbol-indexed file against the scan rules and then writes
// the coverage record, clearing earlier gaps. A journal replay leaves the
// record as it is and never reports a scan.
func (r *workspaceProjectRuntime) finishReconcile(ctx context.Context, stats *indexer.IndexStats, fullScope bool) error {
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
		// Persisted above; an explicit build of many projects must not keep
		// each one's index. A later event loads it again.
		r.symbolStore.ReleaseIfIdle(0)
		return nil
	})
	if err != nil {
		return err
	}
	if !fullScope {
		if r.publishCoverage != nil {
			r.publishCoverage()
		}
		log.Printf("[%s] replayed %d saved change(s): %d indexed, %d removed, %d unchanged, %d failed",
			r.project.Name, stats.FilesIndexed+stats.FilesRemoved+stats.FilesSkipped+stats.FilesFailed,
			stats.FilesIndexed, stats.FilesRemoved, stats.FilesSkipped, stats.FilesFailed)
		return nil
	}
	// The record is written only after vector, symbol and RPG stores
	// succeeded. Files that failed to embed are disclosed in it.
	if err := r.idx.MarkBuilt(stats.FilesFailed); err != nil {
		return err
	}
	if err := r.recordLiveGaps(); err != nil {
		return err
	}
	if r.publishCoverage != nil {
		r.publishCoverage()
	}
	log.Printf("[%s] Initial scan complete: %d files indexed, %d chunks created, %d files removed, %d skipped, %d failed (took %s)",
		r.project.Name, stats.FilesIndexed, stats.ChunksCreated, stats.FilesRemoved, stats.FilesSkipped, stats.FilesFailed, stats.Duration.Round(time.Millisecond))
	return nil
}
