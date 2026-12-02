package cli

import (
	"context"
	"log"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/trace"
	"github.com/yoanbernabeu/grepai/watcher"
)

// Stop admission immediately; the owner waits for quiescence after the
// reporting worker returns, avoiding a worker waiting for itself.
func (f *watchMutationFence) reportWorkerError(err error) {
	f.mu.Lock()
	f.initializeLocked()
	if f.closed || f.reportedError != nil {
		f.mu.Unlock()
		return
	}
	f.reportedError = err
	cancels := make([]context.CancelCauseFunc, 0, len(f.cancellations))
	for _, cancel := range f.cancellations {
		cancels = append(cancels, cancel)
	}
	f.workerErrors <- err
	f.mu.Unlock()
	for _, cancel := range cancels {
		cancel(err)
	}
}

func (f *watchMutationFence) workerFailure() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reportedError
}

func reportPolicyWalkError(fence *watchMutationFence, path string, err error) error {
	if indexer.IsPathPolicyError(err) {
		fence.reportWorkerError(&watcher.FatalError{Operation: "reconcile path policy", Path: path, Cause: err})
	}
	return err
}

// Validate the whole deletion set before removing any symbol entries.
func reconcileSymbolScope(ctx context.Context, scanner *indexer.Scanner, symbols *trace.GOBSymbolStore) error {
	var removed []string
	for _, path := range symbols.IndexedFiles() {
		keep, err := scanner.ShouldIndexChecked(path)
		if err != nil {
			return err
		}
		if !keep {
			removed = append(removed, path)
		}
	}
	for _, path := range removed {
		if err := ctx.Err(); err != nil {
			return err
		}
		keep, err := scanner.ShouldIndexChecked(path)
		if err != nil {
			return err
		}
		if !keep {
			if err := symbols.DeleteFile(ctx, path); err != nil {
				return err
			}
		}
	}
	return nil
}

// compactSparseSymbolStore shrinks a base whose entries were mostly pruned
// through the log, so the next start does not decode them again. A failure
// leaves the loaded store intact; the next persist retries.
func compactSparseSymbolStore(ctx context.Context, symbols *trace.GOBSymbolStore, root string) {
	compacted, err := symbols.CompactIfSparse(ctx)
	if err != nil {
		log.Printf("Warning: failed to compact symbol index for %s: %v", root, err)
		return
	}
	if compacted {
		log.Printf("Compacted symbol index for %s: removed entries exceeded a quarter of the stored base", root)
	}
}

func policyWalk(fence *watchMutationFence, walk func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error) func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error {
	return func(ctx context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
		return reportPolicyWalkError(fence, r.project.Path, walk(ctx, r, plan))
	}
}
