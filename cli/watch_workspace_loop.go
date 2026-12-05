package cli

import (
	"context"
	"fmt"
	"log"
	"os"
	"runtime/debug"
	"time"

	"github.com/yoanbernabeu/grepai/store"
)

type workspaceWatchLoop struct {
	ctx               context.Context
	store             store.VectorStore
	runtimes          map[string]*workspaceProjectRuntime
	watchers          []watchSource
	fence             *watchMutationFence
	events            <-chan workspaceWatchEvent
	fatals            <-chan error
	signals           <-chan os.Signal
	stops             <-chan struct{}
	persistence       *workspacePersistence
	reconcileTicks    <-chan time.Time
	reconcileStale    chan<- struct{}
	releaseTicks      <-chan time.Time
	symbolIdle        time.Duration
	stopForwarders    func()
	stopWorkers       func()
	workers           []watchMutationWorker
	withdrawReadiness func()
	isBackgroundChild bool
	scope             string
}

func workspaceEventAdmissionError(runtime *workspaceProjectRuntime, err error) error {
	return &workspaceWatcherError{ProjectName: runtime.project.Name, ProjectPath: runtime.project.Path, Cause: fmt.Errorf("event admission: %w", err)}
}

func (l *workspaceWatchLoop) stopWorkersAndWait() {
	if l.stopWorkers != nil {
		l.stopWorkers()
	}
	for _, worker := range l.workers {
		<-worker.done
	}
}

func (l *workspaceWatchLoop) gracefulShutdown(message string) error {
	if message != "" {
		log.Println(message)
	}
	l.stopWorkersAndWait()
	if err := l.fence.workerFailure(); err != nil {
		l.fence.failWithCause(err, func() { abortWatchSources(l.watchers) }, l.withdrawReadiness)
		if l.stopForwarders != nil {
			l.stopForwarders()
		}
		return err
	}
	l.fence.cleanup(l.ctx, func() {
		batch := l.persistence.take()
		if len(batch) > 0 {
			persistWorkspaceOnShutdown(l.ctx, l.store, batch)
		}
	})
	return nil
}

// projectsWithoutLiveWatch lists the runtimes whose watch registration failed.
func projectsWithoutLiveWatch(runtimes map[string]*workspaceProjectRuntime) []*workspaceProjectRuntime {
	var stale []*workspaceProjectRuntime
	for _, runtime := range runtimes {
		if runtime.watcher == nil {
			stale = append(stale, runtime)
		}
	}
	return stale
}

// A project's symbol index stays in memory this long after its last use.
const defaultSymbolStoreIdle = 5 * time.Minute

// symbolReleaseInterval checks often enough that an index outlives its idle
// window by at most a fifth of it, and never more than once every 5 s.
func symbolReleaseInterval(idle time.Duration) time.Duration {
	return max(idle/5, 5*time.Second)
}

// releaseIdleSymbolStores drops every project's symbol index that has been
// persisted and unused for idle, and returns the freed pages to the OS.
func releaseIdleSymbolStores(runtimes map[string]*workspaceProjectRuntime, idle time.Duration) int {
	released := 0
	for _, runtime := range runtimes {
		if runtime.symbolStore != nil && runtime.symbolStore.ReleaseIfIdle(idle) {
			released++
		}
	}
	if released > 0 {
		log.Printf("Released %d idle symbol index(es) from memory", released)
		// A released index can be gigabytes; without this the heap pages stay
		// mapped until the scavenger gets to them.
		debug.FreeOSMemory()
	}
	return released
}

func runWorkspaceWatchLoop(l *workspaceWatchLoop) error {
	if l.persistence == nil {
		l.persistence = newWorkspacePersistence(30 * time.Second)
	}
	defer l.persistence.close()
	for {
		select {
		case <-l.ctx.Done():
			return l.gracefulShutdown("")
		case <-l.signals:
			if !l.isBackgroundChild {
				fmt.Println("\nShutting down...")
			}
			return l.gracefulShutdown("")
		case <-l.stops:
			return l.gracefulShutdown("Stop file detected, shutting down...")
		case <-l.persistence.ticks:
			if err := l.persistence.persist(l.ctx, l.fence, l.store); err != nil {
				if l.ctx.Err() != nil {
					return l.gracefulShutdown("")
				}
				fatal := fmt.Errorf("workspace watcher failed during periodic persistence for %s: %w", l.scope, err)
				l.fence.failWithCause(fatal, func() { abortWatchSources(l.watchers) }, l.withdrawReadiness)
				if l.stopForwarders != nil {
					l.stopForwarders()
				}
				return fatal
			}
		case <-l.releaseTicks:
			releaseIdleSymbolStores(l.runtimes, l.symbolIdle)
		case <-l.reconcileTicks:
			select {
			case l.reconcileStale <- struct{}{}:
			default:
			}
		case err := <-l.fence.workerErrors:
			l.fence.failWithCause(err, func() { abortWatchSources(l.watchers) }, l.withdrawReadiness)
			if l.stopForwarders != nil {
				l.stopForwarders()
			}
			return err
		case err := <-l.fatals:
			if l.stopForwarders != nil {
				l.stopForwarders()
			}
			return err
		case event := <-l.events:
			runtime := l.runtimes[canonicalPath(event.projectPath)]
			if runtime == nil {
				log.Printf("Warning: received event for unknown runtime: %s", event.projectPath)
				continue
			}
			var eventErr error
			if err := l.fence.handle(l.ctx, func(eventCtx context.Context) {
				eventErr = handleFileEvent(
					eventCtx, runtime.idx, runtime.scanner, runtime.extractor,
					runtime.symbolStore, runtime.rpgEncoder, runtime.vectorStore,
					runtime.tracedLanguages, runtime.project.Path, runtime.cfg,
					&runtime.lastConfigWrite, runtime.manager, event.event, nil, nil,
					runtime.processor,
				)
			}); err != nil {
				if l.ctx.Err() != nil {
					return l.gracefulShutdown("")
				}
				fatal := workspaceEventAdmissionError(runtime, err)
				l.fence.failWithCause(fatal, func() { abortWatchSources(l.watchers) }, l.withdrawReadiness)
				if l.stopForwarders != nil {
					l.stopForwarders()
				}
				return fatal
			}
			if eventErr != nil {
				l.fence.failWithCause(eventErr, func() { abortWatchSources(l.watchers) }, l.withdrawReadiness)
				if l.stopForwarders != nil {
					l.stopForwarders()
				}
				return eventErr
			}
		}
	}
}
