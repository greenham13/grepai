package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/framework"
	"github.com/yoanbernabeu/grepai/git"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/internal/fileutil"
	"github.com/yoanbernabeu/grepai/rpg"
	"github.com/yoanbernabeu/grepai/store"
	"github.com/yoanbernabeu/grepai/trace"
	"github.com/yoanbernabeu/grepai/watcher"
	"golang.org/x/sync/errgroup"
)

var (
	watchBackground bool
	watchLogDir     string
	watchStatus     bool
	watchStop       bool
	watchWorkspace  string
	watchNoUI       bool
)

var (
	watchIsInteractiveTerminal = isInteractiveTerminal
	watchUseUISelector         = shouldUseWatchUI
	watchForegroundRunner      = runWatchForeground
	watchForegroundUIRunner    = runWatchForegroundUI
	watchStopDaemonRunner      = stopWatchDaemon
	watchSpawnBackground       = daemon.SpawnBackground
	watchSpawnWorktree         = daemon.SpawnWorktreeBackground
	watchSpawnWorkspace        = daemon.SpawnWorkspaceBackground
	watchWaitForReady          = waitForBackgroundReady
	watchStopProcess           = daemon.StopProcess
)

type watchProgressRenderer struct {
	mu          sync.Mutex
	currentLine string
}

var watchProgressOutput watchProgressRenderer

var watchCmd = &cobra.Command{
	Use:   "watch",
	Short: "Start the real-time file watcher daemon",
	Long: `Start a background process that monitors file changes and maintains the index.

The watcher will:
- Load saved state without scanning on startup
- Replay saved changes and index files named by live events
- Build or rescan only with --rescan or --rescan-project
- Monitor filesystem events (create, modify, delete, rename)
- Apply debouncing (500ms) to batch rapid changes
- Handle atomic updates to avoid duplicate vectors

Background mode:
  grepai watch --background              Run in background with default log directory
  grepai watch --background --log-dir /custom/path  Run with custom log directory
  grepai watch --status                  Check if background watcher is running
  grepai watch --stop                    Stop the background watcher

Default log directories:
  Linux:   ~/.local/state/grepai/logs/grepai-watch.log (or $XDG_STATE_HOME)
  macOS:   ~/Library/Logs/grepai/grepai-watch.log
  Windows: %LOCALAPPDATA%\grepai\logs\grepai-watch.log

Log management:
  Logs are not rotated automatically. To prevent disk usage growth, periodically
  truncate or archive the log file:
    echo "" > ~/Library/Logs/grepai/grepai-watch.log  (macOS example)
  Or set up logrotate (Linux) / Newsyslog (macOS) for automatic rotation.

Building the index:
  A watcher start never scans a project on its own. It loads the saved index,
  replays the changes its journal names and watches the saved directories.
  Use --rescan to build or rescan (with --workspace, --rescan-project NAME
  limits it to named projects). What the index does not cover is recorded in
  .grepai/coverage.json and shown by 'grepai status'.`,
	RunE: runWatch,
}

func init() {
	watchCmd.Flags().BoolVar(&watchBackground, "background", false, "Run in background mode")
	watchCmd.Flags().StringVar(&watchLogDir, "log-dir", "", "Directory for log files (default: OS-specific)")
	watchCmd.Flags().BoolVar(&watchStatus, "status", false, "Show background watcher status")
	watchCmd.Flags().BoolVar(&watchStop, "stop", false, "Stop the background watcher")
	watchCmd.Flags().StringVar(&watchWorkspace, "workspace", "", "Workspace name for multi-project mode")
	watchCmd.Flags().BoolVar(&watchNoUI, "no-ui", false, "Disable interactive UI in foreground mode")
	watchCmd.Flags().BoolVar(&watchRescan, "rescan", false, "Build or rescan the index now (the only way a watcher walks a project)")
	watchCmd.Flags().StringArrayVar(&watchRescanProjects, "rescan-project", nil, "With --workspace: build or rescan only this project (repeatable)")
}

func runWatch(cmd *cobra.Command, args []string) error {
	limitWatchProcs()
	// Validate mutually exclusive flags
	activeFlags := 0
	if watchBackground {
		activeFlags++
	}
	if watchStatus {
		activeFlags++
	}
	if watchStop {
		activeFlags++
	}
	if activeFlags > 1 {
		return fmt.Errorf("flags --background, --status, and --stop are mutually exclusive")
	}

	// Determine log directory
	logDir := watchLogDir
	if logDir == "" {
		var err error
		logDir, err = daemon.GetDefaultLogDir()
		if err != nil {
			return fmt.Errorf("failed to get default log directory: %w", err)
		}
	}

	// Workspace mode
	if watchWorkspace != "" {
		return runWorkspaceWatch(logDir)
	}

	// Detect worktree
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current directory: %w", err)
	}

	gitInfo, gitErr := git.Detect(cwd)
	var worktreeID string
	if gitErr == nil && gitInfo.WorktreeID != "" {
		worktreeID = gitInfo.WorktreeID
	}

	// Handle --status flag
	if watchStatus {
		return showWatchStatus(logDir, worktreeID)
	}

	// Handle --stop flag
	if watchStop {
		projectRoot, rootErr := config.FindProjectRoot()
		stopLogDirs := []string{logDir}
		if watchLogDir == "" && rootErr == nil {
			if candidates, err := resolveWatcherCandidateLogDirs(projectRoot); err == nil && len(candidates) > 0 {
				stopLogDirs = candidates
			}
		}
		stopped, _, err := stopWatchAcrossLogDirs(stopLogDirs, worktreeID, watchStopDaemonRunner)
		if err != nil {
			return err
		}
		if !stopped {
			fmt.Println("No background watcher is running")
			return nil
		}
		if rootErr == nil {
			_ = clearWatchLogDirHint(projectRoot)
		}
		return nil
	}

	// Handle --background flag
	if watchBackground {
		if err := startBackgroundWatch(logDir, worktreeID); err != nil {
			return err
		}
		if projectRoot, rootErr := config.FindProjectRoot(); rootErr == nil {
			_ = saveWatchLogDirHint(projectRoot, logDir)
		}
		return nil
	}

	// Check if already running in background (automatically cleans up stale PIDs)
	var pid int
	if worktreeID != "" {
		pid, err = daemon.GetRunningWorktreePID(logDir, worktreeID)
		if pid == 0 && err == nil {
			// Fallback: check regular PID file for backward compatibility
			pid, err = daemon.GetRunningPID(logDir)
		}
	} else {
		pid, err = daemon.GetRunningPID(logDir)
	}
	if err != nil {
		return fmt.Errorf("failed to check running status: %w", err)
	}
	if pid > 0 {
		return fmt.Errorf("watcher is already running in background (PID %d)\nUse 'grepai watch --stop' to stop it", pid)
	}

	if watchUseUISelector(
		watchIsInteractiveTerminal(),
		watchNoUI,
		watchBackground,
		watchStatus,
		watchStop,
		watchWorkspace,
	) {
		return watchForegroundUIRunner()
	}

	// Run in foreground mode
	return watchForegroundRunner()
}

func showWatchStatus(logDir, worktreeID string) error {
	// Get running PID (automatically cleans up stale PIDs)
	var pid int
	var err error
	var logFile string

	if worktreeID != "" {
		pid, err = daemon.GetRunningWorktreePID(logDir, worktreeID)
		logFile = daemon.GetWorktreeLogFile(logDir, worktreeID)
	} else {
		pid, err = daemon.GetRunningPID(logDir)
		logFile = filepath.Join(logDir, "grepai-watch.log")
	}

	if err != nil {
		return fmt.Errorf("failed to read PID file: %w", err)
	}

	if pid == 0 {
		fmt.Println("Status: not running")
		fmt.Printf("Log directory: %s\n", logDir)
		if worktreeID != "" {
			fmt.Printf("Worktree ID: %s\n", worktreeID)
		}
		return nil
	}

	fmt.Println("Status: running")
	fmt.Printf("PID: %d\n", pid)
	fmt.Printf("Log directory: %s\n", logDir)
	fmt.Printf("Log file: %s\n", logFile)
	if worktreeID != "" {
		fmt.Printf("Worktree ID: %s\n", worktreeID)
	}

	return nil
}

func stopWatchAcrossLogDirs(logDirs []string, worktreeID string, stopFn func(string, string) (bool, error)) (bool, string, error) {
	seen := make(map[string]bool, len(logDirs))
	for _, logDir := range logDirs {
		cleanLogDir := filepath.Clean(logDir)
		if seen[cleanLogDir] {
			continue
		}
		seen[cleanLogDir] = true

		stopped, err := stopFn(cleanLogDir, worktreeID)
		if err != nil {
			return false, "", err
		}
		if stopped {
			return true, cleanLogDir, nil
		}
	}
	return false, "", nil
}

func stopWatchDaemon(logDir, worktreeID string) (bool, error) {
	// Get running PID (automatically cleans up stale PIDs)
	var pid int
	var err error
	var logFile string

	if worktreeID != "" {
		pid, err = daemon.GetRunningWorktreePID(logDir, worktreeID)
		logFile = daemon.GetWorktreeLogFile(logDir, worktreeID)
	} else {
		pid, err = daemon.GetRunningPID(logDir)
		logFile = filepath.Join(logDir, "grepai-watch.log")
	}

	if err != nil {
		return false, fmt.Errorf("failed to read PID file: %w", err)
	}

	if pid == 0 {
		return false, nil
	}

	fmt.Printf("Stopping background watcher (PID %d)...\n", pid)
	if err := daemon.StopProcess(pid); err != nil {
		return false, fmt.Errorf("failed to stop process: %w", err)
	}

	// Wait for process to stop with timeout
	const shutdownTimeout = 30 * time.Second
	const shutdownPollInterval = 500 * time.Millisecond
	deadline := time.Now().Add(shutdownTimeout)
	lastProgress := time.Now()

	for time.Now().Before(deadline) {
		if !daemon.IsProcessRunning(pid) {
			break
		}

		// Show progress message every 5 seconds
		if time.Since(lastProgress) >= 5*time.Second {
			fmt.Println("Waiting for graceful shutdown...")
			lastProgress = time.Now()
		}

		time.Sleep(shutdownPollInterval)
	}

	// Verify the process actually stopped
	if daemon.IsProcessRunning(pid) {
		return false, fmt.Errorf("process did not stop within %v\nStill running? Try: kill -9 %d\nOr check logs at: %s",
			shutdownTimeout, pid, logFile)
	}

	// Clean up PID file
	if worktreeID != "" {
		if err := daemon.RemoveWorktreePIDFile(logDir, worktreeID); err != nil {
			return false, fmt.Errorf("failed to remove PID file: %w", err)
		}
	} else {
		if err := daemon.RemovePIDFile(logDir); err != nil {
			return false, fmt.Errorf("failed to remove PID file: %w", err)
		}
	}

	fmt.Println("Background watcher stopped")
	return true, nil
}

func startBackgroundWatch(logDir, worktreeID string) error {
	// Check if already running (automatically cleans up stale PIDs)
	var pid int
	var err error
	var logFile string

	if worktreeID != "" {
		pid, err = daemon.GetRunningWorktreePID(logDir, worktreeID)
		logFile = daemon.GetWorktreeLogFile(logDir, worktreeID)
	} else {
		pid, err = daemon.GetRunningPID(logDir)
		logFile = filepath.Join(logDir, "grepai-watch.log")
	}

	if err != nil {
		return fmt.Errorf("failed to check running status: %w", err)
	}
	if pid > 0 {
		return fmt.Errorf("watcher is already running (PID %d)", pid)
	}
	if err := removeProjectReadyMarker(logDir, worktreeID); err != nil {
		return fmt.Errorf("failed to remove stale ready marker: %w", err)
	}

	// Build args for background process (exclude --background flag)
	args := []string{"watch"}
	if watchLogDir != "" {
		args = append(args, "--log-dir", watchLogDir)
	}
	args = append(args, rescanArgs()...)

	// Spawn background process
	var childPID int
	var exitCh <-chan struct{}
	if worktreeID != "" {
		childPID, exitCh, err = watchSpawnWorktree(logDir, worktreeID, args)
	} else {
		childPID, exitCh, err = watchSpawnBackground(logDir, args)
	}
	if err != nil {
		return fmt.Errorf("failed to start background process: %w", err)
	}

	// Wait for process to become ready or fail
	// Poll for ready file with timeout, also checking for early child exit
	const startupTimeout = 30 * time.Second
	const pollInterval = 250 * time.Millisecond
	isReady := func(expectedPID int) bool {
		if worktreeID != "" {
			return daemon.IsWorktreeReadyForPID(logDir, worktreeID, expectedPID)
		}
		return daemon.IsReadyForPID(logDir, expectedPID)
	}
	if err := watchWaitForReady(exitCh, childPID, isReady, startupTimeout, pollInterval); err != nil {
		primary := fmt.Errorf("background process failed to become ready: %w (check logs at %s)", err, logFile)
		return abortBackgroundStart(primary, childPID, exitCh, func() error {
			return removeProjectDaemonMarkers(logDir, worktreeID)
		})
	}
	fmt.Printf("Background watcher started (PID %d)\n", childPID)
	fmt.Printf("Logs: %s\n", logFile)
	if worktreeID != "" {
		fmt.Printf("Worktree ID: %s\n", worktreeID)
	}
	fmt.Printf("\nUse 'grepai watch --status' to check status\n")
	fmt.Printf("Use 'grepai watch --stop' to stop the watcher\n")
	return nil
}

func initializeEmbedder(ctx context.Context, cfg *config.Config) (embedder.Embedder, error) {
	emb, err := embedder.NewFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	type pinger interface {
		Ping(ctx context.Context) error
	}

	switch cfg.Embedder.Provider {
	case "ollama":
		if p, ok := emb.(pinger); ok {
			if err := p.Ping(ctx); err != nil {
				return nil, fmt.Errorf("cannot connect to Ollama: %w\nMake sure Ollama is running and has the %s model", err, cfg.Embedder.Model)
			}
		}
	case "lmstudio":
		if p, ok := emb.(pinger); ok {
			if err := p.Ping(ctx); err != nil {
				return nil, fmt.Errorf("cannot connect to LM Studio: %w\nMake sure LM Studio is running with the %s model loaded", err, cfg.Embedder.Model)
			}
		}
	}

	return emb, nil
}

func initializeStore(ctx context.Context, cfg *config.Config, projectRoot string) (store.VectorStore, error) {
	switch cfg.Store.Backend {
	case "gob":
		indexPath := config.GetIndexPath(projectRoot)
		gobStore := store.NewGOBStore(indexPath)
		if err := gobStore.Load(ctx); err != nil {
			return nil, fmt.Errorf("failed to load index: %w", err)
		}
		return gobStore, nil
	case "postgres":
		return store.NewPostgresStore(ctx, cfg.Store.Postgres.DSN, projectRoot, cfg.Embedder.GetDimensions(), cfg.Embedder.CacheNamespace())
	case "qdrant":
		collectionName := cfg.Store.Qdrant.Collection
		if collectionName == "" {
			collectionName = store.SanitizeCollectionName(projectRoot)
		}
		return store.NewQdrantStore(ctx, cfg.Store.Qdrant.Endpoint, cfg.Store.Qdrant.Port, cfg.Store.Qdrant.UseTLS, collectionName, cfg.Store.Qdrant.APIKey, cfg.Embedder.GetDimensions())
	default:
		return nil, fmt.Errorf("unknown storage backend: %s", cfg.Store.Backend)
	}
}

const configWriteThrottle = 30 * time.Second
const rpgDerivedFailureThreshold = 3

type rpgRealtimeManager struct {
	mu               sync.Mutex
	dirtyFiles       map[string]struct{}
	dirtyDerived     bool
	dirtyPersist     bool
	forceFull        bool
	lastDerivedRun   time.Time
	lastPersistRun   time.Time
	derivedFailures  int
	maxDirtyFileSize int
	onMutation       func()
}

func newRPGRealtimeManager(maxDirtyFiles int) *rpgRealtimeManager {
	if maxDirtyFiles < 1 {
		maxDirtyFiles = 1
	}
	return &rpgRealtimeManager{
		dirtyFiles:       make(map[string]struct{}),
		maxDirtyFileSize: maxDirtyFiles,
	}
}

func (m *rpgRealtimeManager) MarkFileDirty(filePath string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.dirtyDerived = true
	m.dirtyPersist = true
	if m.onMutation != nil {
		m.onMutation()
	}
	if filePath != "" {
		m.dirtyFiles[filePath] = struct{}{}
	}
	if len(m.dirtyFiles) > m.maxDirtyFileSize {
		m.forceFull = true
		m.dirtyFiles = make(map[string]struct{})
	}
}

func (m *rpgRealtimeManager) MarkPersistDirty() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dirtyPersist = true
	if m.onMutation != nil {
		m.onMutation()
	}
}

func (m *rpgRealtimeManager) ShouldPersist() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dirtyPersist
}

func (m *rpgRealtimeManager) MarkPersisted() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dirtyPersist = false
	m.lastPersistRun = time.Now()
}

func (m *rpgRealtimeManager) ScheduleFullReconcile() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forceFull = true
	m.dirtyDerived = true
}

func (m *rpgRealtimeManager) NextDerivedBatch(maxBatch int) ([]string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if maxBatch < 1 {
		maxBatch = 1
	}

	if !m.dirtyDerived && !m.forceFull {
		return nil, false
	}

	if m.forceFull {
		files := make([]string, 0, len(m.dirtyFiles))
		for f := range m.dirtyFiles {
			files = append(files, f)
		}
		m.forceFull = false
		m.dirtyDerived = false
		m.dirtyFiles = make(map[string]struct{})
		return files, true
	}

	files := make([]string, 0, maxBatch)
	for f := range m.dirtyFiles {
		files = append(files, f)
		delete(m.dirtyFiles, f)
		if len(files) >= maxBatch {
			break
		}
	}
	m.dirtyDerived = len(m.dirtyFiles) > 0
	return files, false
}

func (m *rpgRealtimeManager) MarkDerivedSuccess() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.derivedFailures = 0
	m.lastDerivedRun = time.Now()
}

func (m *rpgRealtimeManager) MarkDerivedFailure(files []string, full bool) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.dirtyDerived = true
	if full {
		m.forceFull = true
	}
	for _, f := range files {
		if f != "" {
			m.dirtyFiles[f] = struct{}{}
		}
	}
	m.derivedFailures++
	return m.derivedFailures
}

func (m *rpgRealtimeManager) Snapshot() (dirtyFiles int, dirtyPersist bool, lastDerivedRun, lastPersistRun time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.dirtyFiles), m.dirtyPersist, m.lastDerivedRun, m.lastPersistRun
}

func startRPGRealtimeWorkers(ctx context.Context, mutationFence *watchMutationFence, projectLabel string, symbolStore trace.SymbolStore, rpgEncoder *rpg.RPGEncoder, rpgStore rpg.RPGStore, watchCfg config.WatchConfig, manager *rpgRealtimeManager) watchMutationWorker {
	if manager == nil || rpgEncoder == nil || rpgStore == nil || symbolStore == nil {
		return completedWatchMutationWorker()
	}

	return startWatchMutationWorker(ctx, mutationFence, func(workerCtx context.Context) {
		derivedTicker := time.NewTicker(time.Duration(watchCfg.RPGDerivedDebounceMs) * time.Millisecond)
		persistTicker := time.NewTicker(time.Duration(watchCfg.RPGPersistIntervalMs) * time.Millisecond)
		reconcileTicker := time.NewTicker(time.Duration(watchCfg.RPGFullReconcileIntervalSec) * time.Second)
		defer derivedTicker.Stop()
		defer persistTicker.Stop()
		defer reconcileTicker.Stop()

		for {
			select {
			case <-workerCtx.Done():
				return

			case <-reconcileTicker.C:
				manager.ScheduleFullReconcile()
				log.Printf("rpg_full_reconcile_triggered=true project=%s reason=periodic", projectLabel)

			case <-derivedTicker.C:
				changedFiles, full := manager.NextDerivedBatch(watchCfg.RPGMaxDirtyFilesPerBatch)
				if !full && len(changedFiles) == 0 {
					continue
				}

				start := time.Now()
				var err error
				mode := "incremental"
				if full {
					mode = "full"
					err = rpgEncoder.RefreshDerivedEdgesFull(workerCtx, symbolStore)
				} else {
					err = rpgEncoder.RefreshDerivedEdgesIncremental(workerCtx, symbolStore, changedFiles)
				}

				if err != nil {
					failures := manager.MarkDerivedFailure(changedFiles, full)
					if failures >= rpgDerivedFailureThreshold {
						manager.ScheduleFullReconcile()
						log.Printf("rpg_full_reconcile_triggered=true project=%s reason=retry_threshold failures=%d", projectLabel, failures)
					}
					dirtyCount, _, _, _ := manager.Snapshot()
					log.Printf("Warning: rpg_derived_refresh_ms=%d project=%s mode=%s changed_files=%d rpg_dirty_files_count=%d err=%v",
						time.Since(start).Milliseconds(),
						projectLabel,
						mode,
						len(changedFiles),
						dirtyCount,
						err,
					)
					continue
				}

				manager.MarkDerivedSuccess()
				manager.MarkPersistDirty()
				dirtyCount, _, _, _ := manager.Snapshot()
				log.Printf("rpg_derived_refresh_ms=%d project=%s mode=%s changed_files=%d rpg_dirty_files_count=%d",
					time.Since(start).Milliseconds(),
					projectLabel,
					mode,
					len(changedFiles),
					dirtyCount,
				)

			case <-persistTicker.C:
				if !manager.ShouldPersist() {
					continue
				}

				start := time.Now()
				if err := rpgStore.Persist(workerCtx); err != nil {
					log.Printf("Warning: rpg_persist_ms=%d project=%s err=%v", time.Since(start).Milliseconds(), projectLabel, err)
					continue
				}
				manager.MarkPersisted()

				_, _, lastDerived, _ := manager.Snapshot()
				lagMs := int64(0)
				if !lastDerived.IsZero() {
					lagMs = time.Since(lastDerived).Milliseconds()
				}
				log.Printf("rpg_persist_ms=%d project=%s persist_lag_ms=%d", time.Since(start).Milliseconds(), projectLabel, lagMs)
			}
		}
	})
}

//nolint:unused // Retained for upcoming watch-loop refactor across fg/bg modes.
func runWatchLoop(ctx context.Context, st store.VectorStore, symbolStore *trace.GOBSymbolStore, w watchSource, idx *indexer.Indexer, scanner *indexer.Scanner, extractor *trace.RegexExtractor, tracedLanguages []string, projectRoot string, cfg *config.Config, isBackgroundChild bool, processors ...*framework.ProcessorRegistry) error {
	// Handle signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	loopStopCh := daemon.StopChannel()

	if !isBackgroundChild {
		fmt.Println("\nWatching for changes... (Press Ctrl+C to stop)")
	} else {
		log.Println("Watching for changes...")
	}

	// Periodic persist ticker
	persistTicker := time.NewTicker(30 * time.Second)
	defer persistTicker.Stop()

	// Config write throttling - only write every 30 seconds at most
	var lastConfigWrite time.Time

	// persistAndExit persists all stores before returning from the event loop.
	persistAndExit := func() error {
		persistScanSnapshot(ctx, idx, true)
		if err := st.Persist(ctx); err != nil {
			log.Printf("Warning: failed to persist index on shutdown: %v", err)
		}
		if err := symbolStore.Persist(ctx); err != nil {
			log.Printf("Warning: failed to persist symbol index on shutdown: %v", err)
		}
		return nil
	}

	// Event loop
	for {
		select {
		case <-sigChan:
			if !isBackgroundChild {
				fmt.Println("\nShutting down...")
			} else {
				log.Println("Shutting down...")
			}
			return persistAndExit()

		case <-loopStopCh:
			log.Println("Stop file detected, shutting down...")
			return persistAndExit()

		case <-persistTicker.C:
			persistScanSnapshot(ctx, idx, true)
			if err := st.Persist(ctx); err != nil {
				log.Printf("Warning: failed to persist index: %v", err)
			}
			if err := symbolStore.Persist(ctx); err != nil {
				log.Printf("Warning: failed to persist symbol index: %v", err)
			}

		case event := <-w.Events():
			if err := handleFileEvent(ctx, idx, scanner, extractor, symbolStore, nil, nil, tracedLanguages, projectRoot, cfg, &lastConfigWrite, nil, event, nil, nil, processors...); err != nil {
				w.Abort()
				return err
			}

		case err := <-w.Errors():
			_ = persistAndExit()
			return fmt.Errorf("filesystem watcher failed for %s: %w", projectRoot, err)
		}
	}
}

func runInitialScan(ctx context.Context, idx *indexer.Indexer, scanner *indexer.Scanner, extractor *trace.RegexExtractor, symbolStore *trace.GOBSymbolStore, tracedLanguages []string, lastIndexTime time.Time, isBackgroundChild bool, onScan func(current, total int, file string), onEmbed func(info indexer.BatchProgressInfo), processors ...*framework.ProcessorRegistry) (*indexer.IndexStats, error) {
	// Initial scan with progress
	if !isBackgroundChild {
		fmt.Println("\nPerforming initial scan...")
	} else {
		log.Println("Performing initial scan...")
	}

	var stats *indexer.IndexStats
	var err error
	if !isBackgroundChild {
		stats, err = idx.IndexAllWithBatchProgress(ctx,
			func(info indexer.ProgressInfo) {
				if onScan != nil {
					onScan(info.Current, info.Total, info.CurrentFile)
				} else {
					printProgress(info.Current, info.Total, info.CurrentFile)
				}
			},
			func(info indexer.BatchProgressInfo) {
				if onEmbed != nil {
					onEmbed(info)
				} else {
					printBatchProgress(info)
				}
			},
		)
		watchProgressOutput.clear()
		fmt.Println()
	} else {
		stats, err = idx.IndexAllWithBatchProgress(ctx, func(info indexer.ProgressInfo) {
			if onScan != nil {
				onScan(info.Current, info.Total, info.CurrentFile)
			}
		}, func(info indexer.BatchProgressInfo) {
			if onEmbed != nil {
				onEmbed(info)
			}
		})
	}

	if err != nil {
		return nil, fmt.Errorf("initial indexing failed: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if !isBackgroundChild {
		fmt.Printf("Initial scan complete: %d files indexed, %d chunks created, %d files removed, %d skipped (took %s)\n",
			stats.FilesIndexed, stats.ChunksCreated, stats.FilesRemoved, stats.FilesSkipped, stats.Duration.Round(time.Millisecond))
	} else {
		log.Printf("Initial scan complete: %d files indexed, %d chunks created, %d files removed, %d skipped (took %s)",
			stats.FilesIndexed, stats.ChunksCreated, stats.FilesRemoved, stats.FilesSkipped, stats.Duration.Round(time.Millisecond))
	}

	// Index symbols for traced languages
	if !isBackgroundChild {
		fmt.Println("Building symbol index...")
	} else {
		log.Println("Building symbol index...")
	}
	if err := reconcileSymbolScope(ctx, scanner, symbolStore); err != nil {
		return nil, err
	}
	symbolCount := 0
	files := stats.ScannedFiles

	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ext := strings.ToLower(filepath.Ext(file.Path))
		if !isTracedLanguage(ext, tracedLanguages) {
			continue
		}

		// Skip files that are unchanged since the last index run, already
		// tracked, and extracted by the current extractor version. The
		// mtime fast-path must also check the extractor signature —
		// otherwise an upgrade that ships better extraction never
		// re-processes files whose source didn't change.
		if !file.IsSymlink && !lastIndexTime.IsZero() {
			fileModTime := time.Unix(file.ModTime, 0)
			if (fileModTime.Before(lastIndexTime) || fileModTime.Equal(lastIndexTime)) && symbolStore.IsFileIndexed(file.Path) {
				if v, ok := symbolStore.GetFileExtractorVersion(file.Path); ok && v == extractor.Version() {
					continue
				}
			}
		}

		fileInfo, err := scanner.ScanFile(file.Path)
		if err != nil {
			if indexer.IsPathPolicyError(err) {
				return nil, err
			}
			log.Printf("Warning: failed to scan %s for symbols: %v", file.Path, err)
			continue
		}
		if fileInfo == nil {
			continue
		}

		// Skip extraction when BOTH the content hash AND the extractor
		// version match what was persisted last time. Content alone isn't
		// enough — a release that ships better extraction (new tree-sitter
		// grammar, expanded regex patterns, bug-fixed query) needs to
		// re-process unchanged files to surface the improved symbols.
		existingHash, hashOK := symbolStore.GetFileContentHash(fileInfo.Path)
		existingVersion, versionOK := symbolStore.GetFileExtractorVersion(fileInfo.Path)
		if hashOK && versionOK && existingHash == fileInfo.Hash && existingVersion == extractor.Version() {
			continue
		}

		symbols, refs, err := extractSymbolsWithFramework(ctx, extractor, fileInfo.Path, fileInfo.Content, processors...)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			log.Printf("Warning: failed to extract symbols from %s: %v", fileInfo.Path, err)
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := symbolStore.SaveFileWithSignature(ctx, fileInfo.Path, fileInfo.Hash, extractor.Version(), symbols, refs); err != nil {
			log.Printf("Warning: failed to save symbols for %s: %v", fileInfo.Path, err)
		}
		symbolCount += len(symbols)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := symbolStore.Persist(ctx); err != nil {
		log.Printf("Warning: failed to persist symbol index: %v", err)
	}
	if !isBackgroundChild {
		fmt.Printf("Symbol index built: %d symbols extracted\n", symbolCount)
	} else {
		log.Printf("Symbol index built: %d symbols extracted", symbolCount)
	}

	return stats, nil
}

// discoverWorktreesForWatch discovers linked worktrees and auto-initializes them.
// Only discovers from the main worktree; returns nil for linked worktrees.
// Discovery can be disabled with watch.discover_worktrees: false in config.
func discoverWorktreesForWatch(projectRoot string) []string {
	projectRootCanonical := canonicalPath(projectRoot)

	gitInfo, err := git.Detect(projectRoot)
	if err != nil {
		return nil
	}

	// Only the main worktree discovers linked worktrees
	if gitInfo.IsWorktree {
		return nil
	}

	// Respect the opt-out. Re-checked on every discovery pass, so toggling the
	// option takes effect on the supervisor's next reconcile without a restart.
	// Only the main worktree's config is consulted: discovery never runs from
	// linked worktrees, so the key is ignored in their config copies.
	cfg, err := config.Load(projectRoot)
	if err != nil {
		// Fail closed: a torn/invalid config (e.g. saved mid-edit between two
		// reconcile passes) must not re-enable discovery behind the user's
		// back — discovery auto-initializes worktrees (creates .grepai/,
		// edits .gitignore), which is not free to undo. Skipping a pass is:
		// the next successful load resumes discovery.
		log.Printf("Warning: skipping worktree discovery: failed to load config for %s: %v", projectRoot, err)
		return nil
	}
	if !cfg.Watch.WorktreeDiscoveryEnabled() {
		return nil
	}

	// Run git worktree list
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "git", "-C", projectRoot, "worktree", "list", "--porcelain")
	output, err := cmd.Output()
	if err != nil {
		return nil
	}

	var worktrees []string
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(output), "\n") {
		if strings.HasPrefix(line, "worktree ") {
			wtPath := strings.TrimPrefix(line, "worktree ")
			wtPathCanonical := canonicalPath(wtPath)
			// Skip the main worktree itself
			if wtPathCanonical == projectRootCanonical {
				continue
			}
			// Guard against duplicated aliases pointing to the same path.
			if seen[wtPathCanonical] {
				continue
			}
			seen[wtPathCanonical] = true
			// Auto-init .grepai/ if needed (FindProjectRoot does this when called
			// from within the worktree, but we're not in it, so init manually)
			if _, loadErr := config.Load(wtPathCanonical); loadErr != nil {
				// Auto-init from main
				if initErr := config.AutoInitWorktree(wtPathCanonical, projectRootCanonical); initErr != nil {
					log.Printf("Warning: failed to auto-init worktree %s: %v", wtPathCanonical, initErr)
					continue
				}
				log.Printf("Auto-initialized worktree: %s", wtPathCanonical)
			}
			worktrees = append(worktrees, wtPathCanonical)
		}
	}
	return worktrees
}

func canonicalPath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	return filepath.Clean(path)
}

// buildFrameworkRegistry builds the per-project processors. projectRoot is the
// absolute project directory: the indexer passes project-relative file paths,
// and a workspace watcher's cwd is the workspace folder, not the project.
func buildFrameworkRegistry(cfg *config.Config, projectRoot string) *framework.ProcessorRegistry {
	regCfg := framework.RegistryConfig{
		Enabled:      cfg.Framework.Enabled,
		Mode:         cfg.Framework.Mode,
		NodePath:     cfg.Framework.NodePath,
		EnableVue:    cfg.Framework.Frameworks.Vue.Enabled,
		EnableSvelte: cfg.Framework.Frameworks.Svelte.Enabled,
		EnableAstro:  cfg.Framework.Frameworks.Astro.Enabled,
		EnableSolid:  cfg.Framework.Frameworks.Solid.Enabled,
	}

	return framework.NewProcessorRegistry(
		regCfg,
		framework.NewVueProcessor(cfg.Framework.NodePath, projectRoot),
		&framework.SvelteProcessor{},
		&framework.AstroProcessor{},
		&framework.SolidProcessor{},
	)
}

// watchProject runs the full watch lifecycle for a single project.
// The embedder is shared across all projects to avoid duplicate connections.
// If onReady is non-nil, it is called once after initial indexing and watcher start.
type watchEventObserver func(projectRoot string, event watcher.FileEvent)

type watchSessionLifecycleObserver func(projectRoot, state, note string)
type watchSessionEventObserver func(projectRoot string, event watcher.FileEvent)

const (
	sessionShutdownTimeout = 2 * time.Second
	maxSessionRetryBackoff = 30 * time.Second
)

func watchProject(ctx context.Context, projectRoot string, emb embedder.Embedder, isBackgroundChild bool, onReady func()) error {
	return watchProjectWithEventObserver(ctx, projectRoot, emb, isBackgroundChild, onReady, nil, nil, nil, nil, nil, nil, nil)
}

func watchProjectWithEventObserver(ctx context.Context, projectRoot string, emb embedder.Embedder, isBackgroundChild bool, onReady func(), onEvent watchEventObserver, onScan func(current, total int, file string), onEmbed func(info indexer.BatchProgressInfo), onRPG func(step string, current, total int), onActivity watchActivityObserver, onStats watchStatsObserver, onFatal func()) error {
	return runProjectWatchWithWriterLock(projectRoot, func(canonicalRoot string) error {
		return watchProjectWithEventObserverAndFence(ctx, canonicalRoot, emb, isBackgroundChild, onReady, onEvent, onScan, onEmbed, onRPG, onActivity, onStats, onFatal, newWatchMutationFence())
	})
}

func runProjectWatchWithWriterLock(projectRoot string, run func(canonicalRoot string) error) (err error) {
	writerLock, err := fileutil.AcquireProjectWriterLock(projectRoot)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := writerLock.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to release writer lock for project %s: %w", writerLock.ProjectRoot(), closeErr)
		}
	}()
	return run(writerLock.ProjectRoot())
}

type watchProjectStartupWiring struct {
	beforeWatcherRegistration func(context.Context)
	initializeStore           func(context.Context, *config.Config, string) (store.VectorStore, error)
}

func watchProjectWithEventObserverAndFence(ctx context.Context, projectRoot string, emb embedder.Embedder, isBackgroundChild bool, onReady func(), onEvent watchEventObserver, onScan func(current, total int, file string), onEmbed func(info indexer.BatchProgressInfo), onRPG func(step string, current, total int), onActivity watchActivityObserver, onStats watchStatsObserver, onFatal func(), mutationFence *watchMutationFence, startupWiring ...watchProjectStartupWiring) (resultErr error) {
	var fatalOnce sync.Once
	notifyFatal := func() {
		fatalOnce.Do(func() {
			if onFatal != nil {
				onFatal()
			}
		})
	}
	startupCtx, finishStartup, err := mutationFence.admit(ctx)
	if err != nil {
		if isFatalWatcherError(err) {
			mutationFence.failWithCause(err, nil, notifyFatal)
		}
		return err
	}
	defer func() {
		if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
			resultErr = cause
		}
		if isFatalWatcherError(resultErr) {
			mutationFence.failWithCause(resultErr, nil, notifyFatal)
		}
	}()
	defer finishStartup()

	// Load configuration
	cfg, err := config.Load(projectRoot)
	if err != nil {
		return fmt.Errorf("failed to load config for %s: %w", projectRoot, err)
	}
	if err := startupCtx.Err(); err != nil {
		return context.Cause(startupCtx)
	}

	log.Printf("Watching project: %s (backend: %s)", projectRoot, cfg.Store.Backend)

	// Initialize store
	storeInitializer := initializeStore
	if len(startupWiring) > 0 && startupWiring[0].initializeStore != nil {
		storeInitializer = startupWiring[0].initializeStore
	}
	st, err := storeInitializer(startupCtx, cfg, projectRoot)
	if err != nil {
		return err
	}
	abortStores := false
	defer func() { closeWithMutationFence(ctx, mutationFence, &abortStores, st.Close) }()
	if err := startupCtx.Err(); err != nil {
		return context.Cause(startupCtx)
	}

	// waitUnwatched keeps the session alive without a file watcher: the
	// project is not built, or live watching cannot start from saved state.
	// It reports ready (there is nothing more a start may do) and returns
	// when the session is stopped. Nothing is scanned to get out of it.
	waitUnwatched := func(reason string) error {
		if !isBackgroundChild {
			fmt.Printf("%s\n", reason)
		}
		log.Print(reason)
		finishStartup()
		if err := mutationFence.ready(func() error {
			if onReady != nil {
				onReady()
			}
			return nil
		}); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}
	// An explicit rescan (--rescan) is the only start that discovers rule
	// files, walks the tree and registers directories by listing them.
	rebuild := watchRescan

	// Initialize ignore matcher
	var ignoreMatcher *indexer.IgnoreMatcher
	if rebuild {
		if err := os.MkdirAll(config.GetConfigDir(projectRoot), 0755); err != nil {
			return fmt.Errorf("failed to create config folder for %s: %w", projectRoot, err)
		}
		ignoreMatcher, err = indexer.NewIgnoreMatcher(projectRoot, cfg.Ignore, cfg.ExternalGitignore)
		if err == nil {
			err = ignoreMatcher.SaveRuleFiles()
		}
	} else {
		ignoreMatcher, err = indexer.NewSavedIgnoreMatcher(projectRoot, cfg.Ignore, cfg.ExternalGitignore)
		if errors.Is(err, indexer.ErrIgnoreRulesNotSaved) {
			coverage, readErr := indexer.ReadCoverage(projectRoot)
			if readErr != nil {
				return fmt.Errorf("read coverage for %s: %w", projectRoot, readErr)
			}
			if coverage.Built {
				coverage, gapErr := indexer.RecordCoverageGap(projectRoot, indexer.GapIgnoreManifestMissing, "saved ignore rules are missing; live indexing is off")
				if gapErr != nil {
					return gapErr
				}
				log.Printf("[%s] coverage: %s", projectRoot, coverage.Summary())
				return waitUnwatched(fmt.Sprintf("Live indexing is off for %s: saved ignore rules are missing. Run 'grepai watch --rescan'.", projectRoot))
			}
			return waitUnwatched(fmt.Sprintf("Index not built for %s: run 'grepai watch --rescan'", projectRoot))
		}
	}
	if err != nil {
		abortStores = isFatalWatcherError(err)
		return fmt.Errorf("failed to initialize ignore matcher: %w", err)
	}

	// Initialize scanner
	scanner := indexer.NewScanner(projectRoot, ignoreMatcher).
		WithCustomExtensions(cfg.Chunking.CustomExtensions)

	// Initialize chunker
	chunker := indexer.NewChunker(cfg.Chunking.Size, cfg.Chunking.Overlap)
	processorRegistry := buildFrameworkRegistry(cfg, projectRoot)

	// Initialize indexer
	idx := indexer.NewIndexer(projectRoot, st, emb, chunker, scanner, cfg.Watch.LastIndexTime, processorRegistry)

	// Initialize symbol store and extractor
	symbolStore := trace.NewGOBSymbolStore(config.GetSymbolIndexPath(projectRoot))
	if err := symbolStore.Load(startupCtx); err != nil {
		log.Printf("Warning: failed to load symbol index for %s: %v", projectRoot, err)
	} else {
		compactSparseSymbolStore(startupCtx, symbolStore, projectRoot)
	}
	defer func() { closeWithMutationFence(ctx, mutationFence, &abortStores, symbolStore.Close) }()
	if err := startupCtx.Err(); err != nil {
		return context.Cause(startupCtx)
	}

	extractor := trace.NewRegexExtractor()
	// An unchanged source tree must not hide changed chunking/trace rules.
	scopeCfg := *cfg
	scopeCfg.Watch.LastIndexTime = time.Time{}
	if scope, err := json.Marshal([]any{"project-scope-v1", scopeCfg, extractor.Version()}); err != nil {
		return fmt.Errorf("scan rules: %w", err)
	} else {
		idx.SetReconciliationScope(fmt.Sprintf("%x", sha256.Sum256(scope)))
	}
	if !rebuild && !idx.Coverage().Built {
		return waitUnwatched(fmt.Sprintf("Index not built for %s: run 'grepai watch --rescan'", projectRoot))
	}

	// Initialize RPG if enabled.
	var rpgEncoder *rpg.RPGEncoder
	var rpgStore rpg.RPGStore
	if cfg.RPG.Enabled {
		rpgStore = rpg.NewGOBRPGStore(config.GetRPGIndexPath(projectRoot))
		if err := rpgStore.Load(startupCtx); err != nil {
			log.Printf("Warning: failed to load RPG index for %s: %v", projectRoot, err)
		}
		if err := startupCtx.Err(); err != nil {
			return context.Cause(startupCtx)
		}

		var featureExtractor rpg.FeatureExtractor
		switch cfg.RPG.FeatureMode {
		case "llm", "hybrid":
			if cfg.RPG.LLMEndpoint == "" || cfg.RPG.LLMModel == "" {
				log.Printf("Warning: RPG feature_mode=%q but llm_endpoint or llm_model is empty, falling back to local extractor", cfg.RPG.FeatureMode)
				featureExtractor = rpg.NewLocalExtractor()
			} else {
				featureExtractor = rpg.NewLLMExtractor(rpg.LLMExtractorConfig{
					Provider: cfg.RPG.LLMProvider,
					Model:    cfg.RPG.LLMModel,
					Endpoint: cfg.RPG.LLMEndpoint,
					APIKey:   cfg.RPG.LLMAPIKey,
					Timeout:  time.Duration(cfg.RPG.LLMTimeoutMs) * time.Millisecond,
				})
			}
		default:
			featureExtractor = rpg.NewLocalExtractor()
		}

		rpgEncoder = rpg.NewRPGEncoder(rpgStore, featureExtractor, projectRoot, rpg.RPGEncoderConfig{
			DriftThreshold:       cfg.RPG.DriftThreshold,
			MaxTraversalDepth:    cfg.RPG.MaxTraversalDepth,
			FeatureGroupStrategy: cfg.RPG.FeatureGroupStrategy,
		})
	}

	if rpgStore != nil {
		defer func() { closeWithMutationFence(ctx, mutationFence, &abortStores, rpgStore.Close) }()
	}

	tracedLanguages := cfg.Trace.EnabledLanguages
	if len(tracedLanguages) == 0 {
		tracedLanguages = config.DefaultConfig().Trace.EnabledLanguages
	}
	var replayPaths []string
	if rebuild {
		// The explicit build: walk, index, symbols, RPG, then the record.
		// In multi-worktree mode callers pass isBackgroundChild=true for non-interactive output.
		stats, err := runInitialScan(startupCtx, idx, scanner, extractor, symbolStore, tracedLanguages, cfg.Watch.LastIndexTime, isBackgroundChild, onScan, onEmbed, processorRegistry)
		if err != nil {
			abortStores = isFatalWatcherError(err)
			if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
				return cause
			}
			return err
		}
		if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
			return cause
		}

		if stats.FilesIndexed > 0 || stats.ChunksCreated > 0 {
			cfg.Watch.LastIndexTime = time.Now()
			if err := cfg.Save(projectRoot); err != nil {
				log.Printf("Warning: failed to save config: %v", err)
			}
		}

		if rpgEncoder != nil {
			if err := rpgEncoder.BuildFull(startupCtx, symbolStore, st, onRPG); err != nil {
				log.Printf("Warning: failed to build RPG graph for %s: %v", projectRoot, err)
			} else {
				rpgStats := rpgEncoder.Stats()
				log.Printf("RPG graph built for %s: %d nodes, %d edges", projectRoot, rpgStats.TotalNodes, rpgStats.TotalEdges)
			}
		}
		if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
			return cause
		}
		// The record is written only once the walk finished; an interrupted
		// build leaves the project unbuilt.
		if err := idx.WriteScanSnapshot(startupCtx); err != nil {
			return err
		}
		if err := idx.MarkBuilt(stats.FilesFailed); err != nil {
			return err
		}
	} else {
		// No scan. State what this start cannot know, then replay only the
		// changes the journal names.
		if err := recordWatchRestart(startupCtx, projectRoot, idx, ignoreMatcher, symbolStore, tracedLanguages); err != nil {
			abortStores = isFatalWatcherError(err)
			return err
		}
		replayPaths = idx.PendingPaths()
	}

	// replaySavedChanges rechecks exactly the paths the journal named when
	// this start began. A live start registers the watcher first, so an edit
	// made during a long replay is journaled and queued instead of missed.
	replayed := false
	replaySavedChanges := func() error {
		if replayed {
			return nil
		}
		replayed = true
		var lastConfigWrite time.Time
		for _, rel := range replayPaths {
			if err := startupCtx.Err(); err != nil {
				return context.Cause(startupCtx)
			}
			event := watcher.FileEvent{Type: watcher.EventModify, Path: rel}
			if _, statErr := os.Stat(filepath.Join(projectRoot, rel)); errors.Is(statErr, os.ErrNotExist) {
				event.Type = watcher.EventDelete
			}
			if err := handleFileEvent(startupCtx, idx, scanner, extractor, symbolStore, rpgEncoder, st, tracedLanguages, projectRoot, cfg, &lastConfigWrite, nil, event, nil, nil, processorRegistry); err != nil {
				abortStores = isFatalWatcherError(err)
				return err
			}
		}
		if len(replayPaths) > 0 {
			if err := symbolStore.Persist(startupCtx); err != nil {
				log.Printf("Warning: failed to persist symbol index: %v", err)
			}
			if err := idx.PersistScanSnapshot(startupCtx, true); err != nil {
				log.Printf("Warning: %v", err)
			}
			// Counted after the save: what is left is failed work plus
			// changes accepted during the replay, which the writer takes next.
			log.Printf("Replayed %d saved change(s); %d still pending", len(replayPaths), len(idx.PendingPaths()))
		}

		emitInitialStatsSnapshot(startupCtx, st, symbolStore, projectRoot, onStats)

		if err := st.Persist(startupCtx); err != nil {
			log.Printf("Warning: failed to persist index: %v", err)
		}
		if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
			return cause
		}
		if rpgStore != nil {
			if err := rpgStore.Persist(startupCtx); err != nil {
				log.Printf("Warning: failed to persist RPG graph: %v", err)
			}
		}
		if cause := context.Cause(startupCtx); isFatalWatcherError(cause) {
			return cause
		}
		return nil
	}
	if rebuild {
		// The build just covered every file; nothing is replayed.
		if err := replaySavedChanges(); err != nil {
			return err
		}
	}
	// Initialize watcher
	if len(startupWiring) > 0 && startupWiring[0].beforeWatcherRegistration != nil {
		startupWiring[0].beforeWatcherRegistration(startupCtx)
	}
	if err := startupCtx.Err(); err != nil {
		return context.Cause(startupCtx)
	}
	// Without live watching the index changes only through an explicit
	// rescan. That is recorded and the session stays up; it is not retried
	// by scanning. Saved changes are still replayed.
	unwatched := func(cause error) error {
		if err := replaySavedChanges(); err != nil {
			return err
		}
		if err := idx.AddCoverageGap(indexer.GapNoLiveWatch, cause.Error()); err != nil {
			return err
		}
		return waitUnwatched(fmt.Sprintf("Live file watching is off for %s: %v. Run 'grepai watch --rescan' to rebuild.", projectRoot, cause))
	}
	w, err := watcher.NewWatcher(projectRoot, ignoreMatcher, cfg.Watch.DebounceMs)
	if errors.Is(err, watcher.ErrLiveWatchUnsupported) {
		return unwatched(err)
	}
	if err != nil {
		abortStores = isFatalWatcherError(err)
		return fmt.Errorf("failed to initialize watcher for %s: %w", projectRoot, err)
	}
	w.SetAdmission(liveEventAdmission(idx))
	abortWatcherClose := false
	defer func() {
		if !abortWatcherClose {
			_ = w.Close()
		}
	}()

	if rebuild {
		err = w.StartWithWalk(ctx)
	} else {
		err = w.Start(ctx)
	}
	if errors.Is(err, watcher.ErrWatchDirsNotSaved) {
		return unwatched(err)
	}
	if err != nil {
		abortStores = isFatalWatcherError(err)
		abortWatcherClose = abortStores
		return fmt.Errorf("failed to start watcher for %s: %w", projectRoot, err)
	}
	if missing := w.UnregisteredDirs(); missing > 0 {
		if err := idx.AddCoverageGap(indexer.GapWatchDirsIncomplete, fmt.Sprintf("%d saved director(ies) could not be watched", missing)); err != nil {
			return err
		}
	}
	if !mutationFence.addWatcher(w) {
		abortStores = true
		abortWatcherClose = true
		w.Abort()
		return fmt.Errorf("watcher failed before event admission for %s: %w", projectRoot, errWatchMutationAdmissionClosed)
	}
	defer mutationFence.removeWatcher(w)
	if err := replaySavedChanges(); err != nil {
		if abortStores {
			abortWatcherClose = true
			w.Abort()
		}
		return err
	}
	closeLive, err := fileutil.AcquireLiveWatchLock(projectRoot)
	if err != nil {
		return fmt.Errorf("publish live watch for %s: %w", projectRoot, err)
	}
	defer func() {
		if err := closeLive(); err != nil {
			log.Printf("Warning: release live watch for %s: %v", projectRoot, err)
		}
	}()
	log.Printf("[%s] coverage: %s", projectRoot, idx.Coverage().Summary())
	finishStartup()

	if err := mutationFence.ready(func() error {
		if onReady != nil {
			onReady()
		}
		return nil
	}); err != nil {
		abortWatcherClose = true
		abortStores = true
		fatalErr := err
		if !isFatalWatcherError(fatalErr) {
			fatalErr = &watcher.FatalError{Operation: "publish watcher readiness", Path: projectRoot, Cause: err}
		}
		mutationFence.failWithCause(fatalErr, w.Abort, notifyFatal)
		return fmt.Errorf("watcher failed before readiness for %s: %w", projectRoot, fatalErr)
	}

	// Run watch loop (responds to ctx.Done() for graceful shutdown)
	err = runProjectWatchLoopWithFence(ctx, st, symbolStore, w, idx, scanner, extractor, rpgEncoder, rpgStore, tracedLanguages, projectRoot, cfg, onEvent, onActivity, onStats, notifyFatal, mutationFence, processorRegistry)
	abortStores = isFatalWatcherError(err)
	abortWatcherClose = abortStores
	return err
}

func emitInitialStatsSnapshot(ctx context.Context, vectorStore store.VectorStore, symbolStore trace.SymbolStore, projectRoot string, onStats watchStatsObserver) {
	if onStats == nil {
		return
	}

	var delta watchStatsDelta
	hasSnapshot := false

	if vectorStore != nil {
		stats, err := vectorStore.GetStats(ctx)
		if err != nil {
			log.Printf("Warning: failed to read vector stats snapshot: %v", err)
		} else if stats != nil {
			delta.FilesIndexed = stats.TotalFiles
			delta.ChunksCreated = stats.TotalChunks
			hasSnapshot = true
		}
	}

	if symbolStore != nil {
		stats, err := symbolStore.GetStats(ctx)
		if err != nil {
			log.Printf("Warning: failed to read symbol stats snapshot: %v", err)
		} else if stats != nil {
			delta.SymbolsFound = stats.TotalSymbols
			hasSnapshot = true
		}
	}

	if hasSnapshot {
		delta.Snapshot = true
		onStats(projectRoot, delta)
	}
}

func runProjectWatchLoop(ctx context.Context, st store.VectorStore, symbolStore *trace.GOBSymbolStore, w watchSource, idx *indexer.Indexer, scanner *indexer.Scanner, extractor *trace.RegexExtractor, rpgEncoder *rpg.RPGEncoder, rpgStore rpg.RPGStore, tracedLanguages []string, projectRoot string, cfg *config.Config, onEvent watchEventObserver, onActivity watchActivityObserver, onStats watchStatsObserver, onFatal func(), processors ...*framework.ProcessorRegistry) error {
	mutationFence := newWatchMutationFence()
	if !mutationFence.addWatcher(w) {
		return errWatchMutationAdmissionClosed
	}
	defer mutationFence.removeWatcher(w)
	return runProjectWatchLoopWithFence(ctx, st, symbolStore, w, idx, scanner, extractor, rpgEncoder, rpgStore, tracedLanguages, projectRoot, cfg, onEvent, onActivity, onStats, onFatal, mutationFence, processors...)
}

func runProjectWatchLoopWithFence(ctx context.Context, st store.VectorStore, symbolStore *trace.GOBSymbolStore, w watchSource, idx *indexer.Indexer, scanner *indexer.Scanner, extractor *trace.RegexExtractor, rpgEncoder *rpg.RPGEncoder, rpgStore rpg.RPGStore, tracedLanguages []string, projectRoot string, cfg *config.Config, onEvent watchEventObserver, onActivity watchActivityObserver, onStats watchStatsObserver, onFatal func(), mutationFence *watchMutationFence, processors ...*framework.ProcessorRegistry) error {
	persistTicker := time.NewTicker(30 * time.Second)
	defer persistTicker.Stop()
	fatalMonitorCtx, stopFatalMonitor := context.WithCancel(ctx)
	fatalMonitorDone := make(chan struct{})
	defer func() {
		stopFatalMonitor()
		<-fatalMonitorDone
	}()
	fatalChan := make(chan error, 1)
	go func() {
		defer close(fatalMonitorDone)
		select {
		case <-fatalMonitorCtx.Done():
			return
		case err := <-w.Errors():
			primary := fmt.Errorf("filesystem watcher failed for %s: %w", projectRoot, err)
			mutationFence.failWithCause(primary, w.Abort, onFatal)
			fatalChan <- primary
		}
	}()

	var lastConfigWrite time.Time
	var coverageState indexer.CoverageState
	if idx != nil {
		coverageState = idx.Coverage().State
	}
	var rpgManager *rpgRealtimeManager
	rpgWorker := completedWatchMutationWorker()
	if rpgEncoder != nil && rpgStore != nil {
		rpgManager = newRPGRealtimeManager(cfg.Watch.RPGMaxDirtyFilesPerBatch)
		rpgWorker = startRPGRealtimeWorkers(ctx, mutationFence, projectRoot, symbolStore, rpgEncoder, rpgStore, cfg.Watch, rpgManager)
	}
	persistAndShutdown := func() {
		mutationFence.cleanup(ctx, func() {
			<-rpgWorker.done
			persistScanSnapshot(ctx, idx, true)
			if err := st.Persist(ctx); err != nil {
				log.Printf("Warning: failed to persist index on shutdown for %s: %v", projectRoot, err)
			}
			if err := symbolStore.Persist(ctx); err != nil {
				log.Printf("Warning: failed to persist symbol index on shutdown for %s: %v", projectRoot, err)
			}
			if rpgStore != nil {
				if err := rpgStore.Persist(ctx); err != nil {
					log.Printf("Warning: failed to persist RPG graph on shutdown for %s: %v", projectRoot, err)
				}
			}
		})
	}

	for {
		select {
		case <-ctx.Done():
			if cause := context.Cause(ctx); isFatalWatcherError(cause) {
				mutationFence.failWithCause(cause, w.Abort, onFatal)
				return cause
			}
			persistAndShutdown()
			return nil

		case <-persistTicker.C:
			if err := persistProjectPeriodically(ctx, mutationFence, st, symbolStore, rpgStore, projectRoot, idx); err != nil {
				if ctx.Err() != nil {
					persistAndShutdown()
					return nil
				}
				primary := fmt.Errorf("filesystem watcher failed during periodic persistence for %s: %w", projectRoot, err)
				mutationFence.failWithCause(primary, w.Abort, onFatal)
				return primary
			}

		case event := <-w.Events():
			var eventErr error
			if err := mutationFence.handle(ctx, func(eventCtx context.Context) {
				if onEvent != nil {
					onEvent(projectRoot, event)
				}
				eventErr = handleFileEvent(eventCtx, idx, scanner, extractor, symbolStore, rpgEncoder, st, tracedLanguages, projectRoot, cfg, &lastConfigWrite, rpgManager, event, onActivity, onStats, processors...)
			}); err != nil {
				if ctx.Err() != nil {
					persistAndShutdown()
					return nil
				}
				primary := fmt.Errorf("filesystem watcher failed during event admission for %s: %w", projectRoot, err)
				mutationFence.failWithCause(primary, w.Abort, onFatal)
				return primary
			}

			if eventErr != nil {
				mutationFence.failWithCause(eventErr, w.Abort, onFatal)
				return eventErr
			}
			if idx == nil {
				continue
			}
			if c := idx.Coverage(); c.State != coverageState {
				log.Printf("[%s] coverage: %s", projectRoot, c.Summary())
				coverageState = c.State
			}

		case err := <-fatalChan:
			return err
		}
	}
}

type watchProjectRunner func(ctx context.Context, projectRoot string, emb embedder.Embedder, isBackgroundChild bool, onReady func()) error

func startProjectWatch(g *errgroup.Group, gCtx context.Context, projectRoot string, emb embedder.Embedder, makeOnReady func() func(), startFn watchProjectRunner) {
	g.Go(func() error {
		onReady := makeOnReady()
		return startFn(gCtx, projectRoot, emb, true, onReady)
	})
}

func waitForProjectsReady(ctx context.Context, total int, readyCh <-chan struct{}) error {
	ready := 0
	for ready < total {
		select {
		case <-readyCh:
			ready++
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type watchSupervisorSessionRunner func(
	ctx context.Context,
	projectRoot string,
	emb embedder.Embedder,
	isBackgroundChild bool,
	onReady func(),
	onEvent watchSessionEventObserver,
	onScan func(current, total int, file string),
	onEmbed func(info indexer.BatchProgressInfo),
	onRPG func(step string, current, total int),
	onActivity watchActivityObserver,
	onStats watchStatsObserver,
) error

type watchInitialReadySelector func(mainRoot, projectRoot string) bool

type dynamicWatchSupervisorConfig struct {
	isBackgroundChild     bool
	initialLinkedWorktree []string
	// knownWorktrees is what a start watches (the saved registry);
	// discoverWorktrees is the real discovery, run when worktreeChanges
	// reports that git added or removed a worktree.
	knownWorktrees       func(projectRoot string) []string
	discoverWorktrees    func(projectRoot string) []string
	worktreeChanges      func(ctx context.Context, mainRoot string) <-chan struct{}
	sessionRunner        watchSupervisorSessionRunner
	startupWiring        watchProjectStartupWiring
	lifecycleObserver    watchSessionLifecycleObserver
	eventObserver        watchSessionEventObserver
	scanObserver         func(current, total int, file string)
	embedObserver        func(info indexer.BatchProgressInfo)
	rpgObserver          func(step string, current, total int)
	activityObserver     watchActivityObserver
	statsObserver        watchStatsObserver
	scopeObserver        func(totalProjects int)
	initialReadyObserver func(totalProjects int) error
	initialReadySelector watchInitialReadySelector
	fatalObserver        func()
	mutationFence        *watchMutationFence
	retryBackoff         func(attempt int) time.Duration
}

type dynamicWatchSupervisorOption func(*dynamicWatchSupervisorConfig)

func withWatchSupervisorBackgroundChild(isBackgroundChild bool) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.isBackgroundChild = isBackgroundChild
	}
}

func withWatchSupervisorInitialLinkedWorktrees(linked []string) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		if linked == nil {
			cfg.initialLinkedWorktree = nil
			return
		}
		cfg.initialLinkedWorktree = append([]string(nil), linked...)
	}
}

// withWatchSupervisorDiscoverWorktrees replaces both the saved registry a
// start reads and the discovery a worktree change runs.
func withWatchSupervisorDiscoverWorktrees(discover func(projectRoot string) []string) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.knownWorktrees = discover
		cfg.discoverWorktrees = discover
	}
}

func withWatchSupervisorWorktreeChanges(changes func(ctx context.Context, mainRoot string) <-chan struct{}) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.worktreeChanges = changes
	}
}

func withWatchSupervisorSessionRunner(runner watchSupervisorSessionRunner) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.sessionRunner = runner
	}
}

func withWatchSupervisorLifecycleObserver(observer watchSessionLifecycleObserver) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.lifecycleObserver = observer
	}
}

func withWatchSupervisorEventObserver(observer watchSessionEventObserver) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.eventObserver = observer
	}
}

func withWatchSupervisorScanObserver(observer func(current, total int, file string)) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.scanObserver = observer
	}
}

func withWatchSupervisorEmbedObserver(observer func(info indexer.BatchProgressInfo)) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.embedObserver = observer
	}
}

func withWatchSupervisorRPGObserver(observer func(step string, current, total int)) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.rpgObserver = observer
	}
}

func withWatchSupervisorScopeObserver(observer func(totalProjects int)) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.scopeObserver = observer
	}
}

func withWatchSupervisorInitialReadyObserver(observer func(totalProjects int) error) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.initialReadyObserver = observer
	}
}

func withWatchSupervisorInitialReadySelector(selector watchInitialReadySelector) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.initialReadySelector = selector
	}
}

func withWatchSupervisorFatalObserver(observer func()) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.fatalObserver = observer
	}
}

func withWatchSupervisorMutationFence(fence *watchMutationFence) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.mutationFence = fence
	}
}

func withWatchSupervisorActivityObserver(observer watchActivityObserver) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.activityObserver = observer
	}
}

func withWatchSupervisorStatsObserver(observer watchStatsObserver) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.statsObserver = observer
	}
}

func withWatchSupervisorRetryBackoff(backoff func(attempt int) time.Duration) dynamicWatchSupervisorOption {
	return func(cfg *dynamicWatchSupervisorConfig) {
		cfg.retryBackoff = backoff
	}
}

func newDynamicWatchSupervisorConfig() dynamicWatchSupervisorConfig {
	return dynamicWatchSupervisorConfig{
		knownWorktrees:    knownWorktreesForWatch,
		discoverWorktrees: refreshWorktreeRegistry,
		worktreeChanges:   gitWorktreeChanges,
		mutationFence:     newWatchMutationFence(),
		retryBackoff:      computeWatchSessionRetryBackoff,
	}
}

type watchSessionHandle struct {
	cancel      context.CancelFunc
	generation  int
	initial     bool
	ready       bool
	markedClose bool
}

type watchSessionResult struct {
	projectRoot string
	generation  int
	err         error
}

type watchSessionReady struct {
	projectRoot string
	generation  int
}

type watchSessionRetrySignal struct {
	projectRoot string
	attempt     int
}

type watchStatsDelta struct {
	FilesIndexed  int
	FilesRemoved  int
	ChunksCreated int
	ChunksRemoved int
	SymbolsFound  int
	SymbolsLost   int
	Snapshot      bool
}

type watchActivityObserver func(state, file string)
type watchStatsObserver func(projectRoot string, delta watchStatsDelta)

func runDynamicWatchSupervisor(ctx context.Context, mainRoot string, emb embedder.Embedder, opts ...dynamicWatchSupervisorOption) error {
	mainRoot = canonicalPath(mainRoot)
	cfg := newDynamicWatchSupervisorConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.knownWorktrees == nil {
		cfg.knownWorktrees = knownWorktreesForWatch
	}
	if cfg.discoverWorktrees == nil {
		cfg.discoverWorktrees = refreshWorktreeRegistry
	}
	if cfg.worktreeChanges == nil {
		cfg.worktreeChanges = gitWorktreeChanges
	}
	if cfg.mutationFence == nil {
		cfg.mutationFence = newWatchMutationFence()
	}
	mutationFence := cfg.mutationFence
	var readinessMu sync.Mutex
	fatalObserved := false
	fatalObserver := cfg.fatalObserver
	var fatalOnce sync.Once
	cfg.fatalObserver = func() {
		fatalOnce.Do(func() {
			readinessMu.Lock()
			defer readinessMu.Unlock()
			fatalObserved = true
			if fatalObserver != nil {
				fatalObserver()
			}
		})
	}
	if cfg.sessionRunner == nil {
		cfg.sessionRunner = func(
			ctx context.Context,
			projectRoot string,
			emb embedder.Embedder,
			isBackgroundChild bool,
			onReady func(),
			onEvent watchSessionEventObserver,
			onScan func(current, total int, file string),
			onEmbed func(info indexer.BatchProgressInfo),
			onRPG func(step string, current, total int),
			onActivity watchActivityObserver,
			onStats watchStatsObserver,
		) error {
			var observer watchEventObserver
			if onEvent != nil {
				observer = watchEventObserver(onEvent)
			}
			return runProjectWatchWithWriterLock(projectRoot, func(canonicalRoot string) error {
				return watchProjectWithEventObserverAndFence(ctx, canonicalRoot, emb, isBackgroundChild, onReady, observer, onScan, onEmbed, onRPG, onActivity, onStats, cfg.fatalObserver, mutationFence, cfg.startupWiring)
			})
		}
	}
	if cfg.retryBackoff == nil {
		cfg.retryBackoff = computeWatchSessionRetryBackoff
	}

	initialLinked := cfg.initialLinkedWorktree
	if initialLinked == nil {
		initialLinked = cfg.knownWorktrees(mainRoot)
	}

	desired := buildWatchDesiredProjects(mainRoot, initialLinked)
	initialRoots := make(map[string]bool, len(desired))
	initialReady := make(map[string]bool, len(desired))
	countAsInitialReady := cfg.initialReadySelector
	for root := range desired {
		if countAsInitialReady != nil && !countAsInitialReady(mainRoot, root) {
			continue
		}
		initialRoots[root] = true
	}
	if len(initialRoots) == 0 {
		initialRoots[canonicalPath(mainRoot)] = true
	}

	if cfg.scopeObserver != nil {
		cfg.scopeObserver(len(desired))
	}

	emitLifecycle := func(projectRoot, state, note string) {
		if cfg.lifecycleObserver != nil {
			cfg.lifecycleObserver(projectRoot, state, note)
		}
	}

	markInitialReady := func(projectRoot string) error {
		if !initialRoots[projectRoot] || initialReady[projectRoot] {
			return nil
		}
		initialReady[projectRoot] = true
		if cfg.initialReadyObserver == nil {
			return nil
		}
		for root := range initialRoots {
			if !initialReady[root] {
				return nil
			}
		}
		return mutationFence.publishReadiness(func() error {
			readinessMu.Lock()
			defer readinessMu.Unlock()
			if fatalObserved {
				return nil
			}
			if err := cfg.initialReadyObserver(len(initialRoots)); err != nil {
				return &watcher.FatalError{Operation: "publish daemon readiness", Path: mainRoot, Cause: err}
			}
			return nil
		})
	}

	sessionResults := make(chan watchSessionResult, 64)
	sessionReady := make(chan watchSessionReady, 64)
	retrySignalCh := make(chan watchSessionRetrySignal, 64)

	supervisorCtx, supervisorCancel := context.WithCancelCause(ctx)
	defer supervisorCancel(nil)

	managed := make(map[string]*watchSessionHandle, len(desired))
	retryAttempts := make(map[string]int)
	scheduledRetry := make(map[string]int)
	nextGeneration := 0

	startSession := func(projectRoot string, initial bool) {
		if _, exists := managed[projectRoot]; exists {
			return
		}
		nextGeneration++
		sessionCtx, sessionCancel := context.WithCancel(supervisorCtx)
		handle := &watchSessionHandle{
			cancel:     sessionCancel,
			generation: nextGeneration,
			// Keep startup membership sticky across retries so initial ready
			// semantics are preserved even if first attempt fails.
			initial: initial || initialRoots[projectRoot],
		}
		managed[projectRoot] = handle

		note := watchSessionRole(mainRoot, projectRoot)
		emitLifecycle(projectRoot, "starting", note)

		go func(project string, generation int) {
			readySent := false
			onReady := func() {
				if readySent {
					return
				}
				readySent = true
				sessionReady <- watchSessionReady{
					projectRoot: project,
					generation:  generation,
				}
			}
			err := cfg.sessionRunner(
				sessionCtx,
				project,
				emb,
				cfg.isBackgroundChild,
				onReady,
				cfg.eventObserver,
				cfg.scanObserver,
				cfg.embedObserver,
				cfg.rpgObserver,
				cfg.activityObserver,
				cfg.statsObserver,
			)
			if isFatalWatcherError(err) {
				mutationFence.failWithCause(err, nil, cfg.fatalObserver)
			}
			sessionResults <- watchSessionResult{
				projectRoot: project,
				generation:  generation,
				err:         err,
			}
		}(projectRoot, handle.generation)
	}

	scheduleRetry := func(projectRoot string) {
		attempt := retryAttempts[projectRoot] + 1
		retryAttempts[projectRoot] = attempt

		delay := cfg.retryBackoff(attempt)
		if delay < 0 {
			delay = 0
		}
		scheduledRetry[projectRoot] = attempt
		emitLifecycle(projectRoot, "retrying", fmt.Sprintf("attempt=%d wait=%s", attempt, delay))

		go func(project string, retryAttempt int, waitFor time.Duration) {
			timer := time.NewTimer(waitFor)
			defer timer.Stop()
			select {
			case <-supervisorCtx.Done():
				return
			case <-timer.C:
				retrySignalCh <- watchSessionRetrySignal{
					projectRoot: project,
					attempt:     retryAttempt,
				}
			}
		}(projectRoot, attempt, delay)
	}

	applyDesired := func(nextDesired map[string]bool) error {
		for root := range desired {
			if nextDesired[root] {
				continue
			}
			delete(desired, root)
			delete(scheduledRetry, root)
			emitLifecycle(root, "removed", "worktree removed")
			if err := markInitialReady(root); err != nil {
				return err
			}
			if handle, ok := managed[root]; ok {
				handle.markedClose = true
				handle.cancel()
			}
		}

		for _, root := range sortedWatchProjectRoots(nextDesired) {
			if desired[root] {
				continue
			}
			desired[root] = true
			emitLifecycle(root, "queued", watchSessionRole(mainRoot, root))
			startSession(root, false)
		}
		return nil
	}

	shutdownSessions := func(stopNote string) {
		for _, handle := range managed {
			handle.markedClose = true
			handle.cancel()
		}

		timeout := time.NewTimer(sessionShutdownTimeout)
		defer timeout.Stop()
		for len(managed) > 0 {
			select {
			case result := <-sessionResults:
				handle, ok := managed[result.projectRoot]
				if !ok || handle.generation != result.generation {
					continue
				}
				delete(managed, result.projectRoot)
				emitLifecycle(result.projectRoot, "stopped", stopNote)
			case <-timeout.C:
				for root := range managed {
					emitLifecycle(root, "stopped", "shutdown timeout")
				}
				return
			}
		}
	}

	handleSessionResult := func(result watchSessionResult) (bool, error) {
		handle, ok := managed[result.projectRoot]
		if !ok || handle.generation != result.generation {
			return false, nil
		}
		delete(managed, result.projectRoot)
		if handle.markedClose {
			if desired[result.projectRoot] {
				emitLifecycle(result.projectRoot, "queued", watchSessionRole(mainRoot, result.projectRoot))
				startSession(result.projectRoot, false)
			}
			return false, nil
		}
		if !desired[result.projectRoot] {
			return false, nil
		}

		shuttingDown := ctx.Err() != nil || supervisorCtx.Err() != nil
		if shuttingDown && (result.err == nil || errors.Is(result.err, context.Canceled)) {
			if result.projectRoot == mainRoot {
				shutdownSessions("context canceled")
				return true, nil
			}
			return false, nil
		}
		if result.err == nil || errors.Is(result.err, context.Canceled) {
			if result.projectRoot == mainRoot {
				supervisorCancel(nil)
				shutdownSessions("main session stopped")
				return true, fmt.Errorf("main watch session stopped unexpectedly")
			}
			emitLifecycle(result.projectRoot, "error", "session stopped unexpectedly")
			scheduleRetry(result.projectRoot)
			return false, nil
		}
		if isFatalWatcherError(result.err) {
			emitLifecycle(result.projectRoot, "error", result.err.Error())
			supervisorCancel(result.err)
			shutdownSessions("filesystem watcher failed")
			return true, result.err
		}
		if result.projectRoot == mainRoot {
			emitLifecycle(result.projectRoot, "error", result.err.Error())
			supervisorCancel(nil)
			shutdownSessions("main session failed")
			return true, result.err
		}
		emitLifecycle(result.projectRoot, "error", result.err.Error())
		scheduleRetry(result.projectRoot)
		return false, nil
	}

	for _, root := range sortedWatchProjectRoots(desired) {
		emitLifecycle(root, "queued", watchSessionRole(mainRoot, root))
		startSession(root, true)
	}

	// Event-driven: git's worktree folder changed. Nothing polls.
	worktreeChanges := cfg.worktreeChanges(supervisorCtx, mainRoot)

	for {
		select {
		case <-supervisorCtx.Done():
			shutdownSessions("context canceled")
			return nil
		case <-worktreeChanges:
			nextDesired := buildWatchDesiredProjects(mainRoot, cfg.discoverWorktrees(mainRoot))
			if err := applyDesired(nextDesired); err != nil {
				mutationFence.failWithCause(err, nil, cfg.fatalObserver)
				supervisorCancel(err)
				shutdownSessions("readiness publication failed")
				return err
			}
			if cfg.scopeObserver != nil {
				cfg.scopeObserver(len(desired))
			}
		case readyMsg := <-sessionReady:
			// A result already queued for this generation wins over stale readiness.
			select {
			case result := <-sessionResults:
				if done, err := handleSessionResult(result); done {
					return err
				}
				sessionReady <- readyMsg
				continue
			default:
			}
			handle, ok := managed[readyMsg.projectRoot]
			if !ok || handle.generation != readyMsg.generation {
				continue
			}
			if handle.ready {
				continue
			}
			handle.ready = true
			retryAttempts[readyMsg.projectRoot] = 0
			delete(scheduledRetry, readyMsg.projectRoot)
			emitLifecycle(readyMsg.projectRoot, "running", "steady")
			if handle.initial {
				if err := markInitialReady(readyMsg.projectRoot); err != nil {
					mutationFence.failWithCause(err, nil, cfg.fatalObserver)
					supervisorCancel(err)
					shutdownSessions("readiness publication failed")
					return err
				}
			}
		case result := <-sessionResults:
			if done, err := handleSessionResult(result); done {
				return err
			}
		case retrySignal := <-retrySignalCh:
			if !desired[retrySignal.projectRoot] {
				continue
			}
			expectedAttempt, ok := scheduledRetry[retrySignal.projectRoot]
			if !ok || expectedAttempt != retrySignal.attempt {
				continue
			}
			if _, alreadyRunning := managed[retrySignal.projectRoot]; alreadyRunning {
				continue
			}
			delete(scheduledRetry, retrySignal.projectRoot)
			emitLifecycle(retrySignal.projectRoot, "queued", watchSessionRole(mainRoot, retrySignal.projectRoot))
			startSession(retrySignal.projectRoot, false)
		}
	}
}

func buildWatchDesiredProjects(mainRoot string, linked []string) map[string]bool {
	desired := map[string]bool{
		canonicalPath(mainRoot): true,
	}
	mainCanonical := canonicalPath(mainRoot)
	for _, root := range linked {
		canonical := canonicalPath(root)
		if canonical == mainCanonical {
			continue
		}
		desired[canonical] = true
	}
	return desired
}

func sortedWatchProjectRoots(projects map[string]bool) []string {
	roots := make([]string, 0, len(projects))
	for root := range projects {
		roots = append(roots, root)
	}
	sort.Strings(roots)
	return roots
}

func computeWatchSessionRetryBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := time.Second
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= maxSessionRetryBackoff {
			return maxSessionRetryBackoff
		}
	}
	if delay > maxSessionRetryBackoff {
		return maxSessionRetryBackoff
	}
	return delay
}

func watchSessionRole(mainRoot, projectRoot string) string {
	if canonicalPath(mainRoot) == canonicalPath(projectRoot) {
		return "primary"
	}
	return "linked"
}

func runWatchForeground() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Detect if running as background child process
	isBackgroundChild := os.Getenv("GREPAI_BACKGROUND") == "1"

	// If running in background, determine log directory and write PID file
	var logDir string
	var worktreeID string
	if isBackgroundChild {
		// Configure structured logging with timestamps for daemon mode
		log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
		log.SetPrefix("[grepai-watch] ")

		var err error
		logDir = watchLogDir
		if logDir == "" {
			logDir, err = daemon.GetDefaultLogDir()
			if err != nil {
				return fmt.Errorf("failed to get default log directory: %w", err)
			}
		}

		// Detect worktree
		cwd, err := os.Getwd()
		if err != nil {
			return fmt.Errorf("failed to get current directory: %w", err)
		}

		gitInfo, gitErr := git.Detect(cwd)
		if gitErr == nil && gitInfo.WorktreeID != "" {
			worktreeID = gitInfo.WorktreeID
		}

		// Write PID file
		if worktreeID != "" {
			if err := daemon.WriteWorktreePIDFile(logDir, worktreeID); err != nil {
				return fmt.Errorf("failed to write PID file: %w", err)
			}
		} else {
			if err := daemon.WritePIDFile(logDir); err != nil {
				return fmt.Errorf("failed to write PID file: %w", err)
			}
		}

		if err := removeProjectReadyMarker(logDir, worktreeID); err != nil {
			return fmt.Errorf("failed to clear ready marker: %w", err)
		}
		// Install marker cleanup before project configuration or watcher setup.
		defer func() {
			if err := removeProjectReadyMarker(logDir, worktreeID); err != nil {
				log.Printf("Warning: failed to remove ready file on exit: %v", err)
			}
			if worktreeID != "" {
				if err := daemon.RemoveWorktreePIDFile(logDir, worktreeID); err != nil {
					log.Printf("Warning: failed to remove PID file on exit: %v", err)
				}
			} else {
				if err := daemon.RemovePIDFile(logDir); err != nil {
					log.Printf("Warning: failed to remove PID file on exit: %v", err)
				}
			}
		}()
	}

	// Find project root
	projectRoot, err := config.FindProjectRoot()
	if err != nil {
		return err
	}

	// Load configuration
	cfg, err := config.Load(projectRoot)
	if err != nil {
		return fmt.Errorf("failed to load configuration: %w", err)
	}

	if !isBackgroundChild {
		fmt.Printf("Starting grepai watch in %s\n", projectRoot)
		fmt.Printf("Provider: %s (%s)\n", cfg.Embedder.Provider, cfg.Embedder.Model)
		fmt.Printf("Backend: %s\n", cfg.Store.Backend)
		if cfg.RPG.Enabled {
			fmt.Printf("RPG: enabled (feature_mode: %s, llm: %s/%s)\n", cfg.RPG.FeatureMode, cfg.RPG.LLMProvider, cfg.RPG.LLMModel)
		} else {
			fmt.Println("RPG: disabled")
		}
	} else {
		log.Printf("Starting grepai watch in %s", projectRoot)
		log.Printf("Provider: %s (%s)", cfg.Embedder.Provider, cfg.Embedder.Model)
		log.Printf("Backend: %s", cfg.Store.Backend)
		if cfg.RPG.Enabled {
			log.Printf("RPG: enabled (feature_mode: %s, llm: %s/%s)", cfg.RPG.FeatureMode, cfg.RPG.LLMProvider, cfg.RPG.LLMModel)
		} else {
			log.Printf("RPG: disabled")
		}
	}

	var restoreLogs func()
	if !isBackgroundChild && watchNoUI {
		restoreLogs = captureWatchPlainLogs()
		defer restoreLogs()
	}

	// Initialize shared embedder (reused across all worktrees)
	emb, err := initializeEmbedder(ctx, cfg)
	if err != nil {
		return err
	}
	defer emb.Close()

	// Discover linked worktrees (only from main worktree) for initial ready semantics.
	linkedWorktrees := knownWorktreesForWatch(projectRoot)
	initialTotalProjects := 1 + len(linkedWorktrees)
	if len(linkedWorktrees) > 0 {
		if !isBackgroundChild {
			fmt.Printf("Detected %d linked worktree(s), watching all:\n", len(linkedWorktrees))
			for _, wt := range linkedWorktrees {
				fmt.Printf("  - %s\n", wt)
			}
		} else {
			log.Printf("Detected %d linked worktree(s), watching all", len(linkedWorktrees))
			for _, wt := range linkedWorktrees {
				log.Printf("  - %s", wt)
			}
		}
	}

	// Handle signals at top level
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)

	// Create cancellable context for all watchers
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()

	stopCh := daemon.StopChannel()
	go func() {
		select {
		case <-sigChan:
			if !isBackgroundChild {
				fmt.Println("\nShutting down...")
			} else {
				log.Println("Shutting down...")
			}
			watchCancel()
		case <-stopCh:
			log.Println("Stop file detected, shutting down...")
			watchCancel()
		case <-watchCtx.Done():
		}
	}()

	var initialReadyOnce sync.Once
	initialReadyObserver := func(totalProjects int) error {
		var readyErr error
		initialReadyOnce.Do(func() {
			if isBackgroundChild {
				if worktreeID != "" {
					readyErr = daemon.WriteWorktreeReadyFile(logDir, worktreeID)
				} else {
					readyErr = daemon.WriteReadyFile(logDir)
				}
				if readyErr != nil {
					readyErr = fmt.Errorf("failed to write ready file: %w", readyErr)
				}
				return
			}
			if totalProjects <= 1 {
				fmt.Println("\nWatching for changes... (Press Ctrl+C to stop)")
				return
			}
			fmt.Printf("\nWatching %d projects for changes... (Press Ctrl+C to stop)\n", totalProjects)
		})
		return readyErr
	}

	printLifecycle := func(project, state, note string) {
		level := strings.ToUpper(state)
		message := fmt.Sprintf("[%s] %s", level, project)
		if note != "" {
			message += " - " + note
		}
		if isBackgroundChild {
			log.Println(message)
			return
		}
		fmt.Println(message)
	}

	return runDynamicWatchSupervisor(
		watchCtx,
		projectRoot,
		emb,
		withWatchSupervisorBackgroundChild(isBackgroundChild),
		withWatchSupervisorInitialLinkedWorktrees(linkedWorktrees),
		withWatchSupervisorInitialReadyObserver(func(_ int) error {
			return initialReadyObserver(initialTotalProjects)
		}),
		withWatchSupervisorFatalObserver(func() {
			if isBackgroundChild {
				if err := removeProjectReadyMarker(logDir, worktreeID); err != nil {
					log.Printf("Warning: failed to withdraw ready marker: %v", err)
				}
			}
		}),
		withWatchSupervisorLifecycleObserver(func(projectRoot, state, note string) {
			switch state {
			case "queued", "starting", "running", "retrying", "error", "removed", "stopped":
				printLifecycle(projectRoot, state, note)
			}
		}),
	)
}

func extractSymbolsWithFramework(ctx context.Context, extractor trace.SymbolExtractor, filePath, source string, processors ...*framework.ProcessorRegistry) ([]trace.Symbol, []trace.Reference, error) {
	if len(processors) == 0 || processors[0] == nil {
		return extractor.ExtractAll(ctx, filePath, source)
	}

	result, err := processors[0].TransformForTrace(ctx, filePath, source)
	if err != nil {
		return nil, nil, err
	}
	framework.LogWarningsOnce(result.Warnings)

	inputPath := result.VirtualPath
	if inputPath == "" {
		inputPath = filePath
	}
	inputText := result.Text
	if inputText == "" {
		inputText = source
	}

	symbols, refs, err := extractor.ExtractAll(ctx, inputPath, inputText)
	if err != nil {
		return nil, nil, err
	}

	for i := range symbols {
		symbols[i].File = filePath
		symbols[i].Line = framework.RemapLine(result.GeneratedToSourceLine, symbols[i].Line)
		if symbols[i].EndLine > 0 {
			symbols[i].EndLine = framework.RemapLine(result.GeneratedToSourceLine, symbols[i].EndLine)
		}
	}
	for i := range refs {
		refs[i].File = filePath
		refs[i].CallerFile = filePath
		refs[i].Line = framework.RemapLine(result.GeneratedToSourceLine, refs[i].Line)
		if refs[i].CallerLine > 0 {
			refs[i].CallerLine = framework.RemapLine(result.GeneratedToSourceLine, refs[i].CallerLine)
		}
	}

	return symbols, refs, nil
}

func handleFileEvent(ctx context.Context, idx *indexer.Indexer, scanner *indexer.Scanner, extractor *trace.RegexExtractor, symbolStore *trace.GOBSymbolStore, rpgEncoder *rpg.RPGEncoder, vectorStore store.VectorStore, enabledLanguages []string, projectRoot string, cfg *config.Config, lastConfigWrite *time.Time, rpgManager *rpgRealtimeManager, event watcher.FileEvent, onActivity watchActivityObserver, onStats watchStatsObserver, processors ...*framework.ProcessorRegistry) (eventErr error) {
	if event.Type == watcher.EventRules {
		return handleRuleFileEvent(ctx, idx, symbolStore, rpgEncoder, rpgManager, enabledLanguages, event)
	}
	if event.Type == watcher.EventDirUnobserved {
		// Recorded, not scanned: files created in it from now on are indexed
		// by their own events.
		if err := idx.AddCoverageGap(indexer.GapNewDirContentsUnknown, fmt.Sprintf("%s appeared while watching; existing contents are not imported; existing subfolders are not watched until an explicit rescan", filepath.ToSlash(event.Path))); err != nil {
			log.Printf("Warning: %v", err)
		}
		return nil
	}
	if event.Type == watcher.EventDirRemoved {
		return handleDirRemovedEvent(ctx, idx, symbolStore, rpgEncoder, rpgManager, enabledLanguages, event)
	}
	allowed, err := scanner.AllowsPath(event.Path)
	if err != nil {
		return &watcher.FatalError{Operation: "check queued file policy", Path: event.Path, Cause: err}
	}
	if !allowed {
		// The rules exclude it now; the rule change itself pruned the index.
		idx.DismissPending(event.Path)
		return nil
	}
	// The watcher journaled the path when it accepted the event. The token
	// is taken before the file is read: if a later event names the path
	// while this one is being indexed, this completion does not clear it. A
	// path nobody journaled yet (a replay) is journaled here.
	token, err := idx.BeginPending(event.Path)
	if err != nil {
		log.Printf("Warning: %v", err)
		if gapErr := idx.AddCoverageGap(indexer.GapUnobservedWindow, "a live change could not be journaled: "+err.Error()); gapErr != nil {
			log.Printf("Warning: %v", gapErr)
		}
	}
	applied := false
	defer func() {
		if applied {
			idx.ResolvePending(event.Path, token)
		}
		if eventErr == nil {
			persistScanSnapshot(ctx, idx, false)
		}
	}()
	// An atomic write -- write to a temp file, then rename it over the target
	// -- surfaces on the destination path as RENAME/REMOVE with no follow-up
	// CREATE or WRITE. Editors and coding agents (Claude Code, Cursor) save
	// this way, so taking the event at face value would drop a file that is
	// still on disk from the index, silently, until the next manual save or
	// watcher restart. Re-qualify the event whenever the path still resolves
	// to a regular file; a genuine delete leaves nothing to stat.
	eventType := event.Type
	if eventType == watcher.EventDelete || eventType == watcher.EventRename {
		if info, err := os.Stat(filepath.Join(projectRoot, event.Path)); err == nil && info.Mode().IsRegular() {
			log.Printf("Treating %s of %s as a modification: file is still on disk (atomic write)", eventType.String(), event.Path)
			eventType = watcher.EventModify
		}
	}

	if onActivity != nil {
		op := "processing"
		if eventType == watcher.EventDelete {
			op = "removing"
		}
		onActivity(op, event.Path)
		defer onActivity("steady", "")
	}

	// Capture previous state for stats delta
	var oldChunkCount int
	var oldSymbolCount int
	var fileExisted bool

	if vectorStore != nil {
		if doc, err := vectorStore.GetDocument(ctx, event.Path); err == nil && doc != nil {
			oldChunkCount = len(doc.ChunkIDs)
			fileExisted = true
		}
	}
	// Only for stats: a lazy store must not load for every saved file.
	if symbolStore != nil && onStats != nil {
		if syms, err := symbolStore.GetSymbolsForFile(ctx, event.Path); err == nil {
			oldSymbolCount = len(syms)
		}
	}

	switch eventType {
	case watcher.EventCreate, watcher.EventModify:
		start := time.Now()
		fileInfo, err := scanner.ScanFile(event.Path)
		if err != nil {
			if indexer.IsPathPolicyError(err) {
				return &watcher.FatalError{Operation: "scan queued file", Path: event.Path, Cause: err}
			}
			log.Printf("Failed to scan %s: %v", event.Path, err)
			return
		}
		if fileInfo == nil {
			applied = true
			return // File was skipped (binary, too large, etc.)
		}

		needsReindex, err := idx.FileNeedsReindex(ctx, *fileInfo)
		if err != nil {
			log.Printf("Failed to check reindex status for %s: %v", event.Path, err)
			return
		}
		if !needsReindex {
			applied = true
			log.Printf("Skipped unchanged %s", event.Path)
			return
		}

		chunks, err := idx.IndexFile(ctx, *fileInfo)
		if err != nil {
			log.Printf("Failed to index %s: %v", event.Path, err)
			return
		}
		applied = true
		log.Printf("Indexed %s (%d chunks)", event.Path, chunks)

		// Report stats (files/chunks)
		if onStats != nil {
			delta := watchStatsDelta{
				ChunksCreated: chunks,
				ChunksRemoved: oldChunkCount,
			}
			if !fileExisted {
				delta.FilesIndexed = 1
			}
			onStats(projectRoot, delta)
		}

		// Update last_index_time with throttling (only write if 30 seconds have passed)
		now := time.Now()
		if now.Sub(*lastConfigWrite) >= configWriteThrottle {
			cfg.Watch.LastIndexTime = now
			if err := cfg.Save(projectRoot); err != nil {
				log.Printf("Warning: failed to save config: %v", err)
			}
			*lastConfigWrite = now
		}

		// Extract symbols if language is supported
		ext := strings.ToLower(filepath.Ext(event.Path))
		if isTracedLanguage(ext, enabledLanguages) {
			symbols, refs, err := extractSymbolsWithFramework(ctx, extractor, fileInfo.Path, fileInfo.Content, processors...)
			if err != nil {
				log.Printf("Failed to extract symbols from %s: %v", event.Path, err)
			} else if err := symbolStore.SaveFileWithSignature(ctx, fileInfo.Path, fileInfo.Hash, extractor.Version(), symbols, refs); err != nil {
				log.Printf("Failed to save symbols for %s: %v", event.Path, err)
			} else {
				log.Printf("Extracted %d symbols from %s", len(symbols), event.Path)

				if onStats != nil {
					onStats(projectRoot, watchStatsDelta{
						SymbolsFound: len(symbols),
						SymbolsLost:  oldSymbolCount,
					})
				}

				// Update RPG graph.
				if rpgEncoder != nil {
					rpgEventType := "create"
					if eventType == watcher.EventModify {
						rpgEventType = "modify"
					}
					if err := rpgEncoder.HandleFileEvent(ctx, rpgEventType, fileInfo.Path, symbols); err != nil {
						log.Printf("Warning: failed to update RPG for %s: %v", event.Path, err)
					}
					if vectorStore != nil {
						if chunks, err := vectorStore.GetChunksForFile(ctx, fileInfo.Path); err == nil {
							if err := rpgEncoder.LinkChunksForFile(ctx, fileInfo.Path, chunks); err != nil {
								log.Printf("Warning: failed to link RPG chunks for %s: %v", event.Path, err)
							}
						}
					}
					if rpgManager != nil {
						rpgManager.MarkFileDirty(fileInfo.Path)
						dirtyCount, _, _, _ := rpgManager.Snapshot()
						log.Printf("rpg_event_applied_ms=%d file=%s event=%s rpg_dirty_files_count=%d",
							time.Since(start).Milliseconds(),
							fileInfo.Path,
							eventType.String(),
							dirtyCount,
						)
					}
				}
			}
		}

	case watcher.EventDelete, watcher.EventRename:
		start := time.Now()
		if err := idx.RemoveFile(ctx, event.Path); err != nil {
			log.Printf("Failed to remove %s from index: %v", event.Path, err)
			return
		}
		applied = true
		// Also remove from symbol index. Only traced files have entries, and
		// a lazy store must not load to delete nothing.
		if isTracedLanguage(strings.ToLower(filepath.Ext(event.Path)), enabledLanguages) {
			if err := symbolStore.DeleteFile(ctx, event.Path); err != nil {
				log.Printf("Failed to remove symbols for %s: %v", event.Path, err)
			}
		}

		if onStats != nil {
			onStats(projectRoot, watchStatsDelta{
				FilesRemoved:  1,
				ChunksRemoved: oldChunkCount,
				SymbolsLost:   oldSymbolCount,
			})
		}

		if rpgEncoder != nil {
			if err := rpgEncoder.HandleFileEvent(ctx, "delete", event.Path, nil); err != nil {
				log.Printf("Warning: failed to update RPG for deleted %s: %v", event.Path, err)
			} else if rpgManager != nil {
				rpgManager.MarkFileDirty(event.Path)
				dirtyCount, _, _, _ := rpgManager.Snapshot()
				log.Printf("rpg_event_applied_ms=%d file=%s event=%s rpg_dirty_files_count=%d",
					time.Since(start).Milliseconds(),
					event.Path,
					eventType.String(),
					dirtyCount,
				)
			}
		}
		log.Printf("Removed %s from index", event.Path)
	}
	return nil
}

// handleRuleFileEvent applies a changed .gitignore or .grepaiignore: that one
// file is re-read, indexed files the new rules exclude are removed (decided
// from the saved snapshot, nothing is walked), and the record states that
// newly included files need an explicit rescan.
func handleRuleFileEvent(ctx context.Context, idx *indexer.Indexer, symbolStore *trace.GOBSymbolStore, rpgEncoder *rpg.RPGEncoder, rpgManager *rpgRealtimeManager, enabledLanguages []string, event watcher.FileEvent) error {
	removed, err := idx.ApplyRuleFileChange(event.Path, indexRemover(ctx, idx, symbolStore, rpgEncoder, rpgManager, enabledLanguages))
	if indexer.IsPathPolicyError(err) {
		return &watcher.FatalError{Operation: "apply ignore rule change", Path: event.Path, Cause: err}
	}
	if err != nil {
		// The rules in memory may already be the new ones; say so instead of
		// leaving a half-applied change unreported.
		log.Printf("Failed to apply ignore rule change %s: %v", event.Path, err)
		if gapErr := idx.AddCoverageGap(indexer.GapIgnoreRulesChanged, fmt.Sprintf("%s changed and could not be fully applied: %v", filepath.ToSlash(event.Path), err)); gapErr != nil {
			log.Printf("Warning: %v", gapErr)
		}
	} else if removed > 0 {
		log.Printf("Ignore rules changed (%s): removed %d now-excluded file(s) from the index", event.Path, removed)
	}
	persistScanSnapshot(ctx, idx, false)
	return nil
}

// indexRemover deletes one path from the vector, symbol and RPG indexes.
func indexRemover(ctx context.Context, idx *indexer.Indexer, symbolStore *trace.GOBSymbolStore, rpgEncoder *rpg.RPGEncoder, rpgManager *rpgRealtimeManager, enabledLanguages []string) func(string) error {
	return func(path string) error {
		if err := idx.RemoveFile(ctx, path); err != nil {
			return err
		}
		if symbolStore != nil && isTracedLanguage(strings.ToLower(filepath.Ext(path)), enabledLanguages) {
			if err := symbolStore.DeleteFile(ctx, path); err != nil {
				return err
			}
		}
		if rpgEncoder != nil {
			if err := rpgEncoder.HandleFileEvent(ctx, "delete", path, nil); err != nil {
				return err
			}
			if rpgManager != nil {
				rpgManager.MarkFileDirty(path)
			}
		}
		return nil
	}
}

// handleDirRemovedEvent settles the indexed files under a watched folder
// that was removed or moved out. Nothing is listed: paths come from the
// saved snapshot, and each is dropped only when proven absent.
func handleDirRemovedEvent(ctx context.Context, idx *indexer.Indexer, symbolStore *trace.GOBSymbolStore, rpgEncoder *rpg.RPGEncoder, rpgManager *rpgRealtimeManager, enabledLanguages []string, event watcher.FileEvent) error {
	result, err := idx.ApplyDirRemoval(event.Path, indexRemover(ctx, idx, symbolStore, rpgEncoder, rpgManager, enabledLanguages))
	if err != nil {
		// Failed removals stay journaled and are disclosed as pending.
		log.Printf("Failed to settle removed folder %s: %v", event.Path, err)
	}
	if result.Removed > 0 || len(result.Kept) > 0 || result.Failed > 0 {
		log.Printf("Folder %s removed: dropped %d indexed file(s), kept %d not proven gone, %d removal(s) failed", event.Path, result.Removed, len(result.Kept), result.Failed)
	}
	persistScanSnapshot(ctx, idx, false)
	return nil
}

// isTracedLanguage checks if a file extension is in the enabled languages list.
func isTracedLanguage(ext string, enabledLanguages []string) bool {
	for _, lang := range enabledLanguages {
		if ext == lang {
			return true
		}
	}
	return false
}

// printProgress displays a progress bar for indexing
func printProgress(current, total int, filePath string) {
	if total == 0 {
		return
	}

	// Calculate percentage
	percent := float64(current) / float64(total) * 100

	// Build progress bar (20 chars width)
	barWidth := 20
	filled := int(float64(barWidth) * float64(current) / float64(total))
	bar := strings.Repeat("\u2588", filled) + strings.Repeat("\u2591", barWidth-filled)

	// Truncate file path if too long
	maxPathLen := 35
	displayPath := filePath
	if len(filePath) > maxPathLen {
		displayPath = "..." + filePath[len(filePath)-maxPathLen+3:]
	}

	watchProgressOutput.render(fmt.Sprintf("Indexing [%s] %3.0f%% (%d/%d) %s", bar, percent, current, total, displayPath))
}

func printBatchProgress(info indexer.BatchProgressInfo) {
	if info.Retrying {
		reason := describeRetryReason(info.StatusCode)
		watchProgressOutput.println(fmt.Sprintf("%s - Retrying batch %d (attempt %d/5)...", reason, info.BatchIndex+1, info.Attempt))
	} else if info.TotalChunks > 0 {
		percentage := float64(info.CompletedChunks) / float64(info.TotalChunks) * 100
		barWidth := 20
		filled := int(float64(barWidth) * float64(info.CompletedChunks) / float64(info.TotalChunks))
		bar := strings.Repeat("\u2588", filled) + strings.Repeat("\u2591", barWidth-filled)
		watchProgressOutput.render(fmt.Sprintf("Embedding [%s] %3.0f%% (%d/%d)", bar, percentage, info.CompletedChunks, info.TotalChunks))
	}
}

func (r *watchProgressRenderer) render(line string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.currentLine = line
	fmt.Printf("\r%s", line)
}

func (r *watchProgressRenderer) println(line string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearLocked()
	fmt.Println(line)
	r.redrawLocked()
}

func (r *watchProgressRenderer) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearLocked()
}

func (r *watchProgressRenderer) clearLocked() {
	if r.currentLine == "" {
		return
	}
	fmt.Printf("\r%s\r", strings.Repeat(" ", len(r.currentLine)))
}

func (r *watchProgressRenderer) redrawLocked() {
	if r.currentLine == "" {
		return
	}
	fmt.Printf("\r%s", r.currentLine)
}

type watchPlainLogForwarder struct {
	writer io.Writer
}

func (f *watchPlainLogForwarder) Write(p []byte) (int, error) {
	// Foreground plain mode keeps progress on a single line, so log writes need
	// to temporarily clear and then redraw that line.
	watchProgressOutput.mu.Lock()
	defer watchProgressOutput.mu.Unlock()
	watchProgressOutput.clearLocked()
	n, err := f.writer.Write(p)
	watchProgressOutput.redrawLocked()
	return n, err
}

func captureWatchPlainLogs() func() {
	oldWriter := log.Writer()
	oldFlags := log.Flags()
	oldPrefix := log.Prefix()

	log.SetOutput(&watchPlainLogForwarder{writer: oldWriter})
	log.SetFlags(oldFlags)
	log.SetPrefix(oldPrefix)

	return func() {
		log.SetOutput(oldWriter)
		log.SetFlags(oldFlags)
		log.SetPrefix(oldPrefix)
	}
}

// describeRetryReason returns a human-readable description of why a retry is happening
func describeRetryReason(statusCode int) string {
	switch {
	case statusCode == 429:
		return "Rate limited (429)"
	case statusCode >= 500 && statusCode < 600:
		return fmt.Sprintf("Server error (%d)", statusCode)
	case statusCode > 0:
		return fmt.Sprintf("HTTP error (%d)", statusCode)
	default:
		return "Error"
	}
}

// runWorkspaceWatch handles workspace-level watch operations
func runWorkspaceWatch(logDir string) error {
	// Load workspace config
	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return fmt.Errorf("failed to load workspace config: %w", err)
	}
	if wsCfg == nil {
		return fmt.Errorf("no workspaces configured; create one with: grepai workspace create <name>")
	}

	ws, err := wsCfg.GetWorkspace(watchWorkspace)
	if err != nil {
		return err
	}

	// Validate backend (GOB not supported for workspaces)
	if err := config.ValidateWorkspaceBackend(ws); err != nil {
		return err
	}

	// Handle --status flag
	if watchStatus {
		return showWorkspaceWatchStatus(logDir, ws)
	}

	// Handle --stop flag
	if watchStop {
		return stopWorkspaceWatchDaemon(logDir, watchWorkspace)
	}

	// Handle --background flag
	if watchBackground {
		return startBackgroundWorkspaceWatch(logDir, ws)
	}

	// Check if already running
	pid, err := daemon.GetRunningWorkspacePID(logDir, watchWorkspace)
	if err != nil {
		return fmt.Errorf("failed to check running status: %w", err)
	}
	if pid > 0 {
		return fmt.Errorf("workspace watcher is already running in background (PID %d)\nUse 'grepai watch --workspace %s --stop' to stop it", pid, watchWorkspace)
	}

	// Run in foreground mode
	return runWorkspaceWatchForeground(logDir, ws)
}

func showWorkspaceWatchStatus(logDir string, ws *config.Workspace) error {
	pid, err := daemon.GetRunningWorkspacePID(logDir, ws.Name)
	if err != nil {
		return fmt.Errorf("failed to read PID file: %w", err)
	}

	if pid == 0 {
		fmt.Printf("Workspace %s: not running\n", ws.Name)
		fmt.Printf("Log directory: %s\n", logDir)
		return nil
	}

	fmt.Printf("Workspace %s: running\n", ws.Name)
	fmt.Printf("PID: %d\n", pid)
	fmt.Printf("Log directory: %s\n", logDir)
	fmt.Printf("Log file: %s\n", daemon.GetWorkspaceLogFile(logDir, ws.Name))
	fmt.Printf("Projects: %d\n", len(ws.Projects))
	for _, p := range ws.Projects {
		fmt.Printf("  - %s: %s\n", p.Name, p.Path)
	}

	return nil
}

func stopWorkspaceWatchDaemon(logDir, workspaceName string) error {
	pid, err := daemon.GetRunningWorkspacePID(logDir, workspaceName)
	if err != nil {
		return fmt.Errorf("failed to read PID file: %w", err)
	}

	if pid == 0 {
		fmt.Printf("No background watcher is running for workspace %s\n", workspaceName)
		return nil
	}

	fmt.Printf("Stopping workspace watcher %s (PID %d)...\n", workspaceName, pid)
	if err := daemon.StopProcess(pid); err != nil {
		return fmt.Errorf("failed to stop process: %w", err)
	}

	// Wait for process to stop
	const shutdownTimeout = 30 * time.Second
	const pollInterval = 500 * time.Millisecond
	deadline := time.Now().Add(shutdownTimeout)

	for time.Now().Before(deadline) {
		if !daemon.IsProcessRunning(pid) {
			break
		}
		time.Sleep(pollInterval)
	}

	if daemon.IsProcessRunning(pid) {
		return fmt.Errorf("process did not stop within %v", shutdownTimeout)
	}

	if err := daemon.RemoveWorkspacePIDFile(logDir, workspaceName); err != nil {
		return fmt.Errorf("failed to remove PID file: %w", err)
	}

	fmt.Printf("Workspace watcher %s stopped\n", workspaceName)
	return nil
}

func startBackgroundWorkspaceWatch(logDir string, ws *config.Workspace) error {
	// Check if already running
	pid, err := daemon.GetRunningWorkspacePID(logDir, ws.Name)
	if err != nil {
		return fmt.Errorf("failed to check running status: %w", err)
	}
	if pid > 0 {
		return fmt.Errorf("workspace watcher %s is already running (PID %d)", ws.Name, pid)
	}
	if err := daemon.RemoveWorkspaceReadyFile(logDir, ws.Name); err != nil {
		return fmt.Errorf("failed to remove stale workspace ready marker: %w", err)
	}

	// Build extra args
	var extraArgs []string
	if watchLogDir != "" {
		extraArgs = append(extraArgs, "--log-dir", watchLogDir)
	}
	extraArgs = append(extraArgs, rescanArgs()...)

	// Spawn background process
	childPID, exitCh, err := watchSpawnWorkspace(logDir, ws.Name, extraArgs)
	if err != nil {
		return fmt.Errorf("failed to start background process: %w", err)
	}

	// Wait for process to become ready
	const startupTimeout = 60 * time.Second
	const pollInterval = 250 * time.Millisecond
	wsLogFile := daemon.GetWorkspaceLogFile(logDir, ws.Name)
	if err := watchWaitForReady(exitCh, childPID, func(expectedPID int) bool {
		return daemon.IsWorkspaceReadyForPID(logDir, ws.Name, expectedPID)
	}, startupTimeout, pollInterval); err != nil {
		primary := fmt.Errorf("workspace background process failed to become ready: %w (check logs at %s)", err, wsLogFile)
		return abortBackgroundStart(primary, childPID, exitCh, func() error {
			return errors.Join(
				daemon.RemoveWorkspaceReadyFile(logDir, ws.Name),
				daemon.RemoveWorkspacePIDFile(logDir, ws.Name),
			)
		})
	}
	fmt.Printf("Workspace watcher %s started (PID %d)\n", ws.Name, childPID)
	fmt.Printf("Logs: %s\n", wsLogFile)
	fmt.Printf("\nUse 'grepai watch --workspace %s --status' to check status\n", ws.Name)
	fmt.Printf("Use 'grepai watch --workspace %s --stop' to stop the watcher\n", ws.Name)
	return nil
}

func runWorkspaceWatchForeground(logDir string, ws *config.Workspace) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	isBackgroundChild := os.Getenv("GREPAI_BACKGROUND") == "1"

	// If running in background, write PID file
	if isBackgroundChild {
		log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
		log.SetPrefix(fmt.Sprintf("[grepai-workspace-%s] ", ws.Name))

		if err := daemon.WriteWorkspacePIDFile(logDir, ws.Name); err != nil {
			return fmt.Errorf("failed to write PID file: %w", err)
		}
		if err := daemon.RemoveWorkspaceReadyFile(logDir, ws.Name); err != nil {
			return fmt.Errorf("failed to clear workspace ready marker: %w", err)
		}
		defer func() {
			if err := daemon.RemoveWorkspaceReadyFile(logDir, ws.Name); err != nil {
				log.Printf("Warning: failed to remove ready file on exit: %v", err)
			}
			if err := daemon.RemoveWorkspacePIDFile(logDir, ws.Name); err != nil {
				log.Printf("Warning: failed to remove PID file on exit: %v", err)
			}
		}()
	}

	if !isBackgroundChild {
		fmt.Printf("Starting workspace watcher: %s\n", ws.Name)
		fmt.Printf("Backend: %s\n", ws.Store.Backend)
		fmt.Printf("Embedder: %s (%s)\n", ws.Embedder.Provider, ws.Embedder.Model)
		fmt.Printf("Projects: %d\n", len(ws.Projects))
	} else {
		log.Printf("Starting workspace watcher: %s", ws.Name)
		log.Printf("Backend: %s", ws.Store.Backend)
		log.Printf("Embedder: %s (%s)", ws.Embedder.Provider, ws.Embedder.Model)
		log.Printf("Projects: %d", len(ws.Projects))
	}

	// Check all project paths exist
	for _, p := range ws.Projects {
		if _, err := os.Stat(p.Path); os.IsNotExist(err) {
			return fmt.Errorf("project path does not exist: %s (%s)", p.Name, p.Path)
		}
	}
	rebuild, err := workspaceRebuildSelector(ws)
	if err != nil {
		return err
	}

	// Acquire every project lifetime lock before any workspace store is loaded.
	// Store-specific Load/Persist locks are always nested inside these locks.
	writerLocks, err := acquireWorkspaceProjectWriterLocks(ws.Projects)
	if err != nil {
		return err
	}
	defer func() {
		for _, writerLock := range writerLocks {
			if err := writerLock.Close(); err != nil {
				log.Printf("Warning: failed to release writer lock for %s: %v", writerLock.ProjectRoot(), err)
			}
		}
	}()
	for i, writerLock := range writerLocks {
		ws.Projects[i].Path = writerLock.ProjectRoot()
	}

	// Initialize shared embedder
	embCfg := &config.Config{Embedder: ws.Embedder}
	emb, err := initializeEmbedder(ctx, embCfg)
	if err != nil {
		return fmt.Errorf("failed to initialize embedder: %w", err)
	}
	defer emb.Close()

	// Initialize shared store with workspace-specific project ID
	st, err := initializeWorkspaceStore(ctx, ws)
	if err != nil {
		return fmt.Errorf("failed to initialize store: %w", err)
	}
	mutationFence := newWatchMutationFence()
	abortStores := false
	defer func() { closeWithMutationFence(ctx, mutationFence, &abortStores, st.Close) }()

	// One fsnotify backend (one inotify instance) for every project in the
	// workspace: per-project instances exhaust fs.inotify.max_user_instances
	// (128 by default) once a workspace has more than about a hundred projects.
	backend, err := watcher.NewBackend()
	if errors.Is(err, watcher.ErrLiveWatchUnsupported) {
		// No event source and no scanning substitute: every project is
		// recorded as not watched. Explicit rescans still work.
		log.Printf("Live file watching is unavailable: %v. Indexes change only through an explicit rescan.", err)
		backend = nil
	} else if err != nil {
		abortStores = true
		return fmt.Errorf("failed to create filesystem watcher for workspace %s: %w", ws.Name, err)
	}
	closeBackend := func() {
		if backend == nil {
			return
		}
		if err := backend.Close(); err != nil {
			log.Printf("Warning: failed to close filesystem watcher: %v", err)
		}
	}
	defer closeBackend()

	persistence := newWorkspacePersistence(30 * time.Second)
	defer persistence.close()
	workerCtx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	workers := make([]watchMutationWorker, 0, len(ws.Projects)*2+1)
	fatalChan := make(chan error, 1)
	withdrawReadiness := func() {
		if isBackgroundChild {
			if err := daemon.RemoveWorkspaceReadyFile(logDir, ws.Name); err != nil {
				log.Printf("Warning: failed to withdraw workspace ready marker: %v", err)
			}
		}
	}
	var dormant []*projectDormantError
	coverageFile := newWorkspaceCoverageWriter(logDir, ws.Name)
	// Start each project's event writer before registering the next project.
	// No scan, git probe, store listing or RPG rebuild is on this startup path.
	initialize := func(ctx context.Context, ws *config.Workspace, project config.ProjectEntry, emb embedder.Embedder, st store.VectorStore, backend *watcher.Backend, background bool) (*workspaceProjectRuntime, watchSource, error) {
		runtime, w, err := initializeWorkspaceRuntimeMode(ctx, ws, project, emb, st, backend, background, rebuild(project.Name))
		if runtime == nil {
			// A project without a runtime is still reported: either nobody
			// built it, or it could not be set up and nothing watches it.
			var asleep *projectDormantError
			if !errors.As(err, &asleep) {
				asleep = &projectDormantError{project: project, coverage: unwatchedProjectCoverage(project.Path, err), reason: err.Error()}
			}
			dormant = append(dormant, asleep)
			return runtime, w, err
		}
		if w != nil {
			if !mutationFence.addWatcher(w) {
				_ = w.Close()
				return runtime, nil, errWatchMutationAdmissionClosed
			}
			go monitorWorkspaceWatcher(workerCtx, runtime, mutationFence, closeBackend, withdrawReadiness, fatalChan)
		}
		persistence.track(runtime)
		runtime.publishCoverage = coverageFile.refresh
		// A symbol index that fails to decode is not rebuilt by walking the
		// project; the gap is recorded and an explicit rescan repairs it.
		runtime.symbolStore.SetLoadFailureHook(func(loadErr error) {
			if err := runtime.idx.AddCoverageGap(indexer.GapSymbolIndexUnreadable, loadErr.Error()); err != nil {
				log.Printf("Warning: %v", err)
			}
			coverageFile.refresh()
		})
		watchCfg := runtime.cfg.Watch
		writer := startWorkspaceProjectWriter(workerCtx, mutationFence, runtime)
		workers = append(workers, writer)
		<-writer.started
		workers = append(workers, startRPGRealtimeWorkers(workerCtx, mutationFence, fmt.Sprintf("workspace:%s/%s", ws.Name, project.Name), runtime.symbolStore, runtime.rpgEncoder, runtime.rpgStore, watchCfg, runtime.manager))
		return runtime, w, err
	}
	runtimes, watchers, err := initializeWorkspaceRuntimes(ctx, ws, emb, st, backend, isBackgroundChild, initialize)
	if err != nil {
		stopWorkers()
		for _, worker := range workers {
			<-worker.done
		}
		abortStores = isFatalWatcherError(err)
		return err
	}

	var closeWatchersOnce sync.Once
	closeWatchers := func() { closeWatchersOnce.Do(func() { closeWatchSources(watchers) }) }
	abortWatcherClose := false
	defer func() {
		if !abortWatcherClose {
			closeWatchers()
		}
		closeWithMutationFence(ctx, mutationFence, &abortStores, func() error {
			closeWorkspaceStores(runtimes)
			return nil
		})
	}()

	defer func() {
		stopWorkers()
		for _, worker := range workers {
			<-worker.done
		}
	}()
	for _, w := range watchers {
		defer mutationFence.removeWatcher(w)
	}
	for _, worker := range workers {
		<-worker.started
	}
	stopForwarders := func() {} // Project writers own live event intake.

	// Publish readiness only while every watcher excludes fatal publication.
	if isBackgroundChild {
		select {
		case fatalErr := <-fatalChan:
			abortStores = true
			abortWatcherClose = true
			stopForwarders()
			abortWatchSources(watchers)
			return fatalErr
		default:
		}
		if err := publishWorkspaceReadiness(
			mutationFence, watchers, ws.Name,
			func() error { return daemon.WriteWorkspaceReadyFile(logDir, ws.Name) },
			func() {
				withdrawReadiness()
			},
			&abortStores, &abortWatcherClose,
		); err != nil {
			stopForwarders()
			return err
		}
	}

	// Handle signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	wsStopCh := daemon.StopChannel()

	// Say what each project's index can be trusted for. Nothing here scans.
	replays := 0
	for _, runtime := range runtimes {
		if runtime.idx.PlanStartup(runtime.rebuild).Kind == indexer.StartupPaths {
			replays++
		}
	}
	coverageFile.announce(coverageFile.attach(runtimes, dormant), replays)
	if !isBackgroundChild {
		fmt.Printf("\nWatching %d projects for changes... (Press Ctrl+C to stop)\n", len(watchers))
	} else {
		log.Printf("Watching %d projects for changes...", len(watchers))
	}

	workers = append(workers, startWorkspaceStartup(workerCtx, mutationFence, st, runtimes, coverageFile.refresh))
	symbolIdle := reconcileDuration("GREPAI_SYMBOL_STORE_IDLE", defaultSymbolStoreIdle)
	releaseTicker := time.NewTicker(symbolReleaseInterval(symbolIdle))
	defer releaseTicker.Stop()
	err = runWorkspaceWatchLoop(&workspaceWatchLoop{
		ctx:               ctx,
		store:             st,
		runtimes:          runtimes,
		watchers:          watchers,
		fence:             mutationFence,
		fatals:            fatalChan,
		signals:           sigChan,
		stops:             wsStopCh,
		persistence:       persistence,
		coverage:          coverageFile,
		releaseTicks:      releaseTicker.C,
		symbolIdle:        symbolIdle,
		stopForwarders:    stopForwarders,
		stopWorkers:       stopWorkers,
		workers:           workers,
		withdrawReadiness: withdrawReadiness,
		isBackgroundChild: isBackgroundChild,
		scope:             ws.Name,
	})
	if err != nil {
		abortStores = true
		abortWatcherClose = true
	}
	return err
}

func acquireWorkspaceProjectWriterLocks(projects []config.ProjectEntry) ([]*fileutil.ProjectWriterLock, error) {
	locks := make([]*fileutil.ProjectWriterLock, 0, len(projects))
	for _, project := range projects {
		writerLock, err := fileutil.AcquireProjectWriterLock(project.Path)
		if err != nil {
			for i := len(locks) - 1; i >= 0; i-- {
				_ = locks[i].Close()
			}
			return nil, fmt.Errorf("failed to start workspace writer for project %s: %w", project.Name, err)
		}
		locks = append(locks, writerLock)
	}
	return locks, nil
}

type workspaceWatchEvent struct {
	projectPath string
	event       watcher.FileEvent
}

type workspaceProjectRuntime struct {
	project config.ProjectEntry
	// publishCoverage writes the workspace aggregate and logs state changes.
	// A build or replay calls it before its completion line, which Pumpkin
	// treats as the end of that project's work. Nil in tests without one.
	publishCoverage func()
	cfg             *config.Config
	idx             *indexer.Indexer
	scanner         *indexer.Scanner
	extractor       *trace.RegexExtractor
	processor       *framework.ProcessorRegistry
	symbolStore     *trace.GOBSymbolStore
	rpgEncoder      *rpg.RPGEncoder
	rpgStore        rpg.RPGStore
	vectorStore     store.VectorStore
	tracedLanguages []string
	lastConfigWrite time.Time
	manager         *rpgRealtimeManager
	watcher         watchSource
	reconcileOps    chan reconcileOperation
	lastIndexTime   time.Time
	// rebuild: the user explicitly asked to build or rescan this project.
	rebuild bool
	// liveGaps are conditions of this run (no live watching, directories not
	// registered) that an explicit build does not cure; they are recorded
	// again after the build clears the record.
	liveGaps []liveCoverageGap
}

type liveCoverageGap struct {
	kind   indexer.GapKind
	detail string
}

// recordLiveGaps writes this run's live-watching gaps into the record.
func (r *workspaceProjectRuntime) recordLiveGaps() error {
	for _, gap := range r.liveGaps {
		if err := r.idx.AddCoverageGap(gap.kind, gap.detail); err != nil {
			return err
		}
	}
	return nil
}

// initializeWorkspaceRuntime builds one project's runtime for a start that
// was not asked to rebuild it.
func initializeWorkspaceRuntime(ctx context.Context, ws *config.Workspace, project config.ProjectEntry, emb embedder.Embedder, sharedStore store.VectorStore, backend *watcher.Backend, isBackgroundChild bool) (*workspaceProjectRuntime, watchSource, error) {
	return initializeWorkspaceRuntimeMode(ctx, ws, project, emb, sharedStore, backend, isBackgroundChild, false)
}

// initializeWorkspaceRuntimeMode builds one project's indexer, symbol/RPG
// stores and live file watcher from saved state. Watch registrations share
// the workspace's single fsnotify backend. Without rebuild it never lists
// the tree, runs git or reads the store: a project that was never built (or
// whose saved rules are gone) is returned as a projectDormantError and left
// alone. With rebuild (an explicit rescan) rule files and directories are
// discovered here and the walk follows in the startup queue. When the live
// watcher cannot be registered, the runtime is still returned (with a nil
// watcher) alongside the registration error, and the gap is recorded.
func initializeWorkspaceRuntimeMode(ctx context.Context, ws *config.Workspace, project config.ProjectEntry, emb embedder.Embedder, sharedStore store.VectorStore, backend *watcher.Backend, isBackgroundChild bool, rebuild bool) (*workspaceProjectRuntime, watchSource, error) {
	// A build saves config.yaml and later starts load it; the scan receipt
	// below must not see that as a settings change.
	projectCfg := config.DefaultConfigAsLoaded()
	if config.Exists(project.Path) {
		loadedCfg, err := config.Load(project.Path)
		if err != nil {
			log.Printf("Warning: failed to load config for %s, using defaults: %v", project.Name, err)
		} else {
			projectCfg = loadedCfg
		}
	}

	var ignoreMatcher *indexer.IgnoreMatcher
	var err error
	if rebuild {
		if err := os.MkdirAll(config.GetConfigDir(project.Path), 0755); err != nil {
			return nil, nil, fmt.Errorf("failed to create config folder: %w", err)
		}
		ignoreMatcher, err = indexer.NewIgnoreMatcher(project.Path, projectCfg.Ignore, projectCfg.ExternalGitignore)
		if err == nil {
			err = ignoreMatcher.SaveRuleFiles()
		}
	} else {
		ignoreMatcher, err = indexer.NewSavedIgnoreMatcher(project.Path, projectCfg.Ignore, projectCfg.ExternalGitignore)
		if errors.Is(err, indexer.ErrIgnoreRulesNotSaved) {
			coverage, readErr := indexer.ReadCoverage(project.Path)
			if readErr != nil {
				return nil, nil, &projectDormantError{project: project, coverage: indexer.Coverage{Version: 1, State: indexer.CoverageUnbuilt, StoreMembership: "unverified", Gaps: []indexer.CoverageGap{}}, reason: fmt.Sprintf("coverage record unreadable: %v", readErr)}
			}
			if !coverage.Built {
				return nil, nil, &projectDormantError{project: project, coverage: coverage, reason: "index not built"}
			}
			// Indexing live events without the ignore rules would embed
			// everything the rules exclude.
			coverage, gapErr := indexer.RecordCoverageGap(project.Path, indexer.GapIgnoreManifestMissing, "saved ignore rules are missing; live indexing is off")
			if gapErr != nil {
				log.Printf("Warning: %s: %v", project.Name, gapErr)
			}
			return nil, nil, &projectDormantError{project: project, coverage: coverage, reason: "saved ignore rules are missing"}
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("failed to initialize ignore matcher: %w", err)
	}

	scanner := indexer.NewScanner(project.Path, ignoreMatcher).
		WithCustomExtensions(ws.Chunking.CustomExtensions).
		WithCustomExtensions(projectCfg.Chunking.CustomExtensions)
	chunker := indexer.NewChunker(projectCfg.Chunking.Size, projectCfg.Chunking.Overlap)
	processorRegistry := buildFrameworkRegistry(projectCfg, project.Path)
	vectorStore := &projectPrefixStore{
		store:         sharedStore,
		workspaceName: ws.Name,
		projectName:   project.Name,
		projectPath:   project.Path,
	}
	idx := indexer.NewIndexer(project.Path, vectorStore, emb, chunker, scanner, projectCfg.Watch.LastIndexTime, processorRegistry)
	extractor := trace.NewRegexExtractor()
	// An unchanged source tree must not hide changed chunking/trace rules.
	receiptCfg := *projectCfg
	receiptCfg.Watch.LastIndexTime = time.Time{}
	receipt, err := json.Marshal([]any{"workspace-reconcile-v1", receiptCfg, ws.Embedder, ws.Chunking.CustomExtensions, extractor.Version()})
	if err != nil {
		return nil, nil, fmt.Errorf("scan rules: %w", err)
	}
	idx.SetReconciliationScope(fmt.Sprintf("%x", sha256.Sum256(receipt)))
	if !rebuild && !idx.Coverage().Built {
		return nil, nil, &projectDormantError{project: project, coverage: idx.Coverage(), reason: "index not built"}
	}
	// Lazy: a workspace serves hundreds of projects and most are idle, so
	// each index is read on first use and dropped again when idle. A file
	// that is missing or fails to decode is recorded as a gap, not rebuilt.
	symbolStore := trace.NewLazyGOBSymbolStore(config.GetSymbolIndexPath(project.Path), true)
	var auxiliaryGaps []string
	if _, err := os.Stat(config.GetSymbolIndexPath(project.Path)); err != nil {
		auxiliaryGaps = append(auxiliaryGaps, "symbol index missing")
	}

	tracedLanguages := projectCfg.Trace.EnabledLanguages
	if len(tracedLanguages) == 0 {
		tracedLanguages = config.DefaultConfig().Trace.EnabledLanguages
	}

	var rpgStore rpg.RPGStore
	var rpgEncoder *rpg.RPGEncoder
	var manager *rpgRealtimeManager
	if projectCfg.RPG.Enabled {
		rpgStore = rpg.NewGOBRPGStore(config.GetRPGIndexPath(project.Path))
		if _, err := os.Stat(config.GetRPGIndexPath(project.Path)); err != nil {
			auxiliaryGaps = append(auxiliaryGaps, "RPG index missing")
		}
		if err := rpgStore.Load(ctx); err != nil {
			auxiliaryGaps = append(auxiliaryGaps, "RPG index unreadable")
			log.Printf("Warning: failed to load RPG index for %s: %v", project.Path, err)
		}

		var featureExtractor rpg.FeatureExtractor
		switch projectCfg.RPG.FeatureMode {
		case "llm", "hybrid":
			if projectCfg.RPG.LLMEndpoint == "" || projectCfg.RPG.LLMModel == "" {
				log.Printf("Warning: RPG feature_mode=%q but llm_endpoint or llm_model is empty for %s, falling back to local extractor", projectCfg.RPG.FeatureMode, project.Path)
				featureExtractor = rpg.NewLocalExtractor()
			} else {
				featureExtractor = rpg.NewLLMExtractor(rpg.LLMExtractorConfig{
					Provider: projectCfg.RPG.LLMProvider,
					Model:    projectCfg.RPG.LLMModel,
					Endpoint: projectCfg.RPG.LLMEndpoint,
					APIKey:   projectCfg.RPG.LLMAPIKey,
					Timeout:  time.Duration(projectCfg.RPG.LLMTimeoutMs) * time.Millisecond,
				})
			}
		default:
			featureExtractor = rpg.NewLocalExtractor()
		}

		rpgEncoder = rpg.NewRPGEncoder(rpgStore, featureExtractor, project.Path, rpg.RPGEncoderConfig{
			DriftThreshold:       projectCfg.RPG.DriftThreshold,
			MaxTraversalDepth:    projectCfg.RPG.MaxTraversalDepth,
			FeatureGroupStrategy: projectCfg.RPG.FeatureGroupStrategy,
		})

		manager = newRPGRealtimeManager(projectCfg.Watch.RPGMaxDirtyFilesPerBatch)
	}

	runtime := &workspaceProjectRuntime{
		project:         project,
		cfg:             projectCfg,
		lastIndexTime:   projectCfg.Watch.LastIndexTime,
		rebuild:         rebuild,
		idx:             idx,
		scanner:         scanner,
		extractor:       extractor,
		processor:       processorRegistry,
		symbolStore:     symbolStore,
		rpgEncoder:      rpgEncoder,
		rpgStore:        rpgStore,
		vectorStore:     vectorStore,
		tracedLanguages: tracedLanguages,
		manager:         manager,
	}

	if !rebuild {
		if len(auxiliaryGaps) > 0 {
			if err := idx.AddCoverageGap(indexer.GapAuxIndexMissing, strings.Join(auxiliaryGaps, ", ")); err != nil {
				return nil, nil, err
			}
		}
		if err := recordWatchRestart(ctx, project.Name, idx, ignoreMatcher, symbolStore, tracedLanguages); err != nil {
			return nil, nil, err
		}
	}

	var w *watcher.Watcher
	var watchErr error
	if backend == nil {
		watchErr = watcher.ErrLiveWatchUnsupported
	} else {
		w = watcher.NewWatcherWithBackend(project.Path, ignoreMatcher, projectCfg.Watch.DebounceMs, backend)
		w.SetAdmission(liveEventAdmission(idx))
		if rebuild {
			watchErr = w.StartWithWalk(ctx)
		} else {
			watchErr = w.Start(ctx)
		}
		if watchErr != nil {
			// Start already aborted the watcher; detach it from the shared backend
			// (Close on a shared watcher does not close the backend).
			_ = w.Close()
		}
	}
	if watchErr != nil {
		runtime.liveGaps = append(runtime.liveGaps, liveCoverageGap{indexer.GapNoLiveWatch, watchErr.Error()})
		if err := runtime.recordLiveGaps(); err != nil {
			return nil, nil, err
		}
		return runtime, nil, fmt.Errorf("failed to start watcher: %w", watchErr)
	}
	if missing := w.UnregisteredDirs(); missing > 0 {
		runtime.liveGaps = append(runtime.liveGaps, liveCoverageGap{indexer.GapWatchDirsIncomplete, fmt.Sprintf("%d saved director(ies) could not be watched", missing)})
		if err := runtime.recordLiveGaps(); err != nil {
			_ = w.Close()
			return nil, nil, err
		}
	}
	runtime.watcher = w
	return runtime, w, nil
}

// A coverage gap survives until a rescan. Each later rule change still
// needs pruning, even when an earlier change already recorded the gap.
func recordWatchRestart(ctx context.Context, project string, idx *indexer.Indexer, matcher *indexer.IgnoreMatcher, symbols *trace.GOBSymbolStore, languages []string) error {
	scopeKnown := idx.Coverage().HasGap(indexer.GapScopeChanged)
	if err := idx.RecordRestart(); err != nil {
		return err
	}
	if matcher.SavedRulesStale() {
		if err := idx.AddCoverageGap(indexer.GapIgnoreRulesChanged, "ignore rules changed; newly included files need an explicit rescan"); err != nil {
			return err
		}
	} else if scopeKnown || !idx.Coverage().HasGap(indexer.GapScopeChanged) {
		return nil
	}

	removed, err := idx.PruneExcluded(indexRemover(ctx, idx, symbols, nil, nil, languages))
	if err != nil {
		return fmt.Errorf("remove excluded files of %s: %w", project, err)
	}
	if removed > 0 {
		if err := symbols.Persist(ctx); err != nil {
			return err
		}
		if err := idx.PersistScanSnapshot(ctx, true); err != nil {
			return err
		}
		log.Printf("[%s] removed %d indexed file(s) the current rules exclude", project, removed)
	}
	// Keep the old manifest on failure so the next start retries the prune.
	if matcher.SavedRulesStale() {
		return matcher.SaveRuleFiles()
	}
	return nil
}

func initializeWorkspaceStore(ctx context.Context, ws *config.Workspace) (store.VectorStore, error) {
	// Use workspace name as project ID for shared store
	projectID := "workspace:" + ws.Name

	switch ws.Store.Backend {
	case "postgres":
		return store.NewPostgresStore(ctx, ws.Store.Postgres.DSN, projectID, ws.Embedder.GetDimensions(), ws.Embedder.CacheNamespace())
	case "qdrant":
		collectionName := ws.Store.Qdrant.Collection
		if collectionName == "" {
			collectionName = "workspace_" + ws.Name
		}
		return store.NewQdrantStore(ctx, ws.Store.Qdrant.Endpoint, ws.Store.Qdrant.Port, ws.Store.Qdrant.UseTLS, collectionName, ws.Store.Qdrant.APIKey, ws.Embedder.GetDimensions())
	default:
		return nil, fmt.Errorf("unsupported backend for workspace: %s", ws.Store.Backend)
	}
}

// projectPrefixStore wraps a VectorStore to prefix file paths with workspace and project name
type projectPrefixStore struct {
	onMutation    func()
	store         store.VectorStore
	workspaceName string
	projectName   string
	projectPath   string
}

// getPrefix returns the full prefix for this project (workspace/project)
func (p *projectPrefixStore) getPrefix() string {
	return p.workspaceName + "/" + p.projectName
}

// toRelSlash computes a forward-slash relative path from the project root.
// Vector store paths must always use forward slashes regardless of OS.
func (p *projectPrefixStore) toRelSlash(absPath string) string {
	if !filepath.IsAbs(absPath) {
		return filepath.ToSlash(absPath)
	}
	rel, err := filepath.Rel(p.projectPath, absPath)
	if err != nil {
		return filepath.ToSlash(absPath)
	}
	return filepath.ToSlash(rel)
}

func prefixedChunkID(prefixedPath, id string) string {
	if idx := strings.LastIndex(id, "_"); idx >= 0 {
		return prefixedPath + id[idx:]
	}
	return id
}

func (p *projectPrefixStore) SaveChunks(ctx context.Context, chunks []store.Chunk) error {
	if len(chunks) > 0 {
		defer p.markMutation()
	}
	prefixedChunks := make([]store.Chunk, len(chunks))
	for i, c := range chunks {
		prefixedChunks[i] = c
		relPath := p.toRelSlash(c.FilePath)
		prefixedPath := p.getPrefix() + "/" + relPath
		prefixedChunks[i].FilePath = prefixedPath
		prefixedChunks[i].ID = prefixedChunkID(prefixedPath, c.ID)
	}
	return p.store.SaveChunks(ctx, prefixedChunks)
}

func (p *projectPrefixStore) markMutation() {
	if p.onMutation != nil {
		p.onMutation()
	}
}

// LookupByContentHash is global: identical content can reuse embeddings across projects.
func (p *projectPrefixStore) LookupByContentHash(ctx context.Context, contentHash string) ([]float32, bool, error) {
	if cache, ok := p.store.(store.EmbeddingCache); ok {
		return cache.LookupByContentHash(ctx, contentHash)
	}
	return nil, false, nil
}

func (p *projectPrefixStore) DeleteByFile(ctx context.Context, filePath string) error {
	defer p.markMutation()
	prefixedPath := p.getPrefix() + "/" + p.toRelSlash(filePath)
	return p.store.DeleteByFile(ctx, prefixedPath)
}

func (p *projectPrefixStore) Search(ctx context.Context, queryVector []float32, limit int, opts store.SearchOptions) ([]store.SearchResult, error) {
	return p.store.Search(ctx, queryVector, limit, opts)
}

func (p *projectPrefixStore) GetDocument(ctx context.Context, filePath string) (*store.Document, error) {
	prefixedPath := p.getPrefix() + "/" + p.toRelSlash(filePath)
	return p.store.GetDocument(ctx, prefixedPath)
}

func (p *projectPrefixStore) SaveDocument(ctx context.Context, doc store.Document) error {
	defer p.markMutation()
	doc.Path = p.getPrefix() + "/" + p.toRelSlash(doc.Path)
	// Stores that delete via the document need the exact IDs SaveChunks used.
	if len(doc.ChunkIDs) > 0 {
		ids := make([]string, len(doc.ChunkIDs))
		for i, id := range doc.ChunkIDs {
			ids[i] = prefixedChunkID(doc.Path, id)
		}
		doc.ChunkIDs = ids
	}
	return p.store.SaveDocument(ctx, doc)
}

func (p *projectPrefixStore) DeleteDocument(ctx context.Context, filePath string) error {
	defer p.markMutation()
	prefixedPath := p.getPrefix() + "/" + p.toRelSlash(filePath)
	return p.store.DeleteDocument(ctx, prefixedPath)
}

// ListDocuments returns only the documents whose path begins with this
// project's workspace+project prefix, with the prefix stripped so the
// indexer sees relative paths that match what its scanner enumerates.
//
// Without this filter the inner shared store returns every document in
// the entire workspace; the indexer then treats every other project's
// docs as "no longer present" and runs RemoveFile against each one. The
// removes silently no-op (projectPrefixStore.DeleteByFile re-adds the
// prefix, producing a doubly-prefixed path that never matches a stored
// row), but the spurious work shows up as wildly inflated "files
// removed" counts (the workspace total, on every per-project scan) and
// thousands of pointless Postgres roundtrips on every restart.
func (p *projectPrefixStore) ListDocuments(ctx context.Context) ([]string, error) {
	all, err := p.store.ListDocuments(ctx)
	if err != nil {
		return nil, err
	}
	return p.filterDocuments(all), nil
}

func (p *projectPrefixStore) filterDocuments(all []string) []string {
	prefix := p.getPrefix() + "/"
	out := make([]string, 0)
	for _, path := range all {
		if strings.HasPrefix(path, prefix) {
			out = append(out, strings.TrimPrefix(path, prefix))
		}
	}
	return out
}

func (p *projectPrefixStore) Load(ctx context.Context) error {
	return p.store.Load(ctx)
}

func (p *projectPrefixStore) Persist(ctx context.Context) error {
	return p.store.Persist(ctx)
}

func (p *projectPrefixStore) Close() error {
	return p.store.Close()
}

func (p *projectPrefixStore) GetStats(ctx context.Context) (*store.IndexStats, error) {
	return p.store.GetStats(ctx)
}

func (p *projectPrefixStore) ListFilesWithStats(ctx context.Context) ([]store.FileStats, error) {
	return p.store.ListFilesWithStats(ctx)
}

func (p *projectPrefixStore) GetChunksForFile(ctx context.Context, filePath string) ([]store.Chunk, error) {
	relPath, err := filepath.Rel(p.projectPath, filePath)
	if err == nil {
		filePath = p.getPrefix() + "/" + filepath.ToSlash(relPath)
	}
	return p.store.GetChunksForFile(ctx, filePath)
}

func (p *projectPrefixStore) GetAllChunks(ctx context.Context) ([]store.Chunk, error) {
	return p.store.GetAllChunks(ctx)
}
