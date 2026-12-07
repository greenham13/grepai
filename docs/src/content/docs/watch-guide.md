---
title: File Watching
description: Real-time index updates with grepai watch
---

## File Watching

`grepai watch` is the core daemon that maintains your codebase index. `grepai watch --rescan` builds the index with a full scan; every start then monitors for file changes in real-time without scanning.

### Features

- **Initial indexing**: Full codebase scan on startup
- **Real-time updates**: Monitors filesystem for changes
- **Incremental sync**: Only re-indexes modified files
- **Symbol extraction**: Builds call graph data for `grepai trace`
- **Debounced processing**: Batches rapid changes efficiently

### Quick Start

```bash
# Initialize grepai in your project
grepai init

# Build the index once, then keep watching
grepai watch --rescan

# Later starts: load the saved index and watch (no scan)
grepai watch
```

In interactive terminals, `grepai watch` now opens a Bubble Tea monitoring UI by default (foreground mode).
Use `--no-ui` to force plain text output:

```bash
grepai watch --no-ui
```

Output of `grepai watch --rescan --no-ui`:

```text
Starting grepai watch in /path/to/project
Provider: ollama (nomic-embed-text)
Backend: gob
RPG: disabled

Performing initial scan...
Indexing [================] 100% (245/245) src/auth/handler.go
Initial scan complete: 245 files indexed, 1842 chunks created (took 45.2s)
Building symbol index...
Symbol index built: 3421 symbols extracted

Watching for changes... (Press Ctrl+C to stop)
```

### How It Works

```text
+------------------+     +------------------+     +------------------+
|  Explicit Build  | --> |   File Watcher   | --> |  Index Update    |
|   (--rescan)     |     |   (fsnotify)     |     |  (incremental)   |
+------------------+     +------------------+     +------------------+
                                |
                                v
                        +------------------+
                        |   Debouncing     |
                        |   (500ms)        |
                        +------------------+
```

1. **Explicit build** (`--rescan` only): walks the project, compares disk state with the existing index, removes obsolete entries, indexes new files, and saves the ignore rules and the list of watched directories
2. **RPG bootstrap (optional)**: When `rpg.enabled: true`, builds the RPG graph after symbol extraction
3. **File watching**: Monitors filesystem events (create, modify, delete, rename)
4. **Debouncing**: Batches rapid changes to avoid redundant indexing
5. **Atomic updates**: Prevents duplicate vectors during updates

### Starts never scan

A watcher start without `--rescan` does not walk the project, run `git status`, or list the vector store. It works from saved state only:

| Saved file (`.grepai/`) | Used for |
|---|---|
| `coverage.json` | What the index can be trusted for (see below) |
| `ignore-files.gob` | The `.gitignore` / `.grepaiignore` files found by the last build |
| `watch-dirs` | The directories to watch; registered one by one, never listed |
| `pending-paths` | Changes a live event named that are not yet durably indexed; replayed at start |
| `worktrees.json` | Linked git worktrees; refreshed when git adds or removes one |

Consequences, all recorded instead of hidden:

- A project that was never built stays unbuilt. `grepai watch` prints `Index not built for <root>: run 'grepai watch --rescan'` and waits.
- Files changed while no watcher ran are not indexed until they change again or you run `--rescan`. Every restart records this as `unobserved-window`.
- A directory that appears while watching is watched from then on. Its existing contents are not imported, and existing subfolders are not watched until an explicit rescan: `new-directory-contents-unknown`.
- A watched directory that is deleted or moved out reports no event per file inside it. Its indexed files are taken from the saved snapshot, not by listing anything, and each is removed only when it is proven gone. A file that exists again, or one that cannot be checked (permission or IO error), stays indexed: `removed-directory-unverified`.
- A changed `.gitignore` / `.grepaiignore` is re-read at once and newly excluded files leave the index; newly included files need `--rescan`: `ignore-rules-changed`.
- An index built by an older grepai has no saved directory list, so it is not watched until one `--rescan`: `no-live-watch`.
- On macOS there is no live watching (kqueue needs a descriptor per file, and the directory poller was a periodic scan). The index changes only through `--rescan`.

#### Coverage

`.grepai/coverage.json` holds `state` (`unbuilt`, `complete`, `stale`, `unavailable`), `built_at`, `pending`, `store_membership` (always `unverified`: the store is never listed to check it) and `gaps` (`kind`, `detail`, `since`; one per kind). Only `--rescan` clears gaps.

```bash
grepai status --no-ui           # appends "Coverage:" lines
grepai status --coverage-json   # prints only the record
grepai search "query" --json --coverage   # {"results": [...], "coverage": {...}}
```

Gap kinds: `unobserved-window`, `scope-changed`, `ignore-rules-changed`, `ignore-manifest-missing`, `no-live-watch`, `watch-dirs-incomplete`, `new-directory-contents-unknown`, `removed-directory-unverified`, `symbol-index-unreadable`, `aux-index-missing`, `build-incomplete`.

### What Gets Indexed

The watcher indexes files with these extensions:

| Language | Extensions |
|----------|------------|
| Go | `.go` |
| JavaScript/TypeScript | `.js`, `.jsx`, `.ts`, `.tsx` |
| Python | `.py` |
| PHP | `.php` |
| Lua | `.lua` |
| Rust | `.rs` |
| C/C++ | `.c`, `.cpp`, `.h`, `.hpp`, `.cc`, `.cxx`, `.hxx` |
| Zig | `.zig` |
| Java | `.java` |
| Ruby | `.rb` |
| C# | `.cs` |
| F# | `.fs`, `.fsx`, `.fsi` |
| Pascal/Delphi | `.pas`, `.dpr` |

### What Gets Skipped

Files are skipped based on:

1. **`.gitignore` patterns**: Automatically respected
2. **Config ignore patterns**: From `.grepai/config.yaml`
3. **Binary files**: Non-text files are excluded
4. **Large files**: Files exceeding size limits

Default ignore patterns:

```yaml
scanner:
  ignore:
    - "*.min.js"
    - "*.min.css"
    - "vendor/"
    - "node_modules/"
    - ".git/"
    - "target/"
    - ".zig-cache/"
    - "zig-out/"
```

### Real-Time Updates

When files change, the watcher logs updates:

```text
[MODIFY] src/auth/handler.go
Indexed src/auth/handler.go (4 chunks)
Extracted 12 symbols from src/auth/handler.go

[CREATE] src/api/routes.go
Indexed src/api/routes.go (3 chunks)
Extracted 8 symbols from src/api/routes.go

[DELETE] src/old/deprecated.go
Removed src/old/deprecated.go from index
```

### Symbol Indexing

The watcher also builds a symbol index for call graph analysis:

- **Symbols extracted**: Functions, methods, classes, types
- **References tracked**: Function calls and references
- **Used by**: `grepai trace` for call graph analysis

See [Call Graph Analysis](/grepai/trace/) for more details.

### Configuration

Configure watcher behavior in `.grepai/config.yaml`:

```yaml
# Event debounce
watch:
  debounce_ms: 500
  rpg_derived_debounce_ms: 300
  rpg_persist_interval_ms: 1000
  rpg_full_reconcile_interval_sec: 300
  rpg_max_dirty_files_per_batch: 128
  # Auto-discover and watch linked git worktrees (default: true)
  discover_worktrees: true
```

To watch only the main worktree, set `discover_worktrees: false` in the **main worktree's** config — see [Git Worktrees](/grepai/git-worktrees/#disabling-worktree-discovery).

### Persistence

The watcher periodically saves the index:

- **Auto-save**: Automatic persistence during operation
- **Shutdown save**: Clean save on Ctrl+C or SIGTERM
- **Location**: `.grepai/index.gob` (or PostgreSQL)

Only one watcher may write a project at a time. Foreground, background, and
workspace watchers all acquire the same nonblocking lifetime lock at
`.grepai/writer.lock`; a second watcher exits immediately with an error naming
the contended project. This prevents concurrent watchers from overwriting each
other's index snapshots, even when they use different log directories. The lock
is released automatically when the watcher exits or crashes.

The lifetime writer lock is acquired before vector, symbol, or RPG stores are
loaded. Their shorter per-load and per-persist locks are nested inside it, which
keeps lock ordering consistent and avoids deadlocks.

Searches, MCP servers, and trace commands are read-only and do not acquire this
lifetime lock, so they can continue to run concurrently with the watcher.
Vector and symbol GOB readers also keep explicit mutation state: closing a
clean reader does not rewrite an existing index or create a missing one.
Vector GOB stores own mutable vectors and chunk ID lists, and symbol lookups
return detached slices rather than live writable store state.
Fatal filesystem coverage errors use a different shutdown path: new index
mutations are rejected immediately, contexts for admitted event, persistence,
and background RPG work are canceled, and readiness is withdrawn after that
work finishes. Potentially untrustworthy derived state is not persisted. The
CLI returns without waiting for the filesystem backend to close, so the
operating system reclaims its watcher descriptors at process exit. Embedded
library callers that keep the process alive may call `Close` after handling the
returned fatal error to release the backend explicitly.

### Background Daemon Mode

Run the watcher as a background daemon with built-in lifecycle management:

```bash
# Start the watcher in background
grepai watch --background

# Check if the watcher is running
grepai watch --status

# Stop the background watcher gracefully
grepai watch --stop
```

#### Starting the Daemon

```bash
$ grepai watch --background
Background watcher started (PID 12345)
Logs: /Users/you/Library/Logs/grepai/grepai-watch.log

Use 'grepai watch --status' to check status
Use 'grepai watch --stop' to stop the watcher
```

The daemon waits for full initialization (embedder connection, and the build when `--rescan` was given) before returning success. Ready markers include the child PID, so a marker left by an older process cannot make a failed restart appear healthy.

It only reports ready after every required filesystem watch is registered. If registration fails at startup or while adding a newly created directory, fsnotify stops unexpectedly, or the internal event queue fills, the watcher exits instead of continuing with partial or stale coverage. Fatal observation immediately rejects new mutations, cancels in-flight mutation contexts, and stops watcher event ownership; readiness is withdrawn once admitted event, periodic persistence, and background RPG work quiesces. Fatal shutdown deliberately does **not** flush derived indexes because their state is no longer trustworthy. The next startup does not repair by scanning; run `grepai watch --rescan`. Workspace and multi-worktree modes apply the same fence across their full readiness scope: one fatal watcher error prevents admission in every project and stops the watcher.

#### Checking Status

```bash
$ grepai watch --status
Status: running
PID: 12345
Log directory: /Users/you/Library/Logs/grepai
Log file: /Users/you/Library/Logs/grepai/grepai-watch.log
```

#### Stopping the Daemon

```bash
$ grepai watch --stop
Stopping background watcher (PID 12345)...
Background watcher stopped
```

The daemon performs a graceful shutdown, persisting the index before exiting.

#### Log Locations

Logs are stored in OS-specific directories:

| Platform | Log Directory |
|----------|---------------|
| Linux | `~/.local/state/grepai/logs/` (or `$XDG_STATE_HOME`) |
| macOS | `~/Library/Logs/grepai/` |
| Windows | `%LOCALAPPDATA%\grepai\logs\` |

Use `--log-dir` to override:

```bash
grepai watch --background --log-dir /custom/path
grepai watch --status --log-dir /custom/path
grepai watch --stop --log-dir /custom/path
```

### Foreground UI Controls

When running foreground watch UI:

| Key | Action |
|-----|--------|
| `q` | Graceful shutdown (persists index before exit) |
| `p` | Pause/resume event ledger auto-scroll |
| `?` | Toggle help |

#### Log Management

Logs are not rotated automatically. To prevent disk usage growth:

```bash
# Truncate log file (macOS example)
echo "" > ~/Library/Logs/grepai/grepai-watch.log

# Or set up logrotate (Linux) / newsyslog (macOS)
```

#### PID File Management

The daemon uses PID files with file locking to:

- Prevent multiple watchers from starting simultaneously
- Automatically clean up stale PID files from crashed processes
- Detect if a watcher is already running

#### Alternative: Terminal Multiplexers

You can also use traditional tools if preferred:

```bash
# Using tmux
tmux new-session -d -s grepai 'grepai watch'

# Using screen
screen -dmS grepai grepai watch
```

### Troubleshooting

| Problem | Solution |
|---------|----------|
| High CPU usage | Check for too many file changes, review ignore patterns |
| Missing files | Check ignore patterns and file extensions |
| Index not updating | Check file permissions and watcher limits |
| Ollama connection failed | Ensure Ollama is running with the model loaded |

### System Limits (Linux)

On Linux, you may need to increase inotify watchers for large projects:

```bash
# Check current limit
cat /proc/sys/fs/inotify/max_user_watches

# Increase temporarily
sudo sysctl fs.inotify.max_user_watches=524288

# Increase permanently
echo "fs.inotify.max_user_watches=524288" | sudo tee -a /etc/sysctl.conf
```

If the watcher reports `no space left on device` (`ENOSPC`) while registering a directory, this refers to the per-user inotify watch quota, **not filesystem disk space**. The quota is shared by all processes owned by the user, so another editor, language server, or watcher can exhaust it after grepai starts. Increase `fs.inotify.max_user_watches` or stop unnecessary watcher processes, then restart `grepai watch`.

### Use Cases

#### Development Workflow

Keep the watcher running in a terminal while you code:

```bash
# Terminal 1: Watch for changes
grepai watch

# Terminal 2: Search as you need
grepai search "current feature implementation"
```

#### CI/CD Integration

For CI environments, run a one-time index:

```bash
grepai watch &
sleep 60  # Wait for initial indexing
grepai search "security vulnerabilities" --json --compact
```

### Workspace Mode

For multi-project setups, the watcher can index all projects in a workspace using a shared vector store:

```bash
# Start workspace watcher (foreground)
grepai watch --workspace my-fullstack

# Start workspace watcher (background)
grepai watch --workspace my-fullstack --background

# Check workspace watcher status
grepai watch --workspace my-fullstack --status

# Stop workspace watcher
grepai watch --workspace my-fullstack --stop
```

#### How Workspace Watching Differs

| Aspect | Single Project | Workspace |
|--------|---------------|-----------|
| Config source | `.grepai/config.yaml` | `~/.grepai/workspace.yaml` |
| Store/embedder | Per-project settings | Shared workspace settings |
| Chunking/ignore | Per-project | Per-project (each project keeps its own) |
| File path format | `src/App.tsx` | `workspace/project/src/App.tsx` |
| Symbol storage | `.grepai/symbols.gob` | Per-project `.grepai/symbols.gob` |
| Log file | `grepai-watch.log` | `grepai-workspace-{name}.log` |

#### Coexistence

Per-project and workspace watchers can run simultaneously. The per-project watcher indexes into the local store (e.g., `.grepai/index.gob`), while the workspace watcher indexes into the shared store (e.g., Qdrant or PostgreSQL). This is useful if you want both fast local search and cross-project search.

#### Log Locations (Workspace)

Workspace watcher logs follow the same OS-specific directories as single-project logs:

| Platform | Log File |
|----------|----------|
| Linux | `~/.local/state/grepai/logs/grepai-workspace-{name}.log` |
| macOS | `~/Library/Logs/grepai/grepai-workspace-{name}.log` |

See [Workspace Management](/grepai/workspace/) for full workspace setup and configuration.

### Commands Reference

- [`grepai watch`](/grepai/commands/grepai_watch/) - Full CLI reference
- [`grepai status`](/grepai/commands/grepai_status/) - Check index status
- [`grepai init`](/grepai/commands/grepai_init/) - Initialize configuration
