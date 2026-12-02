package cli

import (
	"os"
	"runtime"
	"strconv"
)

// defaultWatchProcs caps the watcher's Go scheduler. A watcher is background
// work beside the person's editor: on a 24-core machine an uncapped startup
// reconcile plus GC ran on 8 to 10 cores for 20 minutes. GOMAXPROCS or
// GREPAI_WATCH_MAX_PROCS overrides.
const defaultWatchProcs = 2

func limitWatchProcs() int {
	if os.Getenv("GOMAXPROCS") != "" {
		return runtime.GOMAXPROCS(0)
	}
	limit := defaultWatchProcs
	if value, err := strconv.Atoi(os.Getenv("GREPAI_WATCH_MAX_PROCS")); err == nil && value > 0 {
		limit = value
	}
	if limit > runtime.NumCPU() {
		limit = runtime.NumCPU()
	}
	runtime.GOMAXPROCS(limit)
	return limit
}
