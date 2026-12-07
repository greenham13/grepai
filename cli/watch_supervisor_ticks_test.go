package cli

import (
	"context"
	"time"
)

// withWatchSupervisorReconcileInterval drives the supervisor's worktree
// refresh from a test clock: each tick stands for one "git changed its
// worktrees" event. Production has no such timer; it only gets git events.
func withWatchSupervisorReconcileInterval(interval time.Duration) dynamicWatchSupervisorOption {
	return withWatchSupervisorWorktreeChanges(func(ctx context.Context, _ string) <-chan struct{} {
		changes := make(chan struct{}, 1)
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					select {
					case changes <- struct{}{}:
					default:
					}
				}
			}
		}()
		return changes
	})
}
