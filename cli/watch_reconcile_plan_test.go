package cli

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/indexer"
)

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &buf
}

// explicitRescan makes the watch under test the one the user asked to build
// (`grepai watch --rescan`): the only kind of start that walks a project.
func explicitRescan(t *testing.T) {
	t.Helper()
	previous := watchRescan
	watchRescan = true
	t.Cleanup(func() { watchRescan = previous })
}

func queueProjects(names ...string) []*workspaceProjectRuntime {
	var projects []*workspaceProjectRuntime
	for _, name := range names {
		projects = append(projects, &workspaceProjectRuntime{project: config.ProjectEntry{Name: name}})
	}
	return projects
}

// Pumpkin's runtime parses "reconciliation queued: N project(s) need a walk,
// M skipped via git state" and then waits for N "Initial scan complete"
// lines. The line is printed only for explicit builds, which really walk;
// journal replays run first and are not announced as walks.
func TestStartupQueueAnnouncesOnlyExplicitBuildsAsWalks(t *testing.T) {
	buf := captureLog(t)
	plans := map[string]indexer.StartupPlan{
		"a-build": {Kind: indexer.StartupBuild, Reason: "explicit rescan"},
		"b-paths": {Kind: indexer.StartupPaths, Paths: []string{"main.go"}},
		"c-none":  {Kind: indexer.StartupNone},
	}
	var order []string
	runStartupQueue(context.Background(), queueProjects("a-build", "b-paths", "c-none"), 0, 0,
		func(r *workspaceProjectRuntime) indexer.StartupPlan { return plans[r.project.Name] },
		func(_ context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
			order = append(order, r.project.Name)
			return nil
		})
	if strings.Join(order, ",") != "b-paths,a-build" {
		t.Fatalf("order=%v", order)
	}
	if !strings.Contains(buf.String(), "reconciliation queued: 1 project(s) need a walk, 0 skipped via git state\n") {
		t.Fatalf("queue line changed:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "startup queue: 1 replay(s) of saved changes, 1 explicit build(s), 1 need no work\n") {
		t.Fatalf("startup line changed:\n%s", buf.String())
	}
}

// A start nobody asked to rescan runs nothing for projects without saved
// changes and never claims a walk was queued or a scan completed.
func TestStartupQueueWithoutRescanClaimsNoScan(t *testing.T) {
	buf := captureLog(t)
	ran := 0
	runStartupQueue(context.Background(), queueProjects("one", "two"), 0, 0,
		func(*workspaceProjectRuntime) indexer.StartupPlan {
			return indexer.StartupPlan{Kind: indexer.StartupNone}
		},
		func(context.Context, *workspaceProjectRuntime, indexer.StartupPlan) error { ran++; return nil })
	if ran != 0 {
		t.Fatalf("ran %d project(s) that had no saved work", ran)
	}
	if strings.Contains(buf.String(), "reconciliation queued") || strings.Contains(buf.String(), "Initial scan complete") {
		t.Fatalf("a no-scan start reported a scan:\n%s", buf.String())
	}
}
