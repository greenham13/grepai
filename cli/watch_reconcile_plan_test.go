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

// Pumpkin's runtime parses "reconciliation queued: N project(s) need a walk,
// M skipped via git state" and then waits for N "Initial scan complete"
// lines; path-only checks must count as queued and run before full walks.
func TestStartupQueueLogStaysParseableAndRunsPathChecksFirst(t *testing.T) {
	var buf bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(previous)
	plans := map[string]indexer.StartupPlan{
		"a-full":  {Kind: indexer.StartupFull, Reason: "no completed scan receipt"},
		"b-paths": {Kind: indexer.StartupPaths, Paths: []string{"main.go"}},
		"c-skip":  {Kind: indexer.StartupSkip, HEAD: "abcdef0123"},
	}
	var projects []*workspaceProjectRuntime
	for _, name := range []string{"a-full", "b-paths", "c-skip"} {
		projects = append(projects, &workspaceProjectRuntime{project: config.ProjectEntry{Name: name}})
	}
	var order []string
	runStartupReconciliation(context.Background(), projects, 0, 0,
		func(_ context.Context, r *workspaceProjectRuntime) indexer.StartupPlan { return plans[r.project.Name] },
		func(_ context.Context, r *workspaceProjectRuntime, plan indexer.StartupPlan) error {
			order = append(order, r.project.Name)
			return nil
		})
	if strings.Join(order, ",") != "b-paths,a-full" {
		t.Fatalf("order=%v", order)
	}
	if !strings.Contains(buf.String(), "reconciliation queued: 2 project(s) need a walk, 1 skipped via git state\n") {
		t.Fatalf("queue line changed:\n%s", buf.String())
	}
}
