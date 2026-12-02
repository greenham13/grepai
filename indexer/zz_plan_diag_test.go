package indexer

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestZZPlanDiag(t *testing.T) {
	wsFile := os.Getenv("GREPAI_DIAG_WORKSPACE")
	if wsFile == "" {
		t.Skip("diagnostic only")
	}
	raw, _ := os.ReadFile(wsFile)
	var doc struct {
		Workspaces map[string]struct{ Projects []struct{ Name, Path string } }
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	out := &strings.Builder{}
	counts := map[string]int{}
	walksBefore := ignoreFileWalks.Load()
	start := time.Now()
	for _, p := range doc.Workspaces["ezoic"].Projects {
		t0 := time.Now()
		m, err := NewIgnoreMatcher(p.Path, nil, "")
		if err != nil {
			fmt.Fprintf(out, "%s\tmatcher-error %v\n", p.Name, err)
			continue
		}
		idx := NewIndexer(p.Path, nil, nil, NewChunker(512, 50), NewScanner(p.Path, m), time.Time{})
		idx.SetReconciliationScope(idx.snapshot.gitState.Scope)
		keys := make([]string, 0, len(idx.snapshot.entries))
		for k := range idx.snapshot.entries {
			keys = append(keys, k)
		}
		plan := idx.PlanStartupReconcile(context.Background(), func(context.Context) ([]string, error) { return keys, nil })
		kind := map[StartupPlanKind]string{StartupSkip: "skip", StartupPaths: "paths", StartupFull: "full"}[plan.Kind]
		key := kind
		if plan.Kind == StartupFull {
			key += ":" + strings.SplitN(plan.Reason, ":", 2)[0]
		}
		counts[key]++
		fmt.Fprintf(out, "%s\t%s\t%d paths\t%s\t%s\n", p.Name, kind, len(plan.Paths), plan.Reason, time.Since(t0).Round(time.Millisecond))
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Fprintf(out, "=== summary (%s, rule-file walks %d)\n", time.Since(start).Round(time.Second), ignoreFileWalks.Load()-walksBefore)
	for _, k := range keys {
		fmt.Fprintf(out, "%s: %d\n", k, counts[k])
	}
	os.WriteFile(os.Getenv("GREPAI_DIAG_OUT"), []byte(out.String()), 0o644)
}
