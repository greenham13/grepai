package indexer

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRestartRefreshesSavedNestedRulesWithoutDiscovery(t *testing.T) {
	root := gitProject(t, map[string]string{
		".gitignore":        ".grepai/\n",
		"src/.grepaiignore": "a.go\n",
		"src/b.go":          "package src\n",
	})
	buildProject(t, root, newMockStore())
	gitCalls := forbidGit(t)
	walks := ignoreFileWalks.Load()
	load := func(stale, ignoreA, ignoreB bool, extra ...string) {
		t.Helper()
		m, err := NewSavedIgnoreMatcher(root, extra, "")
		if err != nil {
			t.Fatal(err)
		}
		if m.SavedRulesStale() != stale || m.ShouldIgnore("src/a.go") != ignoreA || m.ShouldIgnore("src/b.go") != ignoreB {
			t.Fatalf("stale=%v a=%v b=%v", m.SavedRulesStale(), m.ShouldIgnore("src/a.go"), m.ShouldIgnore("src/b.go"))
		}
		if stale {
			if err := m.SaveRuleFiles(); err != nil {
				t.Fatal(err)
			}
		}
	}

	load(false, true, false)
	writeProjectFile(t, root, "src/.grepaiignore", "b.go\n")
	load(true, false, true)
	load(false, false, true)
	load(true, true, true, "src")
	writeProjectFile(t, root, "src/.grepaiignore", "a.go\n")
	load(true, true, false)
	if err := os.Remove(filepath.Join(root, "src", ".grepaiignore")); err != nil {
		t.Fatal(err)
	}
	load(true, false, false)
	load(false, false, false)
	if walks != ignoreFileWalks.Load() || gitCalls() != "" {
		t.Fatalf("restart discovered rules: walks=%d git=%q", ignoreFileWalks.Load()-walks, gitCalls())
	}
}

func TestRestartRejectsUnreadableRules(t *testing.T) {
	root := gitProject(t, map[string]string{"main.go": "package main\n"})
	buildProject(t, root, newMockStore())
	if _, err := NewSavedIgnoreMatcher(root, nil, t.TempDir()); err == nil {
		t.Fatal("unreadable external rules silently allowed")
	}
	if err := os.Mkdir(filepath.Join(root, ".grepaiignore"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSavedIgnoreMatcher(root, nil, ""); err == nil {
		t.Fatal("unreadable project rules silently allowed")
	}
}
