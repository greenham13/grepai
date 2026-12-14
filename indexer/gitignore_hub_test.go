package indexer

import (
	"path/filepath"
	"testing"
)

func TestHubBuildKeepsNestedSourceWithoutSiblingNegation(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n"})
	for _, repo := range []string{"one", "two"} {
		writeProjectFile(t, root, repo+"/.gitignore", "*\n!*.*\n!*/\nbuild/\n")
		writeProjectFile(t, root, repo+"/pkg/server/main.go", "package server\n")
		writeProjectFile(t, root, repo+"/build/drop.go", "package drop\n")
		runSnapshotGit(t, filepath.Join(root, repo), "init")
	}
	writeProjectFile(t, root, "one/.grepaiignore", "!*\n")
	matcher, err := NewIgnoreMatcher(root, []string{".git", ".grepai", "node_modules"}, "")
	if err != nil {
		t.Fatal(err)
	}
	assertHub := func(m *IgnoreMatcher) {
		t.Helper()
		if m.ShouldSkipDir("two/pkg") {
			t.Error("!*/ must keep extensionless folders")
		}
		if !m.ShouldSkipDir("two/build") {
			t.Error("sibling negation must not open build")
		}
		files, _, err := NewScanner(root, m).Scan()
		if err != nil {
			t.Fatal(err)
		}
		found := map[string]bool{}
		for _, f := range files {
			found[filepath.ToSlash(f.Path)] = true
		}
		if !found["one/pkg/server/main.go"] || !found["two/pkg/server/main.go"] {
			t.Errorf("nested source missing: %v", found)
		}
		if found["two/build/drop.go"] {
			t.Error("sibling negation leaked")
		}
	}
	assertHub(matcher)
	if err := matcher.SaveRuleFiles(); err != nil {
		t.Fatal(err)
	}
	walks := ignoreFileWalks.Load()
	saved, err := NewSavedIgnoreMatcher(root, []string{".git", ".grepai", "node_modules"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if ignoreFileWalks.Load() != walks {
		t.Fatal("restart discovered rules")
	}
	assertHub(saved)
}

func TestDirectoryNegationUsesDirectoryForm(t *testing.T) {
	for _, source := range []string{".gitignore", ".grepaiignore"} {
		t.Run(source, func(t *testing.T) {
			root := t.TempDir()
			writeProjectFile(t, root, source, "*\n!*.*\n!*/\n")
			writeProjectFile(t, root, "pkg/deep/main.go", "package main\n")
			m, err := NewIgnoreMatcher(root, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			if m.ShouldSkipDir("pkg") || m.ShouldSkipDir("pkg/deep") {
				t.Error("directory re-include lost")
			}
			if !m.ShouldIgnore("binary") {
				t.Error("file was treated as directory")
			}
			if m.ShouldIgnore("pkg/deep/main.go") {
				t.Error("source file excluded")
			}
		})
	}
}

func TestNestedNegationDoesNotOpenSiblingIgnoredDirectory(t *testing.T) {
	root := t.TempDir()
	writeProjectFile(t, root, "one/.grepaiignore", "!*\n")
	writeProjectFile(t, root, "two/.gitignore", "*\n!*.*\n")
	writeProjectFile(t, root, "two/pkg/main.go", "package main\n")
	m, err := NewIgnoreMatcher(root, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if !m.ShouldSkipDir("two/pkg") {
		t.Error("sibling negation opened ignored folder")
	}
}
