package indexer

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExternalCoverageDuringAppendAndReplacement(t *testing.T) {
	root := journalRoot(t)
	path := pendingJournalPath(root)
	if err := os.WriteFile(path, []byte("\"first.go\"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// A read between append writes must not mistake the valid prefix for
	// the whole backlog. The next explicit read succeeds once it is complete.
	if _, err := f.WriteString("\"second"); err != nil {
		t.Fatal(err)
	}
	if c, err := ReadCoverage(root); err == nil {
		t.Fatalf("partial append reported %+v", c)
	}
	if _, err := f.WriteString(".go\"\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if c, err := ReadCoverage(root); err != nil || c.Pending != 2 || c.State != CoverageUnbuilt {
		t.Fatalf("completed append=%+v %v", c, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(root, ".grepai", "replacement")
	if err := os.WriteFile(replacement, []byte("\"second.go\"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	if c, err := ReadCoverage(root); err != nil || c.Pending != 1 {
		t.Fatalf("replacement=%+v %v", c, err)
	}
}
