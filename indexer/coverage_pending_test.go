package indexer

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestExternalCoverageReadsDurablePendingWithoutWriting(t *testing.T) {
	root := journalRoot(t)
	saved := Coverage{Version: coverageVersion, Built: true, State: CoverageComplete, Gaps: []CoverageGap{}, StoreMembership: "unverified"}
	raw, err := json.Marshal(saved)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(CoveragePath(root), raw, 0644); err != nil {
		t.Fatal(err)
	}
	j := loadPendingJournal(root)
	if err := j.admit([]string{"a.go", "b.go", "a.go"}); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	journal, err := os.ReadFile(pendingJournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		c, err := ReadCoverage(root)
		if err != nil || c.Pending != 2 || c.State != CoverageStale {
			t.Fatalf("coverage=%+v err=%v", c, err)
		}
	}
	after, err := os.Stat(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(CoveragePath(root))
	if err != nil {
		t.Fatal(err)
	}
	journalAgain, err := os.ReadFile(pendingJournalPath(root))
	if err != nil {
		t.Fatal(err)
	}
	if !before.ModTime().Equal(after.ModTime()) || !bytes.Equal(raw, again) || !bytes.Equal(journal, journalAgain) {
		t.Fatal("coverage reader wrote saved state")
	}
	// Applied in memory is still pending externally until durable commit.
	for _, p := range []string{"a.go", "b.go"} {
		token, err := j.begin(p)
		if err != nil {
			t.Fatal(err)
		}
		j.resolve(p, token)
	}
	c, err := ReadCoverage(root)
	if err != nil || c.Pending != 2 {
		t.Fatalf("unsaved coverage=%+v err=%v", c, err)
	}
	if err := j.commit(j.resolved()); err != nil {
		t.Fatal(err)
	}
	c, err = ReadCoverage(root)
	if err != nil || c.Pending != 0 || c.State != CoverageComplete {
		t.Fatalf("committed coverage=%+v err=%v", c, err)
	}
}

func TestExternalCoveragePreservesGapsAndClearsObsoleteCount(t *testing.T) {
	for _, gap := range []GapKind{GapNoLiveWatch, GapIgnoreManifestMissing, GapUnobservedWindow, GapScopeChanged} {
		t.Run(string(gap), func(t *testing.T) {
			root := journalRoot(t)
			gaps := []CoverageGap{{Kind: gap, Detail: "keep this reason"}}
			saved := Coverage{Version: coverageVersion, Built: true, State: coverageState(true, gaps, 99), Pending: 99, Gaps: gaps}
			raw, err := json.Marshal(saved)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(CoveragePath(root), raw, 0644); err != nil {
				t.Fatal(err)
			}
			for _, pending := range []int{0, 1} {
				if pending == 1 {
					if err := loadPendingJournal(root).admit([]string{"a.go"}); err != nil {
						t.Fatal(err)
					}
				}
				c, err := ReadCoverage(root)
				if err != nil || c.Pending != pending || c.State != coverageState(true, gaps, pending) || !reflect.DeepEqual(c.Gaps, gaps) {
					t.Fatalf("coverage=%+v err=%v", c, err)
				}
			}
		})
	}
}

func TestExternalCoverageRejectsPartialOrUnreadableJournal(t *testing.T) {
	for name, raw := range map[string]string{
		"torn append":               "\"a.go\"\n\"b.",
		"missing terminator":        "\"a.go\"",
		"malformed complete record": "\"a.go\"\nbad\n",
		"empty quoted path":         "\"a.go\"\n\"\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			root := journalRoot(t)
			if err := os.WriteFile(pendingJournalPath(root), []byte(raw), 0644); err != nil {
				t.Fatal(err)
			}
			if c, err := ReadCoverage(root); err == nil {
				t.Fatalf("invalid journal claimed coverage=%+v", c)
			}
		})
	}
	t.Run("read failure", func(t *testing.T) {
		root := journalRoot(t)
		if err := os.Mkdir(pendingJournalPath(root), 0755); err != nil {
			t.Fatal(err)
		}
		if c, err := ReadCoverage(root); err == nil {
			t.Fatalf("unreadable journal claimed coverage=%+v", c)
		}
	})
}

func TestExternalUnbuiltCoverageDoesNotCreateState(t *testing.T) {
	root := t.TempDir()
	c, err := ReadCoverage(root)
	if err != nil || c.State != CoverageUnbuilt || c.Pending != 0 {
		t.Fatalf("coverage=%+v err=%v", c, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".grepai")); !os.IsNotExist(err) {
		t.Fatalf("reader created state: %v", err)
	}
}
