package indexer

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRealLegacySingleProjectKeepsSavedCoverage(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".grepai")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	original := map[string][]byte{}
	for _, name := range []string{"scan-snapshot.gob", "index.gob"} {
		raw, err := os.ReadFile(filepath.Join("testdata", "legacy-single-546d18a", name))
		if err != nil {
			t.Fatal(err)
		}
		original[name] = raw
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0644); err != nil {
			t.Fatal(err)
		}
	}
	gitCalls := forbidGit(t)
	c, err := ReadCoverage(root)
	if err != nil || !c.Built || c.State != CoverageStale || !c.HasGap(GapUnobservedWindow) || !strings.Contains(c.Summary(), "coverage is unknown") {
		t.Fatalf("old single-project coverage = %+v, %v", c, err)
	}
	// The receipt itself is empty: this case must use the saved entries and
	// named store rather than depend on a git build receipt.
	snapshot := loadScanSnapshot(root)
	if len(snapshot.entries) != 2 || snapshot.legacy.scope != "" {
		t.Fatalf("unexpected real fixture: entries=%d scope=%q", len(snapshot.entries), snapshot.legacy.scope)
	}
	c, err = RecordCoverageGap(root, GapIgnoreManifestMissing, "saved ignore rules are missing")
	if err != nil || !c.Built || c.State != CoverageUnavailable || !c.HasGap(GapUnobservedWindow) {
		t.Fatalf("old single-project watch coverage = %+v, %v", c, err)
	}
	for name, want := range original {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("saved work changed: %s: %v", name, err)
		}
	}
	if gitCalls() != "" {
		t.Fatalf("legacy load ran git: %s", gitCalls())
	}
}

func TestLegacySnapshotAloneDoesNotClaimSavedIndex(t *testing.T) {
	for _, contents := range [][]byte{nil, {}} {
		root := t.TempDir()
		dir := filepath.Join(root, ".grepai")
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join("testdata", "legacy-single-546d18a", "scan-snapshot.gob"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "scan-snapshot.gob"), raw, 0644); err != nil {
			t.Fatal(err)
		}
		if contents != nil {
			if err := os.WriteFile(filepath.Join(dir, "index.gob"), contents, 0644); err != nil {
				t.Fatal(err)
			}
		}
		c, err := ReadCoverage(root)
		if err != nil || c.Built || c.State != CoverageUnbuilt {
			t.Fatalf("missing/empty store claimed saved work: %+v, %v", c, err)
		}
	}
}

// F-832: old single-project builds saved entries and an empty receipt. A
// Qdrant or Postgres store keeps its documents outside .grepai (no index.gob),
// so its configured backend must count as the saved store.
func TestLegacySingleProjectRemoteStoreKeepsSavedCoverage(t *testing.T) {
	for _, backend := range []string{"qdrant", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, ".grepai")
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join("testdata", "legacy-single-546d18a", "scan-snapshot.gob"))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "scan-snapshot.gob"), raw, 0644); err != nil {
				t.Fatal(err)
			}
			cfg := "store:\n  backend: " + backend + "\n"
			if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0644); err != nil {
				t.Fatal(err)
			}
			c, err := ReadCoverage(root)
			if err != nil || !c.Built || c.State != CoverageStale || !c.HasGap(GapUnobservedWindow) {
				t.Fatalf("legacy %s coverage = %+v, %v", backend, c, err)
			}
		})
	}
}

// A gob config without index.gob holds no saved store, so it stays unbuilt.
func TestLegacySnapshotGobConfigWithoutStoreStaysUnbuilt(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".grepai")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "legacy-single-546d18a", "scan-snapshot.gob"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "scan-snapshot.gob"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("store:\n  backend: gob\n"), 0644); err != nil {
		t.Fatal(err)
	}
	c, err := ReadCoverage(root)
	if err != nil || c.Built || c.State != CoverageUnbuilt {
		t.Fatalf("gob config without index.gob claimed saved work: %+v, %v", c, err)
	}
}
