package indexer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/yoanbernabeu/grepai/config"
)

// IgnoreFileRecord is one .gitignore or .grepaiignore with the content the
// matcher compiled. Paths are slash-separated and relative to the root.
type IgnoreFileRecord struct {
	Path    string
	Content []byte
}

type ignoreManifest struct {
	Version int
	Key     string
	Files   []IgnoreFileRecord
}

const ignoreManifestVersion = 1

func ignoreManifestPath(root string) string {
	return filepath.Join(config.GetConfigDir(root), "ignore-files.gob")
}

// manifestKey binds saved records to the settings that decide which folders
// discovery prunes; the dynamic path policy is applied when records load.
func (m *IgnoreMatcher) manifestKey() string {
	scope := ""
	if m.policy != nil {
		scope = m.policy.Scope()
	}
	settings := []any{ignoreManifestVersion, m.extraDirs, m.externalGitignore, scope}
	// Old manifests with an external path need one prune, even if the
	// current rules were already in place when this version was installed.
	if m.externalGitignore != "" {
		settings = append(settings, m.externalHash)
	}
	raw, _ := json.Marshal(settings)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// refreshRuleFiles checks known files and both root names (which may have
// appeared while stopped). Discovering new nested files needs a rescan.
func (m *IgnoreMatcher) refreshRuleFiles(saved []IgnoreFileRecord) error {
	root, err := os.OpenRoot(m.projectRoot)
	if err != nil {
		return err
	}
	defer root.Close()

	missing := map[string]bool{".gitignore": true, ".grepaiignore": true}
	for _, record := range saved {
		if !isRuleFile(record.Path) || !filepath.IsLocal(filepath.FromSlash(record.Path)) {
			return fmt.Errorf("invalid saved rule path %q", record.Path)
		}
		delete(missing, record.Path)
	}
	records := saved
	if len(missing) > 0 {
		records = append([]IgnoreFileRecord(nil), saved...)
		for name := range missing {
			records = append(records, IgnoreFileRecord{Path: name})
		}
		sortWalkOrder(records)
	}
	return m.setFiles(records, root)
}

// loadIgnoreManifest returns the saved records and the settings key they
// were saved under.
func loadIgnoreManifest(root string) ([]IgnoreFileRecord, string, bool) {
	f, err := os.Open(ignoreManifestPath(root))
	if err != nil {
		return nil, "", false
	}
	defer f.Close()
	var manifest ignoreManifest
	if err := gob.NewDecoder(f).Decode(&manifest); err != nil {
		return nil, "", false
	}
	if manifest.Version != ignoreManifestVersion {
		return nil, "", false
	}
	return manifest.Files, manifest.Key, true
}

func saveIgnoreManifest(root, key string, records []IgnoreFileRecord) error {
	// Never create the config folder (or the root) just to save this.
	dest := ignoreManifestPath(root)
	f, err := os.CreateTemp(filepath.Dir(dest), ".ignore-files-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := gob.NewEncoder(f).Encode(ignoreManifest{Version: ignoreManifestVersion, Key: key, Files: records}); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), dest)
}

// discoverIgnoreFiles finds the rule files for an explicit build: through
// git's index and untracked listing, or by walking the tree for non-git roots
// and when a .grepaiignore negation can re-include gitignored folders (git
// does not list rule files inside those). Watcher starts never call it.
func (m *IgnoreMatcher) discoverIgnoreFiles() ([]IgnoreFileRecord, error) {
	records, err := gitIgnoreFiles(m.projectRoot, "", 0)
	if err != nil {
		return m.walkIgnoreFiles()
	}
	for _, record := range records {
		if path.Base(record.Path) == ".grepaiignore" {
			if _, negations := compileGrepaiIgnoreContent(record.Content); negations {
				return m.walkIgnoreFiles()
			}
		}
	}
	// The walk pruned config-ignored folders; drop their rule files the same way.
	kept := records[:0]
	for _, record := range records {
		pruned := false
		for dir := path.Dir(record.Path); dir != "." && dir != "/"; dir = path.Dir(dir) {
			if m.configPrunesDir(dir) {
				pruned = true
				break
			}
		}
		if !pruned {
			kept = append(kept, record)
		}
	}
	sortWalkOrder(kept)
	return kept, nil
}

var errNotGitRepo = errors.New("not a git work tree")

// gitProbeTimeout bounds one git listing during explicit rule discovery;
// GREPAI_GIT_PROBE_TIMEOUT overrides.
func gitProbeTimeout() time.Duration {
	if value := os.Getenv("GREPAI_GIT_PROBE_TIMEOUT"); value != "" {
		if d, err := time.ParseDuration(value); err == nil && d > 0 {
			return d
		}
	}
	return 60 * time.Second
}

// gitIgnoreFiles returns rule files git tracks or would show as untracked
// under root, plus those of nested repositories (git lists a nested
// repository only as its folder). prefix is root's path from the project.
func gitIgnoreFiles(root, prefix string, depth int) ([]IgnoreFileRecord, error) {
	ctx, cancel := context.WithTimeout(context.Background(), gitProbeTimeout())
	defer cancel()
	run := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", root}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
		cmd.WaitDelay = 100 * time.Millisecond
		return cmd.Output()
	}
	// Listings are relative to root even when root is a subfolder of a
	// larger repository, which is what the matcher needs.
	if _, err := run("rev-parse", "--show-toplevel"); err != nil {
		return nil, errNotGitRepo
	}
	out, err := run("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--",
		":(glob)**/.gitignore", ":(glob)**/.grepaiignore")
	if err != nil {
		return nil, err
	}
	var records []IgnoreFileRecord
	seen := map[string]bool{}
	for _, rel := range splitNUL(out) {
		if seen[rel] {
			continue
		}
		seen[rel] = true
		content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			continue // Deleted from the work tree but still in the index.
		}
		records = append(records, IgnoreFileRecord{Path: joinRel(prefix, rel), Content: content})
	}
	if depth >= 8 {
		return records, nil
	}
	// Nested repositories appear as untracked folders; git does not descend.
	dirs, err := run("ls-files", "-z", "--others", "--exclude-standard", "--directory", "--no-empty-directory")
	if err != nil {
		return nil, err
	}
	for _, rel := range splitNUL(dirs) {
		if !strings.HasSuffix(rel, "/") {
			continue
		}
		rel = strings.TrimSuffix(rel, "/")
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel), ".git")); err != nil {
			continue
		}
		nested, err := gitIgnoreFiles(filepath.Join(root, filepath.FromSlash(rel)), joinRel(prefix, rel), depth+1)
		if err != nil {
			continue
		}
		records = append(records, nested...)
	}
	return records, nil
}

func joinRel(prefix, rel string) string {
	if prefix == "" {
		return rel
	}
	return prefix + "/" + rel
}

func splitNUL(out []byte) []string {
	var parts []string
	for _, part := range bytes.Split(out, []byte{0}) {
		if len(part) > 0 {
			parts = append(parts, string(part))
		}
	}
	return parts
}

// sortWalkOrder sorts like filepath.Walk visits: component by component, so
// "a/.gitignore" precedes "a.b/.gitignore". Matcher order follows the walk.
func sortWalkOrder(records []IgnoreFileRecord) {
	sort.SliceStable(records, func(i, j int) bool {
		a, b := strings.Split(records[i].Path, "/"), strings.Split(records[j].Path, "/")
		for k := 0; k < len(a) && k < len(b); k++ {
			if a[k] != b[k] {
				return a[k] < b[k]
			}
		}
		return len(a) < len(b)
	})
}

// HasGrepaiNegations reports whether any loaded .grepaiignore re-includes paths.
func (m *IgnoreMatcher) HasGrepaiNegations() bool {
	m.rulesMu.RLock()
	defer m.rulesMu.RUnlock()
	return m.hasGrepaiNegations
}

// RuleFile returns the loaded content of one rule file.
func (m *IgnoreMatcher) RuleFile(rel string) ([]byte, bool) {
	rel = filepath.ToSlash(rel)
	m.rulesMu.RLock()
	defer m.rulesMu.RUnlock()
	for _, record := range m.files {
		if record.Path == rel {
			return record.Content, true
		}
	}
	return nil, false
}

// ReloadRuleFile re-reads one named rule file and swaps the rules in when
// its content differs from the loaded copy. It reads only that file. It
// reports whether the rules changed; the manifest is saved when they did.
func (m *IgnoreMatcher) ReloadRuleFile(rel string) (bool, error) {
	rel = filepath.ToSlash(rel)
	content, err := os.ReadFile(filepath.Join(m.projectRoot, filepath.FromSlash(rel)))
	removed := errors.Is(err, os.ErrNotExist)
	if err != nil && !removed {
		return false, err
	}
	m.rulesMu.RLock()
	current, before := m.allRecords, m.files
	m.rulesMu.RUnlock()
	records := make([]IgnoreFileRecord, 0, len(current)+1)
	found := false
	for _, record := range current {
		if record.Path != rel {
			records = append(records, record)
			continue
		}
		found = true
		if removed {
			continue
		}
		if bytes.Equal(record.Content, content) {
			return false, nil
		}
		records = append(records, IgnoreFileRecord{Path: rel, Content: content})
	}
	if !found {
		if removed {
			return false, nil
		}
		records = append(records, IgnoreFileRecord{Path: rel, Content: content})
	}
	sortWalkOrder(records)
	if err := m.setFiles(records, nil); err != nil {
		return false, err
	}
	if err := saveIgnoreManifest(m.projectRoot, m.manifestKey(), records); err != nil {
		return true, fmt.Errorf("save ignore-file manifest: %w", err)
	}
	m.rulesMu.RLock()
	after := m.files
	m.rulesMu.RUnlock()
	// A rule file inside an excluded folder changes the manifest, not the rules.
	return !equalRecords(before, after), nil
}

func equalRecords(a, b []IgnoreFileRecord) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path || !bytes.Equal(a[i].Content, b[i].Content) {
			return false
		}
	}
	return true
}

func isRuleFile(rel string) bool {
	base := path.Base(filepath.ToSlash(rel))
	return base == ".gitignore" || base == ".grepaiignore"
}
