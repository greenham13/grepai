package indexer

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	ignore "github.com/sabhiram/go-gitignore"
)

// expandTilde replaces a leading ~ with the user's home directory.
func expandTilde(path string) string {
	if !strings.HasPrefix(path, "~") {
		return path
	}
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return path
	}
	if path == "~" {
		return homeDir
	}
	if strings.HasPrefix(path, "~/") {
		return filepath.Join(homeDir, path[2:])
	}
	return path
}

// nestedMatcher holds a gitignore matcher and its base directory
type nestedMatcher struct {
	matcher *ignore.GitIgnore
	baseDir string // relative path from project root (empty for root .gitignore)
}

// grepaiMatcher holds a pair of matchers for .grepaiignore files.
// "full" uses original patterns (with negations) for the actual decision.
// "any" uses all patterns converted to positive for detecting if the file has an opinion.
type grepaiMatcher struct {
	full    *ignore.GitIgnore // Matcher with original patterns (including negations)
	any     *ignore.GitIgnore // Matcher with all patterns as positive (for detection)
	baseDir string            // relative path from project root
}

type IgnoreMatcher struct {
	policy             PathPolicy
	projectRoot        string
	nestedMatchers     []nestedMatcher // .gitignore matchers
	extraDirs          []string        // patterns from config
	grepaiMatchers     []grepaiMatcher // .grepaiignore matchers
	hasGrepaiNegations bool            // true if any .grepaiignore has ! patterns

	// Hard exclusions: config ignore and the external gitignore. Only the
	// root .grepaiignore may re-include what they exclude; nested
	// .grepaiignore files cannot (a repo's "!*" would otherwise undo them).
	extraMatcher     *ignore.GitIgnore
	externalMatcher  *ignore.GitIgnore
	rootGrepai       *grepaiMatcher
	hasRootNegations bool

	hardDirMu    sync.Mutex
	hardDirCache map[string]bool

	// rulesMu guards the compiled rule files, which a startup refresh can
	// replace while the watcher and scanner evaluate paths.
	rulesMu sync.RWMutex
	files   []IgnoreFileRecord
	// allRecords is the unfiltered set files was compiled from; it is what
	// the manifest stores.
	allRecords        []IgnoreFileRecord
	savedRulesStale   bool
	externalGitignore string
}

func NewIgnoreMatcher(projectRoot string, extraIgnore []string, externalGitignore string) (*IgnoreMatcher, error) {
	m, err := newIgnoreMatcherBase(projectRoot, extraIgnore, externalGitignore)
	if err != nil {
		return nil, err
	}
	records, err := m.discoverIgnoreFiles()
	if err != nil {
		return nil, err
	}
	if err := m.setFiles(records); err != nil {
		return nil, err
	}
	return m, nil
}

// ErrIgnoreRulesNotSaved means no explicit build has saved this project's
// rule files. Finding them needs a listing of the tree, which only an
// explicit build may do.
var ErrIgnoreRulesNotSaved = errors.New("ignore rules were never saved for this project")

// NewSavedIgnoreMatcher builds the matcher from the rule files saved by the
// last explicit build or live rule change. It never lists the tree and never
// runs git: without saved rules it returns ErrIgnoreRulesNotSaved. Rules saved
// under different ignore settings are still loaded (they are filtered again
// here) and SavedRulesStale reports the difference.
func NewSavedIgnoreMatcher(projectRoot string, extraIgnore []string, externalGitignore string) (*IgnoreMatcher, error) {
	m, err := newIgnoreMatcherBase(projectRoot, extraIgnore, externalGitignore)
	if err != nil {
		return nil, err
	}
	records, key, ok := loadIgnoreManifest(projectRoot)
	if !ok {
		return nil, ErrIgnoreRulesNotSaved
	}
	if err := m.setFiles(records); err != nil {
		return nil, err
	}
	m.savedRulesStale = key != m.manifestKey()
	return m, nil
}

// SavedRulesStale reports that the saved rule files were collected under
// other ignore settings, so rule files in folders those settings pruned may
// be missing.
func (m *IgnoreMatcher) SavedRulesStale() bool { return m.savedRulesStale }

// SaveRuleFiles saves the loaded rule files for later starts.
func (m *IgnoreMatcher) SaveRuleFiles() error {
	m.rulesMu.RLock()
	records := m.allRecords
	m.rulesMu.RUnlock()
	if err := saveIgnoreManifest(m.projectRoot, m.manifestKey(), records); err != nil {
		return fmt.Errorf("save ignore-file manifest: %w", err)
	}
	m.savedRulesStale = false
	return nil
}

func newIgnoreMatcherBase(projectRoot string, extraIgnore []string, externalGitignore string) (*IgnoreMatcher, error) {
	policy, policyErr := newPathPolicy(projectRoot)
	if policyErr != nil {
		return nil, policyErr
	}
	m := &IgnoreMatcher{
		policy:            policy,
		projectRoot:       projectRoot,
		extraDirs:         extraIgnore,
		externalGitignore: externalGitignore,
	}

	// Load external gitignore file if specified
	if externalGitignore != "" {
		expandedPath := expandTilde(externalGitignore)
		gi, err := ignore.CompileIgnoreFile(expandedPath)
		if err != nil {
			if os.IsNotExist(err) {
				log.Printf("Warning: external gitignore file not found: %s", expandedPath)
			} else {
				log.Printf("Warning: failed to load external gitignore: %v", err)
			}
		} else {
			m.externalMatcher = gi
		}
	}

	if len(extraIgnore) > 0 {
		m.extraMatcher = ignore.CompileIgnoreLines(extraIgnore...)
	}
	return m, nil
}

// ignoreFileWalks counts full-tree rule-file walks; tests assert restarts do none.
var ignoreFileWalks atomic.Int64

// walkIgnoreFiles is the full-tree discovery an explicit build uses when git
// cannot list the rule files (not a repository) or a .grepaiignore negation can re-include
// gitignored folders whose own rule files git does not list.
func (m *IgnoreMatcher) walkIgnoreFiles() ([]IgnoreFileRecord, error) {
	ignoreFileWalks.Add(1)
	projectRoot := m.projectRoot
	var records []IgnoreFileRecord
	err := filepath.Walk(projectRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			if path != projectRoot && os.IsNotExist(err) {
				return nil
			}
			if m.policy != nil {
				return &PathPolicyError{Root: projectRoot, Path: path, Err: err}
			}
			return nil // Skip inaccessible paths
		}

		rel, relErr := filepath.Rel(projectRoot, path)
		if relErr != nil {
			return relErr
		}
		excluded, policyErr := m.policyExcluded(rel)
		if policyErr != nil {
			return policyErr
		}
		if excluded {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		if info.IsDir() {
			if path != projectRoot && m.configPrunesDir(filepath.ToSlash(rel)) {
				return filepath.SkipDir
			}
			return nil
		}

		baseName := filepath.Base(path)
		if baseName != ".gitignore" && baseName != ".grepaiignore" {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return nil // Skip unreadable rule files, as before
		}
		records = append(records, IgnoreFileRecord{Path: filepath.ToSlash(rel), Content: content})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// configPrunesDir reports whether config ignore entries prune a folder from
// rule-file discovery: an exact base-name entry or a wildcard entry
// ("*-worktree-*"), so rule files inside an excluded folder are never loaded.
func (m *IgnoreMatcher) configPrunesDir(rel string) bool {
	base := path.Base(rel)
	for _, dir := range m.extraDirs {
		if base == dir {
			return true
		}
	}
	return m.extraMatcher != nil && (m.extraMatcher.MatchesPath(rel) || m.extraMatcher.MatchesPath(rel+"/"))
}

// setFiles replaces the compiled rule files. Policy-excluded folders are
// filtered here so a dynamic policy applies to saved records too.
func (m *IgnoreMatcher) setFiles(records []IgnoreFileRecord) error {
	var nested []nestedMatcher
	var grepai []grepaiMatcher
	var kept []IgnoreFileRecord
	hasNegations, hasRootNegations := false, false
	if m.externalMatcher != nil {
		nested = append(nested, nestedMatcher{matcher: m.externalMatcher, baseDir: ""})
	}
	for _, record := range records {
		rel := filepath.FromSlash(record.Path)
		skip, err := m.ruleFileExcluded(rel)
		if err != nil {
			return err
		}
		if skip {
			continue
		}
		kept = append(kept, record)
		baseDir := filepath.Dir(rel)
		if baseDir == "." {
			baseDir = ""
		}
		switch filepath.Base(rel) {
		case ".gitignore":
			nested = append(nested, nestedMatcher{matcher: ignore.CompileIgnoreLines(strings.Split(string(record.Content), "\n")...), baseDir: baseDir})
		case ".grepaiignore":
			gm, negations := compileGrepaiIgnoreContent(record.Content)
			gm.baseDir = baseDir
			grepai = append(grepai, gm)
			if negations {
				hasNegations = true
				if baseDir == "" {
					hasRootNegations = true
				}
			}
		}
	}
	if len(m.extraDirs) > 0 {
		nested = append(nested, nestedMatcher{matcher: ignore.CompileIgnoreLines(m.extraDirs...), baseDir: ""})
	}
	var root *grepaiMatcher
	for i := range grepai {
		if grepai[i].baseDir == "" {
			root = &grepai[i]
		}
	}
	m.rulesMu.Lock()
	defer m.rulesMu.Unlock()
	m.nestedMatchers = nested
	m.grepaiMatchers = grepai
	m.rootGrepai = root
	m.hasGrepaiNegations = hasNegations
	m.hasRootNegations = hasRootNegations
	m.files = kept
	m.allRecords = records
	m.hardDirMu.Lock()
	m.hardDirCache = nil
	m.hardDirMu.Unlock()
	return nil
}

// ruleFileExcluded applies the walk's pruning to a listed rule file: policy
// exclusion of the file or any parent, and config pruning of any parent.
func (m *IgnoreMatcher) ruleFileExcluded(rel string) (bool, error) {
	for dir := rel; dir != "." && dir != string(filepath.Separator) && dir != ""; dir = filepath.Dir(dir) {
		excluded, err := m.policyExcluded(dir)
		if err != nil || excluded {
			return excluded, err
		}
		if dir != rel && m.configPrunesDir(filepath.ToSlash(dir)) {
			return true, nil
		}
	}
	return false, nil
}

func (m *IgnoreMatcher) shouldIgnore(path string) bool {
	m.rulesMu.RLock()
	defer m.rulesMu.RUnlock()
	return m.shouldIgnoreLocked(path)
}

func (m *IgnoreMatcher) shouldIgnoreLocked(path string) bool {
	// The root directory itself ("." from filepath.Rel) must never be ignored.
	// Patterns like ".*/" would otherwise match "." and cause the entire
	// directory tree to be skipped.
	if path == "." {
		return false
	}

	normalizedPath := filepath.ToSlash(path)

	if m.hardExcluded(normalizedPath) {
		return true
	}

	// Phase 1: Check if .grepaiignore has an opinion
	result, hasOpinion, grepaiBaseDir := m.evalGrepaiIgnore(normalizedPath)
	if hasOpinion {
		if result {
			return true // .grepaiignore says ignore → always respect
		}
		// .grepaiignore says don't ignore (negation).
		// Only override .gitignore at the same level or shallower.
		// If a deeper .gitignore ignores this path, respect the .gitignore.
		if ignored, gitBaseDir := m.evalGitIgnoreWithLevel(normalizedPath); ignored && len(gitBaseDir) > len(grepaiBaseDir) {
			return true // Deeper .gitignore wins over shallower .grepaiignore
		}
		return false
	}

	// Phase 2: No .grepaiignore opinion, delegate to .gitignore + extra patterns
	return m.evalGitIgnore(normalizedPath)
}

// ShouldSkipDir determines if a directory can be skipped entirely via filepath.SkipDir.
// If .grepaiignore has negation patterns, we must descend into ignored directories
// because individual files inside may be re-included.
func (m *IgnoreMatcher) shouldSkipDir(path string) bool {
	m.rulesMu.RLock()
	defer m.rulesMu.RUnlock()
	if !m.shouldIgnoreLocked(path) {
		return false // Not ignored, don't skip
	}

	normalizedPath := filepath.ToSlash(path)

	// Nothing below a hard-excluded dir can come back unless the root
	// .grepaiignore re-includes something.
	if !m.hasRootNegations && m.hardExcluded(normalizedPath) {
		return true
	}

	// If .grepaiignore explicitly says to ignore this dir → safe to skip
	if result, hasOpinion, _ := m.evalGrepaiIgnore(normalizedPath); hasOpinion {
		return result
	}

	// Ignored by gitignore/extra patterns. If no negations in any .grepaiignore → safe to skip
	if !m.hasGrepaiNegations {
		return true
	}

	// There are negation patterns: files inside might be re-included, don't skip
	return false
}

// evalGrepaiIgnore checks .grepaiignore matchers for the path.
// Returns (result, hasOpinion, baseDir) where baseDir is the directory level of the matching .grepaiignore.
// The most specific matcher (longest baseDir) wins.
func (m *IgnoreMatcher) evalGrepaiIgnore(normalizedPath string) (bool, bool, string) {
	var bestMatch *grepaiMatcher
	bestBaseLen := -1

	for i := range m.grepaiMatchers {
		gm := &m.grepaiMatchers[i]
		relPath := matcherRelPath(normalizedPath, gm.baseDir)
		if relPath == "" && gm.baseDir != "" {
			continue // This matcher doesn't apply to this path
		}
		if relPath == "." {
			continue // A .grepaiignore rules its contents, not its own folder
		}

		// Check if the "any" matcher detects this path (any pattern matches, positive or negative)
		if gm.any.MatchesPath(relPath) || gm.any.MatchesPath(relPath+"/") {
			if len(gm.baseDir) > bestBaseLen {
				bestMatch = gm
				bestBaseLen = len(gm.baseDir)
			}
		}
	}

	if bestMatch == nil {
		return false, false, "" // No .grepaiignore has an opinion
	}

	relPath := matcherRelPath(normalizedPath, bestMatch.baseDir)
	// The full matcher (with negations) gives the final answer.
	// Check both with and without trailing slash. The trailing-slash variant
	// is more specific (matches directory patterns), so if it says "not ignored"
	// (negation matched), that takes precedence.
	matchPlain := bestMatch.full.MatchesPath(relPath)
	matchSlash := bestMatch.full.MatchesPath(relPath + "/")
	if matchPlain && !matchSlash {
		// The trailing-slash check negated the match → not ignored
		return false, true, bestMatch.baseDir
	}
	return matchPlain || matchSlash, true, bestMatch.baseDir
}

// hardExcluded reports whether the path, or a folder above it, is excluded by
// a rule that nested .grepaiignore files cannot override: config ignore, the
// external gitignore, or a root .grepaiignore exclusion of a parent folder.
// A root .grepaiignore negation that matches the path itself still wins, as
// documented upstream.
func (m *IgnoreMatcher) hardExcluded(normalizedPath string) bool {
	if m.extraMatcher == nil && m.externalMatcher == nil && m.rootGrepai == nil {
		return false
	}
	if result, opinion := m.rootGrepaiDecision(normalizedPath); opinion && !result {
		return false
	}
	for i := 0; i < len(normalizedPath); i++ {
		if normalizedPath[i] == '/' && m.hardDir(normalizedPath[:i]) {
			return true
		}
	}
	// The path itself: only config/external. A root .grepaiignore match on
	// the path keeps upstream's nested-override behaviour (phase 1).
	return m.configOrExternal(normalizedPath)
}

func (m *IgnoreMatcher) configOrExternal(p string) bool {
	if matchesEither(m.extraMatcher, p) || matchesEither(m.externalMatcher, p) {
		return true
	}
	base := filepath.Base(p)
	for _, dir := range m.extraDirs {
		if base == dir {
			return true
		}
	}
	return false
}

// hardDir reports whether a parent folder is hard-excluded. The root
// .grepaiignore decides first; otherwise config ignore and the external
// gitignore do.
func (m *IgnoreMatcher) hardDir(p string) bool {
	m.hardDirMu.Lock()
	cached, ok := m.hardDirCache[p]
	m.hardDirMu.Unlock()
	if ok {
		return cached
	}
	var hard bool
	if result, opinion := m.rootGrepaiDecision(p); opinion {
		hard = result
	} else {
		hard = m.configOrExternal(p)
	}
	m.hardDirMu.Lock()
	if m.hardDirCache == nil {
		m.hardDirCache = make(map[string]bool)
	}
	m.hardDirCache[p] = hard
	m.hardDirMu.Unlock()
	return hard
}

// rootGrepaiDecision evaluates only the root .grepaiignore, with the same
// plain/trailing-slash rule as evalGrepaiIgnore.
func (m *IgnoreMatcher) rootGrepaiDecision(p string) (bool, bool) {
	gm := m.rootGrepai
	if gm == nil {
		return false, false
	}
	if !gm.any.MatchesPath(p) && !gm.any.MatchesPath(p+"/") {
		return false, false
	}
	matchPlain := gm.full.MatchesPath(p)
	matchSlash := gm.full.MatchesPath(p + "/")
	if matchPlain && !matchSlash {
		return false, true
	}
	return matchPlain || matchSlash, true
}

func matchesEither(gi *ignore.GitIgnore, p string) bool {
	return gi != nil && (gi.MatchesPath(p) || gi.MatchesPath(p+"/"))
}

// evalGitIgnore checks extra dirs and .gitignore matchers (original ShouldIgnore logic).
func (m *IgnoreMatcher) evalGitIgnore(normalizedPath string) bool {
	ignored, _ := m.evalGitIgnoreWithLevel(normalizedPath)
	return ignored
}

// evalGitIgnoreWithLevel checks .gitignore/extra patterns and returns the deepest matching level.
func (m *IgnoreMatcher) evalGitIgnoreWithLevel(normalizedPath string) (bool, string) {
	found := false
	deepestBaseDir := ""

	// Check extra directories (root-level, baseDir="")
	base := filepath.Base(normalizedPath)
	for _, dir := range m.extraDirs {
		if base == dir {
			found = true
			break
		}
	}

	// Check nested gitignore patterns, find the deepest match
	for _, nm := range m.nestedMatchers {
		relPath := matcherRelPath(normalizedPath, nm.baseDir)
		if relPath == "" && nm.baseDir != "" {
			continue
		}

		if nm.matcher.MatchesPath(relPath) || nm.matcher.MatchesPath(relPath+"/") {
			if !found || len(nm.baseDir) > len(deepestBaseDir) {
				deepestBaseDir = nm.baseDir
				found = true
			}
		}
	}

	return found, deepestBaseDir
}

// matcherRelPath computes the path relative to a matcher's base directory.
// Returns empty string if the path is outside the matcher's scope (when baseDir is non-empty).
func matcherRelPath(normalizedPath, baseDir string) string {
	if baseDir == "" {
		return normalizedPath
	}
	normalizedBase := filepath.ToSlash(baseDir)
	if normalizedPath == normalizedBase {
		return "."
	}
	if strings.HasPrefix(normalizedPath, normalizedBase+"/") {
		return strings.TrimPrefix(normalizedPath, normalizedBase+"/")
	}
	return "" // Path is outside this matcher's scope
}

// compileGrepaiIgnoreContent compiles one .grepaiignore into two matchers:
// - full: uses original patterns (with negations) for the actual decision
// - any: uses all patterns converted to positive for detecting if the file has an opinion
// Also returns whether the file contains any negation patterns.
func compileGrepaiIgnoreContent(content []byte) (grepaiMatcher, bool) {
	lines := strings.Split(string(content), "\n")
	fullLines := make([]string, 0, len(lines))
	anyLines := make([]string, 0, len(lines))
	hasNegations := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		fullLines = append(fullLines, trimmed)

		if strings.HasPrefix(trimmed, "!") {
			hasNegations = true
			// Strip the ! to make it a positive match for detection
			anyLines = append(anyLines, strings.TrimPrefix(trimmed, "!"))
		} else {
			anyLines = append(anyLines, trimmed)
		}
	}

	return grepaiMatcher{
		full: ignore.CompileIgnoreLines(fullLines...),
		any:  ignore.CompileIgnoreLines(anyLines...),
	}, hasNegations
}

// AddToGitignore appends a pattern to .gitignore if not already present
func AddToGitignore(projectRoot string, pattern string) error {
	gitignorePath := filepath.Join(projectRoot, ".gitignore")

	// Check if pattern already exists
	if exists, err := patternExists(gitignorePath, pattern); err != nil {
		return err
	} else if exists {
		return nil
	}

	// Append pattern
	f, err := os.OpenFile(gitignorePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	// Add newline before if file doesn't end with one
	info, err := f.Stat()
	if err != nil {
		return err
	}

	if info.Size() > 0 {
		// Check if file ends with newline
		content, err := os.ReadFile(gitignorePath)
		if err != nil {
			return err
		}
		if len(content) > 0 && content[len(content)-1] != '\n' {
			if _, err := f.WriteString("\n"); err != nil {
				return err
			}
		}
	}

	if _, err := f.WriteString(pattern + "\n"); err != nil {
		return err
	}

	return nil
}

func patternExists(gitignorePath string, pattern string) (bool, error) {
	f, err := os.Open(gitignorePath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == pattern {
			return true, nil
		}
	}

	return false, scanner.Err()
}
