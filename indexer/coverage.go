package indexer

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/yoanbernabeu/grepai/config"
)

// CoverageState says how far the saved index can be trusted. A watcher start
// never scans to improve it; only an explicit build does.
type CoverageState string

const (
	// CoverageUnbuilt: no explicit build has completed. The project is dormant.
	CoverageUnbuilt CoverageState = "unbuilt"
	// CoverageComplete: built, and watched without a break since that build.
	CoverageComplete CoverageState = "complete"
	// CoverageStale: built and searchable, with the listed known gaps.
	CoverageStale CoverageState = "stale"
	// CoverageUnavailable: built, but live changes cannot reach the index.
	CoverageUnavailable CoverageState = "unavailable"
)

// GapKind names one reason the index may differ from the files on disk.
type GapKind string

const (
	// GapUnobservedWindow: no watcher ran for some time after Since. Linux has
	// no change journal, so edits made then are unknown without a scan.
	GapUnobservedWindow      GapKind = "unobserved-window"
	GapScopeChanged          GapKind = "scope-changed"
	GapIgnoreRulesChanged    GapKind = "ignore-rules-changed"
	GapIgnoreManifestMissing GapKind = "ignore-manifest-missing"
	GapNoLiveWatch           GapKind = "no-live-watch"
	GapWatchDirsIncomplete   GapKind = "watch-dirs-incomplete"
	// GapNewDirContentsUnknown: a directory appeared while watching. It is
	// watched from then on, but what it already held was not listed.
	GapNewDirContentsUnknown GapKind = "new-directory-contents-unknown"
	// GapRemovedDirUnverified: a watched directory was removed or moved out,
	// and some indexed path under it could not be proven gone (it exists
	// again, or checking it failed). Those entries are kept.
	GapRemovedDirUnverified  GapKind = "removed-directory-unverified"
	GapSymbolIndexUnreadable GapKind = "symbol-index-unreadable"
	GapAuxIndexMissing       GapKind = "aux-index-missing"
	GapBuildIncomplete       GapKind = "build-incomplete"
)

// CoverageGap is one known gap. There is at most one per kind: a repeat of
// the same kind keeps the first Since and does not rewrite the record.
type CoverageGap struct {
	Kind   GapKind   `json:"kind"`
	Detail string    `json:"detail,omitempty"`
	Since  time.Time `json:"since"`
}

// Coverage is the durable record in .grepai/coverage.json.
type Coverage struct {
	Version int           `json:"version"`
	State   CoverageState `json:"state"`
	Built   bool          `json:"built"`
	BuiltAt time.Time     `json:"built_at"`
	Scope   string        `json:"scope,omitempty"`
	// Pending counts journaled changes whose index update has not been
	// applied (accepted and waiting for the writer, a failed embed, or
	// entries a crash left behind).
	Pending int `json:"pending"`
	// StoreMembership is always "unverified": no backend offers a generation
	// receipt, and listing the store to compare is a scan.
	StoreMembership string        `json:"store_membership"`
	Gaps            []CoverageGap `json:"gaps"`
}

const coverageVersion = 1

// HasGap reports whether the record holds a gap of this kind.
func (c Coverage) HasGap(kind GapKind) bool {
	for _, gap := range c.Gaps {
		if gap.Kind == kind {
			return true
		}
	}
	return false
}

// Summary is the one-line form used in logs and status output.
func (c Coverage) Summary() string {
	if len(c.Gaps) == 0 && c.Pending == 0 {
		return string(c.State)
	}
	parts := make([]string, 0, len(c.Gaps)+1)
	for _, gap := range c.Gaps {
		if gap.Detail == "" {
			parts = append(parts, string(gap.Kind))
		} else {
			parts = append(parts, string(gap.Kind)+": "+gap.Detail)
		}
	}
	if c.Pending > 0 {
		parts = append(parts, fmt.Sprintf("%d saved change(s) not yet indexed", c.Pending))
	}
	return fmt.Sprintf("%s (%s)", c.State, strings.Join(parts, "; "))
}

func coverageState(built bool, gaps []CoverageGap, pending int) CoverageState {
	if !built {
		return CoverageUnbuilt
	}
	for _, gap := range gaps {
		if gap.Kind == GapNoLiveWatch || gap.Kind == GapIgnoreManifestMissing {
			return CoverageUnavailable
		}
	}
	if len(gaps) > 0 || pending > 0 {
		return CoverageStale
	}
	return CoverageComplete
}

// CoveragePath is where a project's coverage record lives.
func CoveragePath(root string) string {
	return filepath.Join(config.GetConfigDir(root), "coverage.json")
}

// ReadCoverage reads a project's saved record without loading its index. A
// missing record is an unbuilt project, unless a build by an older grepai
// left its receipt in the scan snapshot: that project is built, and stale.
func ReadCoverage(root string) (result Coverage, resultErr error) {
	// External readers know only what is durable. Entries remain pending
	// until store/snapshot commit, even when applied in the live writer.
	defer func() {
		if resultErr != nil {
			return
		}
		paths, err := readPendingPaths(root)
		if err != nil {
			result, resultErr = Coverage{}, err
			return
		}
		result.Pending = len(paths)
		result.State = coverageState(result.Built, result.Gaps, result.Pending)
	}()
	c, exists, err := readCoverageFile(root)
	if err != nil || exists {
		return c, err
	}
	legacy := loadScanSnapshot(root).legacy
	if !legacy.built {
		return c, nil
	}
	gaps := []CoverageGap{{Kind: GapUnobservedWindow, Detail: legacyBuildDetail, Since: legacy.modTime.UTC().Truncate(time.Second)}}
	return Coverage{
		Version: coverageVersion, State: coverageState(true, gaps, 0), Built: true,
		BuiltAt: legacy.modTime.UTC().Truncate(time.Second), Scope: legacy.scope,
		StoreMembership: "unverified", Gaps: gaps,
	}, nil
}

const legacyBuildDetail = "saved index from an older grepai; source coverage is unknown until an explicit rescan"

// readCoverageFile reads coverage.json only. exists is false when there is none.
func readCoverageFile(root string) (Coverage, bool, error) {
	raw, err := os.ReadFile(CoveragePath(root))
	if errors.Is(err, os.ErrNotExist) {
		return Coverage{Version: coverageVersion, State: CoverageUnbuilt, StoreMembership: "unverified", Gaps: []CoverageGap{}}, false, nil
	}
	if err != nil {
		return Coverage{}, false, err
	}
	var c Coverage
	if err := json.Unmarshal(raw, &c); err != nil {
		return Coverage{}, true, fmt.Errorf("decode %s: %w", CoveragePath(root), err)
	}
	if c.Version != coverageVersion {
		return Coverage{}, true, fmt.Errorf("%s has version %d, want %d", CoveragePath(root), c.Version, coverageVersion)
	}
	return c, true, nil
}

// coverageRecord is the in-memory owner of one project's record.
type coverageRecord struct {
	mu      sync.Mutex
	path    string
	built   bool
	builtAt time.Time
	scope   string
	gaps    []CoverageGap
	pending func() int
	// savedPending is the count last written, so a changed count is saved.
	savedPending int
	// loadErr keeps an unreadable record from being overwritten as "built".
	loadErr error
	// adoptedLegacy: an old snapshot receipt was just saved as this record.
	adoptedLegacy bool
}

// loadCoverageRecord reads the saved record. legacyBuilt carries a receipt
// written by a build before coverage.json existed: that project was scanned
// once, so it is built; the record is saved at once because the snapshot no
// longer keeps the receipt.
func loadCoverageRecord(root string, legacyBuilt bool, legacyScope string, legacyBuiltAt time.Time, pending func() int) *coverageRecord {
	r := &coverageRecord{path: CoveragePath(root), pending: pending}
	c, exists, err := readCoverageFile(root)
	if err != nil {
		// Never guess: an unreadable record claims nothing and stays on disk
		// for inspection until an explicit build replaces it.
		log.Printf("Coverage record unreadable; treating %s as not built: %v", root, err)
		r.loadErr = err
		return r
	}
	r.built, r.builtAt, r.scope, r.gaps, r.savedPending = c.Built, c.BuiltAt, c.Scope, c.Gaps, c.Pending
	if !exists && legacyBuilt {
		r.built, r.builtAt, r.scope = true, legacyBuiltAt, legacyScope
		r.gaps = []CoverageGap{{Kind: GapUnobservedWindow, Detail: legacyBuildDetail, Since: legacyBuiltAt.UTC().Truncate(time.Second)}}
		if err := r.save(); err != nil {
			log.Printf("Warning: could not save coverage record %s: %v", r.path, err)
		} else {
			r.adoptedLegacy = true
		}
	}
	return r
}

func (r *coverageRecord) snapshotLocked() Coverage {
	pending := 0
	if r.pending != nil {
		pending = r.pending()
	}
	gaps := append([]CoverageGap{}, r.gaps...)
	sort.SliceStable(gaps, func(i, j int) bool { return gaps[i].Kind < gaps[j].Kind })
	return Coverage{
		Version: coverageVersion, State: coverageState(r.built, gaps, pending),
		Built: r.built, BuiltAt: r.builtAt, Scope: r.scope, Pending: pending,
		StoreMembership: "unverified", Gaps: gaps,
	}
}

func (r *coverageRecord) get() Coverage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked()
}

func (r *coverageRecord) save() error {
	current := r.snapshotLocked()
	raw, err := json.MarshalIndent(current, "", "  ")
	if err != nil {
		return err
	}
	// Never create the config folder (or the root) just to save this.
	f, err := os.CreateTemp(filepath.Dir(r.path), ".coverage-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(append(raw, '\n')); err != nil {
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
	if err := os.Rename(f.Name(), r.path); err != nil {
		return err
	}
	r.savedPending = current.Pending
	return nil
}

// addGap records a gap once per kind. It reports whether the record changed;
// an unbuilt project has no coverage to qualify, so nothing is recorded.
func (r *coverageRecord) addGap(kind GapKind, detail string, since time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.built {
		return false, nil
	}
	for _, gap := range r.gaps {
		if gap.Kind == kind {
			return false, nil
		}
	}
	r.gaps = append(r.gaps, CoverageGap{Kind: kind, Detail: detail, Since: since.UTC().Truncate(time.Second)})
	return true, r.save()
}

func (r *coverageRecord) markBuilt(scope string, now time.Time, gaps []CoverageGap) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.built, r.builtAt, r.scope, r.gaps, r.loadErr = true, now.UTC().Truncate(time.Second), scope, gaps, nil
	return r.save()
}

// syncPending rewrites the record only when the pending count it reports has
// changed since the last write.
func (r *coverageRecord) syncPending() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.built || r.pending == nil || r.pending() == r.savedPending {
		return nil
	}
	return r.save()
}

// Coverage returns the project's current record.
func (idx *Indexer) Coverage() Coverage { return idx.coverage.get() }

// AddCoverageGap records one known gap; a kind already present is left as it
// is and nothing is written. Unbuilt projects record nothing.
func (idx *Indexer) AddCoverageGap(kind GapKind, detail string) error {
	changed, err := idx.coverage.addGap(kind, detail, time.Now())
	if err != nil {
		return fmt.Errorf("save coverage record: %w", err)
	}
	if changed {
		log.Printf("Coverage gap for %s: %s: %s", idx.root, kind, detail)
		// Let the watch owner publish the changed record.
		idx.snapshot.mu.Lock()
		hook := idx.snapshot.onMutation
		idx.snapshot.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	return nil
}

// RecordRestart states what a watcher start cannot know: the project was not
// watched for some time since its last build, and its scan settings may have
// changed. Neither triggers a scan. A repeat start writes nothing.
func (idx *Indexer) RecordRestart() error {
	c := idx.Coverage()
	if !c.Built {
		return nil
	}
	if err := idx.coverage.addGapAt(GapUnobservedWindow, "not watched for some time after this; files changed then are not indexed until they change again or an explicit rescan", c.BuiltAt); err != nil {
		return err
	}
	if scope := idx.reconciliationScope(); c.Scope != "" && scope != "" && c.Scope != scope {
		return idx.AddCoverageGap(GapScopeChanged, "index, embedding or trace settings changed since the last build")
	}
	return nil
}

func (r *coverageRecord) addGapAt(kind GapKind, detail string, since time.Time) error {
	if _, err := r.addGap(kind, detail, since); err != nil {
		return fmt.Errorf("save coverage record: %w", err)
	}
	return nil
}

// MarkBuilt records a completed explicit build: every earlier gap is gone.
// Files that could not be indexed stay disclosed.
func (idx *Indexer) MarkBuilt(filesFailed int) error {
	var gaps []CoverageGap
	now := time.Now()
	if filesFailed > 0 {
		gaps = append(gaps, CoverageGap{Kind: GapBuildIncomplete, Detail: fmt.Sprintf("%d file(s) could not be indexed", filesFailed), Since: now.UTC().Truncate(time.Second)})
	}
	if err := idx.coverage.markBuilt(idx.reconciliationScope(), now, gaps); err != nil {
		return fmt.Errorf("save coverage record: %w", err)
	}
	return nil
}

// RecordCoverageGap records a gap for a project whose index is not loaded
// (the watcher left it dormant). It returns the record as it now stands.
func RecordCoverageGap(root string, kind GapKind, detail string) (Coverage, error) {
	// The index is not loaded here, but an old receipt still makes the
	// project built; the record adopted from it is saved with the gap.
	legacy := loadScanSnapshot(root).legacy
	r := loadCoverageRecord(root, legacy.built, legacy.scope, legacy.modTime, loadPendingJournal(root).unresolved)
	if r.loadErr != nil {
		return r.get(), r.loadErr
	}
	if r.adoptedLegacy {
		if _, err := r.addGap(GapUnobservedWindow, legacyBuildDetail, legacy.modTime); err != nil {
			return r.get(), fmt.Errorf("save coverage record: %w", err)
		}
	}
	if _, err := r.addGap(kind, detail, time.Now()); err != nil {
		return r.get(), fmt.Errorf("save coverage record: %w", err)
	}
	return r.get(), nil
}
