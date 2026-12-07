package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/indexer"
)

// --rescan and --rescan-project are the only way a watcher builds or rescans
// a project. A start without them never walks a tree.
var (
	watchRescan         bool
	watchRescanProjects []string
)

// rescanArgs repeats the explicit rescan request for a background child.
func rescanArgs() []string {
	var args []string
	if watchRescan {
		args = append(args, "--rescan")
	}
	for _, name := range watchRescanProjects {
		args = append(args, "--rescan-project", name)
	}
	return args
}

// workspaceRebuildSelector says which workspace projects the user asked to
// build. --rescan-project names them; --rescan alone means all.
func workspaceRebuildSelector(ws *config.Workspace) (func(name string) bool, error) {
	if len(watchRescanProjects) == 0 {
		all := watchRescan
		return func(string) bool { return all }, nil
	}
	known := make(map[string]bool, len(ws.Projects))
	for _, project := range ws.Projects {
		known[project.Name] = true
	}
	named := make(map[string]bool, len(watchRescanProjects))
	for _, name := range watchRescanProjects {
		if !known[name] {
			return nil, fmt.Errorf("--rescan-project %q: no such project in workspace %s", name, ws.Name)
		}
		named[name] = true
	}
	return func(name string) bool { return named[name] }, nil
}

// projectDormantError reports a project the watcher leaves alone: it was
// never built (or its saved state cannot support live indexing), and only an
// explicit rescan may change that.
type projectDormantError struct {
	project  config.ProjectEntry
	coverage indexer.Coverage
	reason   string
}

func (e *projectDormantError) Error() string {
	return fmt.Sprintf("%s; run 'grepai watch --rescan' to build it", e.reason)
}

// unwatchedProjectCoverage is the record of a project whose runtime could
// not be set up: whatever was saved, nothing watches it in this run.
func unwatchedProjectCoverage(root string, cause error) indexer.Coverage {
	c, err := indexer.ReadCoverage(root)
	if err != nil || !c.Built {
		return indexer.Coverage{Version: 1, State: indexer.CoverageUnbuilt, StoreMembership: "unverified", Gaps: []indexer.CoverageGap{}}
	}
	if !c.HasGap(indexer.GapNoLiveWatch) {
		c.Gaps = append(append([]indexer.CoverageGap{}, c.Gaps...), indexer.CoverageGap{Kind: indexer.GapNoLiveWatch, Detail: cause.Error(), Since: time.Now().UTC().Truncate(time.Second)})
	}
	c.State = indexer.CoverageUnavailable
	return c
}

// projectCoverage is one project's record in aggregate and CLI output.
type projectCoverage struct {
	Project string `json:"project"`
	Root    string `json:"root"`
	indexer.Coverage
}

// workspaceCoverageFile is the one file a UI reads for a whole workspace.
type workspaceCoverageFile struct {
	Version   int               `json:"version"`
	Workspace string            `json:"workspace"`
	PID       int               `json:"pid"`
	UpdatedAt time.Time         `json:"updated_at"`
	Counts    map[string]int    `json:"counts"`
	Projects  []projectCoverage `json:"projects"`
}

func coverageCounts(projects []projectCoverage) map[string]int {
	counts := map[string]int{
		string(indexer.CoverageUnbuilt): 0, string(indexer.CoverageComplete): 0,
		string(indexer.CoverageStale): 0, string(indexer.CoverageUnavailable): 0,
	}
	for _, project := range projects {
		counts[string(project.State)]++
	}
	return counts
}

// workspaceCoverageWriter keeps the aggregate file equal to the records the
// watcher holds in memory. It writes only when the content changed.
type workspaceCoverageWriter struct {
	mu        sync.Mutex
	path      string
	workspace string
	runtimes  map[string]*workspaceProjectRuntime
	dormant   []*projectDormantError
	attached  bool
	last      []byte
	// announced is the state last logged per project; nil until announce.
	// Pumpkin keeps its coverage view from these lines.
	announced map[string]indexer.CoverageState
	counts    string
}

// countsText is the counts in the order Pumpkin parses them.
func countsText(counts map[string]int) string {
	return fmt.Sprintf("%d not built, %d stale, %d unavailable, %d complete",
		counts[string(indexer.CoverageUnbuilt)], counts[string(indexer.CoverageStale)],
		counts[string(indexer.CoverageUnavailable)], counts[string(indexer.CoverageComplete)])
}

// announce logs the agreed startup line and one coverage line per project,
// complete ones included, so a reader can tell when every project is known.
// refresh then logs each later state change (a build finishing, a live gap).
func (w *workspaceCoverageWriter) announce(projects []projectCoverage, replays int) {
	counts := countsText(coverageCounts(projects))
	log.Printf("startup: no scan; %d project(s) replay saved changes, %s", replays, counts)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.counts = counts
	w.announced = make(map[string]indexer.CoverageState, len(projects))
	for _, project := range projects {
		log.Printf("[%s] coverage: %s", project.Project, project.Summary())
		w.announced[project.Project] = project.State
	}
}

// newWorkspaceCoverageWriter returns a writer that does nothing until attach
// hands it the projects: hooks that refresh it are installed while projects
// are still being initialized.
func newWorkspaceCoverageWriter(logDir, workspace string) *workspaceCoverageWriter {
	return &workspaceCoverageWriter{path: daemon.GetWorkspaceCoverageFile(logDir, workspace), workspace: workspace}
}

// attach supplies the initialized projects and writes the first aggregate.
func (w *workspaceCoverageWriter) attach(runtimes map[string]*workspaceProjectRuntime, dormant []*projectDormantError) []projectCoverage {
	w.mu.Lock()
	w.runtimes, w.dormant, w.attached = runtimes, dormant, true
	projects := w.projects()
	w.mu.Unlock()
	w.refresh()
	return projects
}

// projects needs w.mu.
func (w *workspaceCoverageWriter) projects() []projectCoverage {
	projects := make([]projectCoverage, 0, len(w.runtimes)+len(w.dormant))
	for _, runtime := range w.runtimes {
		projects = append(projects, projectCoverage{Project: runtime.project.Name, Root: runtime.project.Path, Coverage: runtime.idx.Coverage()})
	}
	for _, dormant := range w.dormant {
		projects = append(projects, projectCoverage{Project: dormant.project.Name, Root: dormant.project.Path, Coverage: dormant.coverage})
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].Project < projects[j].Project })
	return projects
}

// refresh rewrites the file when any record changed. A failed write is
// logged and retried by the next refresh: the per-project records stay the
// source of truth.
func (w *workspaceCoverageWriter) refresh() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.attached {
		return
	}
	projects := w.projects()
	if w.announced != nil {
		for _, project := range projects {
			if w.announced[project.Project] != project.State {
				log.Printf("[%s] coverage: %s", project.Project, project.Summary())
				w.announced[project.Project] = project.State
			}
		}
		if counts := countsText(coverageCounts(projects)); counts != w.counts {
			log.Printf("coverage changed: %s", counts)
			w.counts = counts
		}
	}
	body, err := json.Marshal(projects)
	if err != nil {
		log.Printf("Warning: cannot encode workspace coverage: %v", err)
		return
	}
	if w.last != nil && bytes.Equal(body, w.last) {
		return
	}
	file := workspaceCoverageFile{Version: 1, Workspace: w.workspace, PID: os.Getpid(), UpdatedAt: time.Now().UTC().Truncate(time.Second), Counts: coverageCounts(projects), Projects: projects}
	raw, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		log.Printf("Warning: cannot encode workspace coverage: %v", err)
		return
	}
	if err := writeFileAtomic(w.path, append(raw, '\n')); err != nil {
		log.Printf("Warning: cannot write workspace coverage %s: %v", w.path, err)
		return
	}
	w.last = body
}

func writeFileAtomic(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// workspaceCoverageReport is what `workspace status --coverage-json` and
// `search --coverage` print for a workspace. Known is false when no watcher
// has written the aggregate: that is "unknown", never an empty success.
type workspaceCoverageReport struct {
	Version   int               `json:"version"`
	Workspace string            `json:"workspace"`
	Known     bool              `json:"known"`
	Watcher   string            `json:"watcher"`
	PID       int               `json:"pid"`
	UpdatedAt string            `json:"updated_at"`
	Counts    map[string]int    `json:"counts"`
	Projects  []projectCoverage `json:"projects"`
}

// withoutWatcher states what a stopped watcher means for one record: nothing
// observes the project, so it cannot be reported complete.
func withoutWatcher(c indexer.Coverage, since time.Time) indexer.Coverage {
	if c.State != indexer.CoverageComplete {
		return c
	}
	c.Gaps = append(append([]indexer.CoverageGap{}, c.Gaps...), indexer.CoverageGap{Kind: indexer.GapUnobservedWindow, Detail: "watcher not running", Since: since})
	c.State = indexer.CoverageStale
	return c
}

// readWorkspaceCoverage reads the one aggregate file and checks whether the
// watcher that wrote it still runs. It reads no project folder.
func readWorkspaceCoverage(logDir, workspace string) workspaceCoverageReport {
	report := workspaceCoverageReport{Version: 1, Workspace: workspace, Watcher: "unknown"}
	raw, err := os.ReadFile(daemon.GetWorkspaceCoverageFile(logDir, workspace))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("Warning: cannot read workspace coverage: %v", err)
		}
		return report
	}
	var file workspaceCoverageFile
	if err := json.Unmarshal(raw, &file); err != nil || file.Version != 1 || file.Workspace != workspace {
		log.Printf("Warning: workspace coverage file for %s is not usable (%v)", workspace, err)
		return report
	}
	report.Known, report.PID, report.UpdatedAt = true, file.PID, file.UpdatedAt.Format(time.RFC3339)
	report.Projects = file.Projects
	if report.Projects == nil {
		report.Projects = []projectCoverage{}
	}
	if file.PID > 0 && daemon.IsProcessRunning(file.PID) {
		report.Watcher = "running"
	} else {
		report.Watcher = "not-running"
		for i := range report.Projects {
			report.Projects[i].Coverage = withoutWatcher(report.Projects[i].Coverage, file.UpdatedAt)
		}
	}
	report.Counts = coverageCounts(report.Projects)
	return report
}

// restrictTo keeps the named projects only. A name the aggregate does not
// hold is reported as unbuilt: no watcher knows it.
func (r workspaceCoverageReport) restrictTo(names []string, roots map[string]string) workspaceCoverageReport {
	if !r.Known {
		return r
	}
	byName := make(map[string]projectCoverage, len(r.Projects))
	for _, project := range r.Projects {
		byName[project.Project] = project
	}
	kept := make([]projectCoverage, 0, len(names))
	seen := map[string]bool{}
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		project, ok := byName[name]
		if !ok {
			project = projectCoverage{Project: name, Root: roots[name], Coverage: indexer.Coverage{Version: 1, State: indexer.CoverageUnbuilt, StoreMembership: "unverified", Gaps: []indexer.CoverageGap{}}}
		}
		kept = append(kept, project)
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].Project < kept[j].Project })
	r.Projects = kept
	return r
}
