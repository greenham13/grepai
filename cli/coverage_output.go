package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/yoanbernabeu/grepai/config"
	"github.com/yoanbernabeu/grepai/daemon"
	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/internal/fileutil"
)

var (
	statusCoverageJSON          bool
	workspaceStatusCoverageJSON bool
	workspaceStatusLogDir       string
	searchCoverage              bool
	searchLogDir                string
)

func init() {
	statusCmd.Flags().BoolVar(&statusCoverageJSON, "coverage-json", false, "Print only the project's index coverage record as JSON")
	workspaceStatusCmd.Flags().BoolVar(&workspaceStatusCoverageJSON, "coverage-json", false, "Print the workspace's index coverage as JSON (requires a workspace name)")
	workspaceStatusCmd.Flags().StringVar(&workspaceStatusLogDir, "log-dir", "", "Log directory of the workspace watcher (default: OS-specific)")
	searchCmd.Flags().BoolVar(&searchCoverage, "coverage", false, "With --json: wrap results as {results, coverage} with the index coverage of the searched scope")
	searchCmd.Flags().StringVar(&searchLogDir, "log-dir", "", "Log directory of the workspace watcher, for --coverage (default: OS-specific)")
}

func coverageLogDir(flag string) (string, error) {
	if flag != "" {
		return flag, nil
	}
	return daemon.GetDefaultLogDir()
}

// searchCoverageJSON is the "coverage" member of `search --json --coverage`:
// the coverage of the scope that was asked for, also when nothing matched.
type searchCoverageJSON struct {
	Scope     string            `json:"scope"`
	Workspace string            `json:"workspace"`
	Known     bool              `json:"known"`
	Watcher   string            `json:"watcher"`
	Counts    map[string]int    `json:"counts"`
	Projects  []projectCoverage `json:"projects"`
}

// projectCoverageNow reads one project's record and applies what a stopped
// watcher means: nothing observes the project, so it is not complete.
func projectCoverageNow(projectRoot string) (indexer.Coverage, string, error) {
	c, err := indexer.ReadCoverage(projectRoot)
	if err != nil {
		return indexer.Coverage{}, "unknown", err
	}
	live, err := fileutil.LiveWatchActive(projectRoot)
	if err != nil {
		return indexer.Coverage{}, "unknown", err
	}
	if live {
		return c, "running", nil
	}
	return withoutWatcher(c, c.BuiltAt), "not-running", nil
}

func projectSearchCoverage(projectRoot string) searchCoverageJSON {
	c, watcherState, err := projectCoverageNow(projectRoot)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Warning: coverage record unreadable: %v\n", err)
		return searchCoverageJSON{Scope: "project", Watcher: "unknown"}
	}
	projects := []projectCoverage{{Root: projectRoot, Coverage: c}}
	return searchCoverageJSON{Scope: "project", Known: true, Watcher: watcherState, Counts: coverageCounts(projects), Projects: projects}
}

// workspaceSearchCoverage covers the searched scope from the one aggregate
// file: the named projects, or the whole workspace with the entries of the
// projects that own a result. It reads no project folder.
func workspaceSearchCoverage(ws *config.Workspace, named []string, resultPaths []string) (searchCoverageJSON, error) {
	logDir, err := coverageLogDir(searchLogDir)
	if err != nil {
		return searchCoverageJSON{}, err
	}
	report := readWorkspaceCoverage(logDir, ws.Name)
	out := searchCoverageJSON{Scope: "workspace", Workspace: ws.Name, Known: report.Known, Watcher: report.Watcher}
	if !report.Known {
		return out, nil
	}
	roots := make(map[string]string, len(ws.Projects))
	for _, project := range ws.Projects {
		roots[project.Name] = project.Path
	}
	if len(named) > 0 {
		out.Projects = report.restrictTo(named, roots).Projects
		out.Counts = coverageCounts(out.Projects)
		return out, nil
	}
	var owners []string
	prefix := ws.Name + "/"
	for _, path := range resultPaths {
		if rest, ok := strings.CutPrefix(path, prefix); ok {
			if name, _, ok := strings.Cut(rest, "/"); ok {
				owners = append(owners, name)
			}
		}
	}
	out.Counts = report.Counts
	out.Projects = report.restrictTo(owners, roots).Projects
	return out, nil
}

// wrapSearchCoverage turns the plain results array into the envelope.
func wrapSearchCoverage(resultsJSON string, coverage searchCoverageJSON) (string, error) {
	raw, err := json.MarshalIndent(struct {
		Results  json.RawMessage    `json:"results"`
		Coverage searchCoverageJSON `json:"coverage"`
	}{json.RawMessage(resultsJSON), coverage}, "", "  ")
	if err != nil {
		return "", err
	}
	return string(raw) + "\n", nil
}

// renderCoverageSummary is the coverage block of `status --no-ui`.
func renderCoverageSummary(c indexer.Coverage) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "Coverage: %s\n", c.State)
	if c.Built {
		fmt.Fprintf(&sb, "Coverage built at: %s\n", c.BuiltAt.UTC().Format(time.RFC3339))
	} else {
		sb.WriteString("Coverage built at: never\n")
	}
	fmt.Fprintf(&sb, "Coverage pending changes: %d\n", c.Pending)
	fmt.Fprintf(&sb, "Coverage store membership: %s\n", c.StoreMembership)
	for _, gap := range c.Gaps {
		fmt.Fprintf(&sb, "Coverage gap: %s since %s: %s\n", gap.Kind, gap.Since.UTC().Format(time.RFC3339), gap.Detail)
	}
	return sb.String()
}

func printJSON(value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	return nil
}

// printWorkspaceCoverage is `workspace status <name> --coverage-json`.
func printWorkspaceCoverage(workspace string) error {
	logDir, err := coverageLogDir(workspaceStatusLogDir)
	if err != nil {
		return err
	}
	return printJSON(readWorkspaceCoverage(logDir, workspace))
}
