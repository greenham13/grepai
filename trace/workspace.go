package trace

import (
	"context"
	"fmt"

	"github.com/yoanbernabeu/grepai/config"
)

// LoadWorkspaceSymbolStores returns symbol stores for workspace projects.
// If projectName is non-empty, only that project's store is returned.
//
// The stores are lazy: each reads its index on first use, and a load error
// is returned by that call. Callers that visit the stores in turn release
// each one with ReleaseSymbolStore before the next, so a workspace query
// holds one project's index at a time instead of every project's at once.
func LoadWorkspaceSymbolStores(ctx context.Context, workspaceName, projectName string) ([]SymbolStore, error) {
	wsCfg, err := config.LoadWorkspaceConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load workspace config: %w", err)
	}
	if wsCfg == nil {
		return nil, fmt.Errorf("no workspaces configured; create one with: grepai workspace create <name>")
	}

	ws, err := wsCfg.GetWorkspace(workspaceName)
	if err != nil {
		return nil, err
	}

	var projects []config.ProjectEntry
	if projectName != "" {
		found := false
		for _, p := range ws.Projects {
			if p.Name == projectName {
				projects = []config.ProjectEntry{p}
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("project %q not found in workspace %q", projectName, workspaceName)
		}
	} else {
		projects = ws.Projects
	}

	stores := make([]SymbolStore, 0, len(projects))
	for _, p := range projects {
		stores = append(stores, NewLazyGOBSymbolStore(config.GetSymbolIndexPath(p.Path), false))
	}
	return stores, nil
}

// ReleaseSymbolStore drops the in-memory index of a lazy store with nothing
// to persist. Other stores are left alone.
func ReleaseSymbolStore(store SymbolStore) {
	if gob, ok := store.(*GOBSymbolStore); ok {
		gob.ReleaseIfIdle(0)
	}
}

// CloseSymbolStores closes all symbol stores in the slice.
func CloseSymbolStores(stores []SymbolStore) {
	for _, s := range stores {
		s.Close()
	}
}
