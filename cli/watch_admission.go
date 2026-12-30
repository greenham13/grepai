package cli

import (
	"fmt"
	"log"

	"github.com/yoanbernabeu/grepai/indexer"
	"github.com/yoanbernabeu/grepai/watcher"
)

// liveEventAdmission is the watcher's admission hook for one project: every
// accepted file change is journaled, and synced, before it waits for the
// project's writer. A restart then replays exactly the journaled paths.
//
// The journal holds file paths only, and a replay decides index or remove by
// looking at the path, so create, modify, delete, rename and atomic
// replacement all journal the same way. A removed folder journals the files
// known under it (indexed or already journaled; read from memory, nothing is
// listed), never the folder itself. Rule-file and new-folder events are not journaled: a restart
// records the unobserved window and re-applies changed rules on its own.
//
// A failed write is disclosed as a coverage gap and the event still reaches
// the writer, which journals it again. If the gap cannot be saved either, the
// error is returned and the watcher stops.
func liveEventAdmission(idx *indexer.Indexer) func([]watcher.FileEvent) error {
	return func(events []watcher.FileEvent) error {
		files := make([]string, 0, len(events))
		var removedDirs []string
		for _, event := range events {
			switch event.Type {
			case watcher.EventRules, watcher.EventDirUnobserved:
			case watcher.EventDirRemoved:
				removedDirs = append(removedDirs, event.Path)
			default:
				files = append(files, event.Path)
			}
		}
		if len(files) == 0 && len(removedDirs) == 0 {
			return nil
		}
		err := idx.JournalAccepted(files, removedDirs)
		if err == nil {
			return nil
		}
		log.Printf("Warning: %v", err)
		if !idx.Coverage().Built {
			// An unbuilt project keeps no record to disclose in.
			return err
		}
		if gapErr := idx.AddCoverageGap(indexer.GapUnobservedWindow, "a live change could not be journaled: "+err.Error()); gapErr != nil {
			return fmt.Errorf("%w; and the gap could not be recorded: %v", err, gapErr)
		}
		return nil
	}
}
