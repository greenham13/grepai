package indexer

// GitScanState is the completed-scan receipt older builds stored in the scan
// snapshot. It is only decoded: a file that carries one belongs to a project
// that was scanned once, which the coverage record takes over. Nothing probes
// git any more; `git status` stats every tracked file, which is a scan.
type GitScanState struct {
	HEAD         string
	StatusHash   string
	IndexModTime int64
	IndexSize    int64
	Clean        bool
	Scope        string
	NonGit       bool
}

// SetReconciliationScope binds the coverage record to the caller's scan
// configuration. Set it before starting the event writer.
func (idx *Indexer) SetReconciliationScope(scope string) { idx.reconcileScope = scope }
