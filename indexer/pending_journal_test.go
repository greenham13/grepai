package indexer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func journalRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".grepai"), 0755); err != nil {
		t.Fatal(err)
	}
	return root
}

// The crash view: what a new process reads from the file.
func savedPending(root string) []string { return loadPendingJournal(root).list() }

// An accepted batch is on disk when admit returns, written once however
// many paths it holds. Nothing has processed any of them.
func TestAdmitSavesWholeBatchBeforeReturning(t *testing.T) {
	root := journalRoot(t)
	j := loadPendingJournal(root)
	writes := 0
	appendFile := j.appendFile
	j.appendFile = func(path string, data []byte) error { writes++; return appendFile(path, data) }
	var paths []string
	for i := 0; i < 150; i++ {
		paths = append(paths, fmt.Sprintf("pkg/f%03d.go", i))
	}
	if err := j.admit(paths); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); !reflect.DeepEqual(got, paths) {
		t.Fatalf("saved %d of %d admitted paths", len(got), len(paths))
	}
	if writes != 1 {
		t.Fatalf("batch took %d writes, want 1", writes)
	}
	// A repeat of known paths needs no write.
	if err := j.admit(paths[:10]); err != nil || writes != 1 {
		t.Fatalf("re-admission wrote again: writes=%d err=%v", writes, err)
	}
}

// The F-875 ordering: the path is admitted again while the writer is still
// on the earlier event. The earlier completion, and the save after it, must
// leave the path journaled; the later completion clears it.
func TestOlderCompletionDoesNotClearNewerAdmission(t *testing.T) {
	root := journalRoot(t)
	j := loadPendingJournal(root)
	if err := j.admit([]string{"a.go"}); err != nil {
		t.Fatal(err)
	}
	older, err := j.begin("a.go")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.admit([]string{"a.go"}); err != nil { // edited again mid-index
		t.Fatal(err)
	}
	j.resolve("a.go", older)
	if err := j.commit(j.resolved()); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); len(got) != 1 || j.unresolved() != 1 {
		t.Fatalf("newer event cleared by older completion: saved=%v unresolved=%d", got, j.unresolved())
	}
	newer, err := j.begin("a.go")
	if err != nil || newer == older {
		t.Fatalf("begin = %v, %v; want a new generation", newer, err)
	}
	j.resolve("a.go", newer)
	if err := j.commit(j.resolved()); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); len(got) != 0 {
		t.Fatalf("completed path stayed journaled: %v", got)
	}
}

// A writer that starts a path again withdraws an unsaved resolution, so a
// failed second attempt is not committed on the strength of the first.
func TestBeginWithdrawsUnsavedResolution(t *testing.T) {
	root := journalRoot(t)
	j := loadPendingJournal(root)
	first, err := j.begin("a.go")
	if err != nil {
		t.Fatal(err)
	}
	j.resolve("a.go", first)
	if _, err := j.begin("a.go"); err != nil {
		t.Fatal(err)
	}
	if err := j.commit(j.resolved()); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); len(got) != 1 {
		t.Fatalf("path in progress was cleared: %v", got)
	}
}

// A failed append is reported, the paths are not held as journaled, and the
// next admission rewrites the file so nothing is glued to the torn line.
func TestFailedAppendIsReportedAndRepaired(t *testing.T) {
	root := journalRoot(t)
	j := loadPendingJournal(root)
	if err := j.admit([]string{"kept.go"}); err != nil {
		t.Fatal(err)
	}
	appendFile := j.appendFile
	diskFull := errors.New("disk full")
	j.appendFile = func(path string, data []byte) error {
		if err := appendFile(path, data[:len(data)/2]); err != nil { // torn write
			t.Fatal(err)
		}
		return diskFull
	}
	if err := j.admit([]string{"lost.go"}); !errors.Is(err, diskFull) {
		t.Fatalf("admit error = %v, want the write failure", err)
	}
	if got := j.list(); !reflect.DeepEqual(got, []string{"kept.go"}) {
		t.Fatalf("failed path counted as journaled: %v", got)
	}
	j.appendFile = appendFile
	if err := j.admit([]string{"lost.go", "next.go"}); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); !reflect.DeepEqual(got, []string{"kept.go", "lost.go", "next.go"}) {
		t.Fatalf("after retry saved = %v", got)
	}
}

// A crash mid-append leaves a torn last line. The paths before it load, and
// the first new admission is still readable afterwards.
func TestTornJournalFromCrashDoesNotCorruptNextEntry(t *testing.T) {
	root := journalRoot(t)
	if err := os.WriteFile(pendingJournalPath(root), []byte("\"a.go\"\n\"b.g"), 0644); err != nil {
		t.Fatal(err)
	}
	j := loadPendingJournal(root)
	if got := j.list(); !reflect.DeepEqual(got, []string{"a.go"}) {
		t.Fatalf("loaded = %v", got)
	}
	if err := j.admit([]string{"c.go"}); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); !reflect.DeepEqual(got, []string{"a.go", "c.go"}) {
		t.Fatalf("saved = %v", got)
	}
}

// The rules now exclude a journaled path: the writer has nothing to apply,
// and the entry must not stay pending forever.
func TestDismissClearsEntryAtNextCommit(t *testing.T) {
	root := journalRoot(t)
	j := loadPendingJournal(root)
	if err := j.admit([]string{"gone.go"}); err != nil {
		t.Fatal(err)
	}
	j.dismiss("gone.go")
	if err := j.commit(j.resolved()); err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); len(got) != 0 {
		t.Fatalf("dismissed path stayed journaled: %v", got)
	}
}

// The repair path replaces the whole file by rename. The rename is durable
// only once the folder is synced; a failed sync must fail the admission and
// leave the repair pending, so the next admission rewrites and syncs again.
func TestRepairRewriteSyncsFolderAndFailsAdmissionWhenItCannot(t *testing.T) {
	root := journalRoot(t)
	if err := os.WriteFile(pendingJournalPath(root), []byte("\"a.go\"\n\"b.g"), 0644); err != nil {
		t.Fatal(err)
	}
	j := loadPendingJournal(root)
	syncs := 0
	ioErr := errors.New("io error")
	failing := true
	j.syncDir = func(dir string) error {
		syncs++
		if dir != filepath.Dir(pendingJournalPath(root)) {
			t.Fatalf("synced %s", dir)
		}
		if failing {
			return ioErr
		}
		return nil
	}
	if err := j.admit([]string{"c.go"}); !errors.Is(err, ioErr) {
		t.Fatalf("admit error = %v, want the folder sync failure", err)
	}
	if syncs != 1 {
		t.Fatalf("replaced journal file was synced %d time(s), want 1", syncs)
	}
	if got := j.list(); !reflect.DeepEqual(got, []string{"a.go"}) {
		t.Fatalf("path counted as journaled without a durable write: %v", got)
	}
	failing = false
	appended := false
	appendFile := j.appendFile
	j.appendFile = func(path string, data []byte) error { appended = true; return appendFile(path, data) }
	if err := j.admit([]string{"c.go"}); err != nil {
		t.Fatal(err)
	}
	if syncs != 2 || appended {
		t.Fatalf("retry did not rewrite and sync again: syncs=%d appended=%v", syncs, appended)
	}
	if got := savedPending(root); !reflect.DeepEqual(got, []string{"a.go", "c.go"}) {
		t.Fatalf("saved = %v", got)
	}
}

// The race a loose "snapshot, then journal" read loses: the folder event
// reads the snapshot while the file is still being indexed (absent there),
// then the writer records, resolves and saves before the journal is read.
// The capture holds the snapshot lock across both reads, so that completion
// can only land after the file was admitted again, and cannot clear it.
func TestRemovedFolderCaptureIsAtomicWithWriterCompletion(t *testing.T) {
	root := gitProject(t, map[string]string{".gitignore": ".grepai/\n", "pkg/a.go": "package pkg\nfunc A() {}\n"})
	idx := buildProject(t, root, newMockStore())
	rel := filepath.Join("pkg", "a.go")
	writeProjectFile(t, root, rel, "package pkg\nfunc A() { println(1) }\n")
	if err := idx.JournalPending(rel); err != nil {
		t.Fatal(err)
	}
	token, err := idx.BeginPending(rel)
	if err != nil {
		t.Fatal(err)
	}
	file, err := idx.scanner.ScanFile(rel)
	if err != nil || file == nil {
		t.Fatalf("scan: %v %v", file, err)
	}
	idx.snapshot.remove(rel) // what IndexFile does before it embeds

	writerDone := make(chan error, 1)
	idx.pending.beforeCapture = func() {
		if idx.snapshot.mu.TryLock() {
			idx.snapshot.mu.Unlock()
			t.Error("snapshot lock is not held between the snapshot read and the journal read")
		}
		go func() { // the writer finishes exactly now
			idx.snapshot.record(*file, 1)
			idx.ResolvePending(rel, token)
			writerDone <- idx.PersistScanSnapshot(context.Background(), true)
		}()
	}
	if err := idx.JournalAccepted(nil, []string{"pkg"}); err != nil {
		t.Fatal(err)
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	if got := savedPending(root); !reflect.DeepEqual(got, []string{rel}) {
		t.Fatalf("file under the removed folder was cleared by the older completion: %v", got)
	}
	if idx.pending.unresolved() != 1 {
		t.Fatalf("unresolved = %d, want 1", idx.pending.unresolved())
	}
}
