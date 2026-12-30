package cli

import (
	"context"
	"os"
	"os/exec"
	"testing"
)

// Execute the actual Cobra status command in another process: it cannot
// observe the watcher's in-memory journal or coverage.
func TestAdmissionExternalStatusProcess(t *testing.T) {
	if os.Getenv("GREPAI_TEST_EXTERNAL_STATUS") != "1" {
		return
	}
	rootCmd.SetArgs(append([]string{"status"}, os.Getenv("GREPAI_TEST_STATUS_FLAG")))
	if err := Execute(); err != nil {
		t.Fatal(err)
	}
}

func externalAdmissionStatus(t *testing.T, root, flag string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), admissionTestDeadline)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAdmissionExternalStatusProcess$")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GREPAI_TEST_EXTERNAL_STATUS=1", "GREPAI_TEST_STATUS_FLAG="+flag)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("external status: %v\n%s", err, out)
	}
	return string(out)
}
