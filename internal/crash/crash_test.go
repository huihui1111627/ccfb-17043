package crash

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"logsim/internal/logio"
	"logsim/internal/workload"
)

// TestCrashRunWithRelativeWorkDir guards against the regression where the
// child process (running with cmd.Dir = WorkDir) received a relative
// --log-file and failed to open it. Requires the built logsim binary; set
// LOGSIM_BIN to its path, otherwise the test is skipped.
func TestCrashRunWithRelativeWorkDir(t *testing.T) {
	bin := os.Getenv("LOGSIM_BIN")
	if bin == "" {
		t.Skip("set LOGSIM_BIN to the built logsim binary to run fork tests")
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("LOGSIM_BIN %s not found: %v", bin, err)
	}
	base := t.TempDir()
	// a deliberately relative work dir reproduces the original failure mode
	cwd, _ := os.Getwd()
	rel, err := filepath.Rel(cwd, filepath.Join(base, "crashrel"))
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(filepath.Join(base, "crashrel"))

	prof := workload.Presets()["quiet"]
	prof.Concurrency = 4
	prof.LogsPerReq = 2
	res, err := Run(Config{
		Binary: bin, Profile: prof, Mode: logio.ModeAsync,
		Policy: logio.PolicyBlock, QueueCapacity: 64, FlushBytes: 8192,
		KillAt: 1500 * time.Millisecond, WorkDir: rel,
	})
	if err != nil {
		t.Fatalf("crash run failed: %v", err)
	}
	if res.Attempted == 0 {
		t.Fatal("child attempted no log lines; relative work dir likely broke log file path")
	}
	if res.ExitSignal == "exit status 1" {
		t.Fatalf("child exited with error: %+v", res)
	}
}
