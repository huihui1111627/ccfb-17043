package crash

import (
	"logsim/internal/disk"
	"logsim/internal/logio"
	"logsim/internal/threadstate"
)

func newRegistry() *threadstate.Registry { return &threadstate.Registry{} }

func openCrashDisk(path string) (*disk.Disk, error) {
	// path is the actual application log file; the simulated disk uses it as
	// its backing store so durable log lines are directly countable in it.
	return disk.Open(disk.Config{
		BackingFile: path,
		Phases:      []disk.Phase{{Latency: 2 * millisec, BandwidthBytesPerSec: 100 * 1024 * 1024}},
	})
}

func buildCrashLogger(args ServerArgs, d *disk.Disk) (logio.Logger, error) {
	switch args.Mode {
	case logio.ModeSync:
		return logio.NewSyncLogger(d), nil
	case logio.ModeLocked:
		return logio.NewLockedLogger(d, args.FlushBytes, 200*millisec), nil
	case logio.ModeAsync:
		return logio.NewAsyncLogger(logio.Config{
			Mode:           logio.ModeAsync,
			FullPolicy:     args.Policy,
			QueueCapacity:  args.QueueCapacity,
			FlushThreshold: args.FlushBytes,
			MaxBatchWait:   200 * millisec,
			Disk:           d,
		}), nil
	case logio.ModeStdout:
		// stdout mode crash test writes to the inherited stdout; the
		// orchestrator redirects it to a file when running this mode.
		return logio.NewStdoutLogger(stdoutFile()), nil
	}
	return logio.NewSyncLogger(d), nil
}
