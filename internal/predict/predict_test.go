package predict

import (
	"testing"
	"time"

	"logsim/internal/logio"
	"logsim/internal/workload"
)

func baseSpec(mode logio.Mode) Spec {
	return Spec{
		Profile:        workload.Presets()["chatty"],
		LoggerMode:     mode,
		FullPolicy:     logio.PolicyBlock,
		QueueCapacity:  4096,
		FlushThreshold: 64 * 1024,
		MaxBatchWait:   200 * time.Millisecond,
		PipeCapacity:   16 * 1024,
		Duration:       12 * time.Second,
		Warmup:         2 * time.Second,
		Phases: []DiskPhase{
			{Start: 0, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 200 * 1024 * 1024},
			{Start: 4 * time.Second, Latency: 8 * time.Millisecond, BandwidthBytesPerSec: 2 * 1024 * 1024},
		},
	}
}

func TestSyncWorseThanAsyncUnderThrottle(t *testing.T) {
	sync := baseSpec(logio.ModeSync)
	async := baseSpec(logio.ModeAsync)
	rs := Run(sync)
	ra := Run(async)
	if rs.P99US <= ra.P99US {
		t.Fatalf("expected sync p99 (%d) > async p99 (%d) under throttle", rs.P99US, ra.P99US)
	}
	if rs.LogFraction < 0.5 {
		t.Fatalf("sync should spend most time in logging, got %.2f", rs.LogFraction)
	}
}

func TestDropPolicyNeverBlocksButLosesLines(t *testing.T) {
	spec := baseSpec(logio.ModeAsync)
	spec.FullPolicy = logio.PolicyDrop
	r := Run(spec)
	if r.DroppedTotal == 0 {
		t.Fatalf("drop policy under throttle should drop lines")
	}
	if _, ok := r.BlockedReasons["queue_wait"]; ok && r.BlockedReasons["queue_wait"] > 0.01 {
		t.Fatalf("drop policy must not block on the queue: %+v", r.BlockedReasons)
	}
}

func TestCollectorDownBlocksPipeWriters(t *testing.T) {
	spec := baseSpec(logio.ModeStdout)
	spec.CollectorDownAt = 4 * time.Second
	r := Run(spec)
	if r.BlockedReasons["pipe_wait"] < 0.5 {
		t.Fatalf("expected pipe_wait to dominate after collector dies, got %+v", r.BlockedReasons)
	}
}

func TestCrashLossRespectsQueueCapacity(t *testing.T) {
	spec := baseSpec(logio.ModeAsync)
	spec.KillAt = 4 * time.Second
	r := Run(spec)
	// documented upper bound: full queue + one flush batch + one in-flight
	// line per worker
	maxBatch := int64(spec.FlushThreshold / spec.Profile.LogSize)
	bound := int64(spec.QueueCapacity) + maxBatch + int64(spec.Profile.Concurrency)
	if r.CrashLossMax > bound {
		t.Fatalf("crash loss max %d exceeds bound %d", r.CrashLossMax, bound)
	}
	if r.CrashLossMin < 0 {
		t.Fatal("negative crash loss")
	}
}

func TestDeterministicRuns(t *testing.T) {
	spec := baseSpec(logio.ModeLocked)
	a := Run(spec)
	b := Run(spec)
	if a.P99US != b.P99US || a.Requests != b.Requests {
		t.Fatal("predictor is not deterministic")
	}
}
