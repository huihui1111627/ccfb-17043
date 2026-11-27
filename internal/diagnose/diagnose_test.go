package diagnose

import (
	"testing"

	"logsim/internal/engine"
)

func reqBucket(elapsedMS int64, p95, p99 int64) engine.RequestBucket {
	return engine.RequestBucket{ElapsedMS: elapsedMS, P95US: p95, P99US: p99, Count: 100}
}

func stackSample(elapsedMS int64, kind string, count int) engine.StackSample {
	return engine.StackSample{
		ElapsedMS: elapsedMS, Total: count,
		Signatures: []engine.StackSignature{{Kind: kind, Count: count, TopFrame: "x", Signature: "x|" + kind}},
	}
}

func TestNoSpikeMeansNoLoggingVerdict(t *testing.T) {
	reqs := []engine.RequestBucket{
		reqBucket(0, 1000, 1100), reqBucket(100, 1000, 1100), reqBucket(200, 1000, 1100),
	}
	v := Diagnose(reqs, nil)
	if v.CausedByLogging {
		t.Fatal("flat latency must not be blamed on logging")
	}
}

func TestPipeFullDiagnosis(t *testing.T) {
	reqs := []engine.RequestBucket{
		reqBucket(0, 1000, 1100), reqBucket(100, 1000, 1100),
		reqBucket(200, 1000, 5000), reqBucket(300, 1000, 8000),
	}
	stacks := []engine.StackSample{
		stackSample(200, "pipe_or_file_write", 30),
		stackSample(200, "sleeping", 2),
		stackSample(300, "pipe_or_file_write", 28),
	}
	v := Diagnose(reqs, stacks)
	if !v.CausedByLogging || v.RootCause != "stdout pipe full: collector stalled or died" {
		t.Fatalf("wrong verdict: %+v", v)
	}
}

func TestMutexConvoyDiagnosis(t *testing.T) {
	reqs := []engine.RequestBucket{
		reqBucket(0, 1000, 1100), reqBucket(100, 1000, 1100),
		reqBucket(200, 1000, 6000),
	}
	stacks := []engine.StackSample{
		stackSample(200, "mutex_lock_wait", 25),
		stackSample(200, "disk_write", 5),
	}
	v := Diagnose(reqs, stacks)
	if !v.CausedByLogging || v.RootCause != "global logger lock convoy: flush blocked on slow disk" {
		t.Fatalf("wrong verdict: %+v", v)
	}
}

func TestQueueBackpressureDiagnosis(t *testing.T) {
	reqs := []engine.RequestBucket{
		reqBucket(0, 1000, 1100), reqBucket(100, 1000, 1100),
		reqBucket(200, 1000, 6000),
	}
	stacks := []engine.StackSample{stackSample(200, "channel_send_blocked", 20)}
	v := Diagnose(reqs, stacks)
	if !v.CausedByLogging || v.RootCause != "async log queue saturated: producer backpressure" {
		t.Fatalf("wrong verdict: %+v", v)
	}
}

func TestThroughputCliffWithLowP99StillDiagnosed(t *testing.T) {
	// Full-pipe stall: baseline windows complete ~1000 requests; after the
	// collector dies, completions collapse and stay at zero across consecutive
	// windows while windowed p99 stays low because nothing completes. The
	// sustained zero region must still surface a pipe-full diagnosis.
	reqs := []engine.RequestBucket{
		{ElapsedMS: 0, P95US: 2000, P99US: 2600, Count: 1000},
		{ElapsedMS: 100, P95US: 2000, P99US: 2600, Count: 1000},
		{ElapsedMS: 200, P95US: 2000, P99US: 2600, Count: 40},
		{ElapsedMS: 300, P95US: 0, P99US: 0, Count: 0},
		{ElapsedMS: 400, P95US: 0, P99US: 0, Count: 0},
		{ElapsedMS: 500, P95US: 0, P99US: 0, Count: 0},
	}
	stacks := []engine.StackSample{
		stackSample(200, "pipe_or_file_write", 30),
		stackSample(300, "pipe_or_file_write", 32),
		stackSample(400, "pipe_or_file_write", 32),
		stackSample(500, "pipe_or_file_write", 32),
	}
	v := Diagnose(reqs, stacks)
	if !v.CausedByLogging || v.RootCause != "stdout pipe full: collector stalled or died" {
		t.Fatalf("throughput cliff not diagnosed as pipe full: %+v", v)
	}
}

func TestSingleLowWindowOnHealthySyncIsNotACliff(t *testing.T) {
	// Long-cycle synchronous service: completion counts oscillate naturally
	// between 1 and 32 across 100ms windows. Isolated low windows must not be
	// mistaken for a throughput cliff; no logging verdict should be raised.
	reqs := []engine.RequestBucket{
		{ElapsedMS: 0, P95US: 200000, P99US: 260000, Count: 28},
		{ElapsedMS: 100, P95US: 200000, P99US: 260000, Count: 6},
		{ElapsedMS: 200, P95US: 200000, P99US: 260000, Count: 26},
		{ElapsedMS: 300, P95US: 200000, P99US: 260000, Count: 1},
		{ElapsedMS: 400, P95US: 200000, P99US: 260000, Count: 31},
		{ElapsedMS: 500, P95US: 200000, P99US: 260000, Count: 30},
		{ElapsedMS: 600, P95US: 200000, P99US: 260000, Count: 2},
		{ElapsedMS: 700, P95US: 200000, P99US: 260000, Count: 30},
		{ElapsedMS: 800, P95US: 200000, P99US: 260000, Count: 32},
	}
	v := Diagnose(reqs, nil)
	if v.CausedByLogging {
		t.Fatalf("healthy sync jitter wrongly diagnosed as logging fault: %+v", v)
	}
}
