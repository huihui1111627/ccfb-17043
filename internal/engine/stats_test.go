package engine

import (
	"testing"
	"time"

	"logsim/internal/workload"
)

func TestBucketRequestsKeepsZeroWindowsAcrossStall(t *testing.T) {
	start := time.Now()
	// Requests only exist in the first second; the run lasts 3 seconds. A hard
	// stall after t=1s must still produce continuous zero-count windows.
	reqs := []workload.RequestResult{
		{StartElapsed: 100 * time.Millisecond, TotalLatency: 2 * time.Millisecond},
		{StartElapsed: 300 * time.Millisecond, TotalLatency: 2 * time.Millisecond},
		{StartElapsed: 900 * time.Millisecond, TotalLatency: 2 * time.Millisecond},
	}
	warmup := time.Duration(0)
	runDuration := 3 * time.Second
	buckets := bucketRequests(reqs, start, warmup, runDuration)

	if len(buckets) != 30 { // 3s / 100ms
		t.Fatalf("expected 30 continuous windows, got %d", len(buckets))
	}
	var zeroCount int
	for _, b := range buckets {
		if b.ElapsedMS >= 1000 && b.Count != 0 {
			t.Fatalf("window at %dms should be empty, got count %d", b.ElapsedMS, b.Count)
		}
		if b.Count == 0 {
			zeroCount++
		}
	}
	if zeroCount < 18 { // all windows from t=1.2s through 3s are empty
		t.Fatalf("expected at least 18 zero windows during the stall, got %d", zeroCount)
	}
	// timeline must be gap-free and ascending in 100ms steps
	for i := 1; i < len(buckets); i++ {
		if buckets[i].ElapsedMS != buckets[i-1].ElapsedMS+100 {
			t.Fatalf("gap in timeline at index %d", i)
		}
	}
}

func TestBucketRequestsRespectsWarmup(t *testing.T) {
	start := time.Now()
	reqs := []workload.RequestResult{
		{StartElapsed: 500 * time.Millisecond, TotalLatency: time.Millisecond},
		{StartElapsed: 1500 * time.Millisecond, TotalLatency: time.Millisecond},
	}
	buckets := bucketRequests(reqs, start, time.Second, 2*time.Second)
	if len(buckets) != 10 {
		t.Fatalf("expected 10 windows from 1s to 2s, got %d", len(buckets))
	}
	if buckets[0].ElapsedMS != 1000 {
		t.Fatalf("first window should start at warmup 1000ms, got %d", buckets[0].ElapsedMS)
	}
}
