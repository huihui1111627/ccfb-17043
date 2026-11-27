// Package engine wires the disk, logger/collector and business workload into
// one run and samples everything on a fixed tick: request-latency buckets,
// disk snapshots, log-buffer occupancy, thread-state distribution and raw
// goroutine stack profiles for black-box diagnosis.
package engine

import (
	"context"
	"os"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"time"

	"logsim/internal/disk"
	"logsim/internal/logio"
	"logsim/internal/threadstate"
	"logsim/internal/workload"
)

type Scenario struct {
	Name           string                    `json:"name"`
	Profile        workload.Profile          `json:"profile"`
	Disk           disk.Config               `json:"disk"`
	LoggerMode     logio.Mode                `json:"logger_mode"`
	FullPolicy     logio.FullPolicy          `json:"full_policy"`
	QueueCapacity  int                       `json:"queue_capacity"`
	FlushThreshold int                       `json:"flush_threshold"`
	MaxBatchWait   time.Duration             `json:"max_batch_wait"`
	CollectorSched []logio.CollectorSchedule `json:"collector_schedule,omitempty"`
	SlowBytesSec   int64                     `json:"slow_bytes_sec,omitempty"`
	Duration       time.Duration             `json:"duration"`
	Warmup         time.Duration             `json:"warmup"`
	OutDir         string                    `json:"out_dir"`
}

type RequestBucket struct {
	ElapsedMS       int64 `json:"elapsed_ms"`
	Count           int64 `json:"count"`
	P50US           int64 `json:"p50_us"`
	P95US           int64 `json:"p95_us"`
	P99US           int64 `json:"p99_us"`
	MeanLogUS       int64 `json:"mean_log_us"`
	MeanLockWaitUS  int64 `json:"mean_lock_wait_us"`
	MeanDiskQueueUS int64 `json:"mean_disk_queue_us"`
	MeanDiskSvcUS   int64 `json:"mean_disk_svc_us"`
	MeanQueueWaitUS int64 `json:"mean_queue_wait_us"`
	MeanPipeWaitUS  int64 `json:"mean_pipe_wait_us"`
}

type StateBucket struct {
	ElapsedMS int64            `json:"elapsed_ms"`
	Reasons   map[string]int64 `json:"reasons"`
	Total     int64            `json:"total"`
}

type OccupancyBucket struct {
	ElapsedMS  int64 `json:"elapsed_ms"`
	UsedBytes  int64 `json:"used_bytes"`
	CapBytes   int64 `json:"cap_bytes"`
	QueueDepth int64 `json:"queue_depth"`
}

type StackSignature struct {
	Signature string `json:"signature"`
	TopFrame  string `json:"top_frame"`
	Kind      string `json:"kind"`
	Count     int    `json:"count"`
}

type StackSample struct {
	ElapsedMS  int64            `json:"elapsed_ms"`
	Signatures []StackSignature `json:"signatures"`
	Total      int              `json:"total"`
}

type LossCounters struct {
	Accepted   int64 `json:"accepted"`
	Dropped    int64 `json:"dropped"`
	Durable    int64 `json:"durable"`
	Resident   int64 `json:"resident"` // accepted - durable at stop
	Collector  int64 `json:"collector_durable"`
	TotalLines int64 `json:"total_lines_attempted"`
}

type Result struct {
	Scenario      Scenario                 `json:"scenario"`
	Requests      []workload.RequestResult `json:"-"`
	RequestSeries []RequestBucket          `json:"request_series"`
	DiskSeries    []disk.Snapshot          `json:"disk_series"`
	StateSeries   []StateBucket            `json:"state_series"`
	Occupancy     []OccupancyBucket        `json:"occupancy_series"`
	StackSeries   []StackSample            `json:"stack_series"`
	Loss          LossCounters             `json:"loss"`
	Aggregate     Aggregate                `json:"aggregate"`
}

type Aggregate struct {
	Requests      int64   `json:"requests"`
	P50US         int64   `json:"p50_us"`
	P95US         int64   `json:"p95_us"`
	P99US         int64   `json:"p99_us"`
	MaxUS         int64   `json:"max_us"`
	MeanTotalUS   int64   `json:"mean_total_us"`
	MeanLogUS     int64   `json:"mean_log_us"`
	LogFraction   float64 `json:"log_fraction"`
	MeanLockUS    int64   `json:"mean_lock_us"`
	MeanDiskQUS   int64   `json:"mean_disk_queue_us"`
	MeanDiskSvcUS int64   `json:"mean_disk_svc_us"`
	MeanPipeUS    int64   `json:"mean_pipe_us"`
	MeanQueueUS   int64   `json:"mean_queue_us"`
	ThroughputRPS float64 `json:"throughput_rps"`
}

const sampleTick = 100 * time.Millisecond

// Run executes one full scenario. All real writes land in OutDir.
func Run(sc Scenario) (*Result, error) {
	if err := os.MkdirAll(sc.OutDir, 0o755); err != nil {
		return nil, err
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), sc.Duration+5*time.Second)
	defer cancel()

	d, err := disk.Open(disk.Config{
		BackingFile: sc.OutDir + "/disk.img",
		Phases:      sc.Disk.Phases,
		Stutter:     sc.Disk.Stutter,
	})
	if err != nil {
		return nil, err
	}

	registry := &threadstate.Registry{}
	var lg logio.Logger
	var collector *logio.Collector
	var readPipe *os.File
	var writePipe *os.File

	switch sc.LoggerMode {
	case logio.ModeSync:
		lg = logio.NewSyncLogger(d)
	case logio.ModeLocked:
		lg = logio.NewLockedLogger(d, sc.FlushThreshold, sc.MaxBatchWait)
	case logio.ModeAsync:
		lg = logio.NewAsyncLogger(logio.Config{
			Mode:           logio.ModeAsync,
			FullPolicy:     sc.FullPolicy,
			QueueCapacity:  sc.QueueCapacity,
			FlushThreshold: sc.FlushThreshold,
			MaxBatchWait:   sc.MaxBatchWait,
			Disk:           d,
		})
		registry.Register(lg.(*logio.AsyncLogger).WorkerState())
	case logio.ModeStdout:
		r, w, perr := os.Pipe()
		if perr != nil {
			return nil, perr
		}
		readPipe, writePipe = r, w
		lg = logio.NewStdoutLogger(w)
		collector, err = logio.NewCollector(logio.CollectorConfig{
			ReadPipe:     r,
			OutputFile:   sc.OutDir + "/collected.log",
			SlowBytesSec: sc.SlowBytesSec,
			Schedule:     sc.CollectorSched,
		})
		if err != nil {
			return nil, err
		}
		go collector.Run(start)
	}

	wl := workload.New(sc.Profile, lg, registry)

	// sampler
	res := &Result{Scenario: sc}
	samplerStop := make(chan struct{})
	var samplerWG sync.WaitGroup
	samplerWG.Add(1)
	go func() {
		defer samplerWG.Done()
		t := time.NewTicker(sampleTick)
		defer t.Stop()
		for {
			select {
			case <-samplerStop:
				return
			case now := <-t.C:
				el := now.Sub(start)
				if el < sc.Warmup {
					continue
				}
				res.DiskSeries = append(res.DiskSeries, d.Snapshot())
				used, capB := lg.Occupancy()
				res.Occupancy = append(res.Occupancy, OccupancyBucket{
					ElapsedMS: el.Milliseconds(), UsedBytes: used, CapBytes: capB,
					QueueDepth: d.Snapshot().QueueLength,
				})
				samples := registry.Snapshot()
				rm := map[string]int64{}
				for _, s := range samples {
					reason := s.Reason
					if reason == threadstate.ReasonRunning {
						reason = "running"
					}
					if reason == "" {
						reason = "running"
					}
					rm[reason]++
				}
				res.StateSeries = append(res.StateSeries, StateBucket{
					ElapsedMS: el.Milliseconds(), Reasons: rm, Total: int64(len(samples)),
				})
				res.StackSeries = append(res.StackSeries, captureStacks(el))
			}
		}
	}()

	// Hard stop at Duration: a worker blocked in an uninterruptible pipe write
	// (collector dead) cannot observe ctx, so the workload loop also checks
	// the deadline between requests. Workers already inside a write are
	// released by the watchdog closing the pipe write end.
	deadline := start.Add(sc.Duration)
	var forceCloseOnce sync.Once
	watchdogDone := make(chan struct{})
	go func() {
		kick := time.NewTimer(sc.Duration + 2*time.Second)
		defer kick.Stop()
		select {
		case <-kick.C:
			// equivalent to the container being torn down: closing the write
			// end makes every blocked Write return immediately with an error
			forceCloseOnce.Do(func() {
				if writePipe != nil {
					_ = writePipe.Close()
				}
			})
		case <-watchdogDone:
		}
	}()

	runDone := make(chan struct{})
	var reqs []workload.RequestResult
	go func() {
		reqs = wl.Run(ctx, start, deadline)
		close(runDone)
	}()
	select {
	case <-runDone:
	case <-time.After(sc.Duration + 3*time.Second):
		forceCloseOnce.Do(func() {
			if writePipe != nil {
				_ = writePipe.Close()
			}
		})
		<-runDone
	}
	close(watchdogDone)
	cancel()
	close(samplerStop)
	samplerWG.Wait()

	// Unblock any goroutine still parked on a full pipe (graceful path: let
	// the collector drain first; the force-close path already released them).
	if collector != nil {
		collector.SetState(logio.CollectorNormal)
	}
	// graceful shutdown — note a crash experiment never reaches this.
	_ = lg.Close(2 * time.Second)
	if collector != nil {
		collector.Stop()
		if readPipe != nil {
			_ = readPipe.Close()
		}
	}
	d.Close()

	res.Requests = reqs
	res.RequestSeries = bucketRequests(reqs, start, sc.Warmup, sc.Duration)
	res.Aggregate = aggregate(reqs, sc.Duration-sc.Warmup)
	acc, dropped, durable := lg.Counts()
	res.Loss = LossCounters{
		Accepted:   acc,
		Dropped:    dropped,
		Durable:    durable,
		Resident:   acc - durable,
		Collector:  collectorLines(collector),
		TotalLines: acc + dropped,
	}
	return res, nil
}

func collectorLines(c *logio.Collector) int64 {
	if c == nil {
		return 0
	}
	return c.LinesDurable()
}

// captureStacks takes a goroutine profile and groups goroutines by a
// normalized signature of their top application-relevant frames.
func captureStacks(el time.Duration) StackSample {
	var buf strings.Builder
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 2)
	text := buf.String()
	sigs := map[string]*StackSignature{}
	total := 0
	for _, block := range strings.Split(text, "\n\n") {
		block = strings.TrimSpace(block)
		if block == "" || strings.HasPrefix(block, "goroutine profile:") {
			continue
		}
		lines := strings.Split(block, "\n")
		if len(lines) < 2 {
			continue
		}
		total++
		stateLine := lines[0] // e.g. "goroutine 22 [chan send]:"
		frames := lines[1:]
		top := firstAppFrame(frames)
		kind := classifyStack(stateLine, frames)
		key := top + "|" + kind
		if s, ok := sigs[key]; ok {
			s.Count++
		} else {
			sigs[key] = &StackSignature{Signature: key, TopFrame: top, Kind: kind, Count: 1}
		}
	}
	out := make([]StackSignature, 0, len(sigs))
	for _, s := range sigs {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Count > out[j].Count })
	if len(out) > 12 {
		out = out[:12]
	}
	return StackSample{ElapsedMS: el.Milliseconds(), Signatures: out, Total: total}
}

func firstAppFrame(frames []string) string {
	for _, f := range frames {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		// strip the argument list
		if i := strings.Index(f, "("); i >= 0 {
			f = f[:i]
		}
		if strings.HasPrefix(f, "runtime.") || strings.HasPrefix(f, "internal/") {
			continue
		}
		return f
	}
	if len(frames) > 0 {
		f := strings.TrimSpace(frames[0])
		if i := strings.Index(f, "("); i >= 0 {
			f = f[:i]
		}
		return f
	}
	return "unknown"
}

// classifyStack maps a raw goroutine stack to one of the black-box block
// categories. This uses only symbols visible in the profile, not simulator
// internals. The goroutine state line (e.g. "[chan send]", "[select]") is the
// single most reliable signal and is checked first.
func classifyStack(stateLine string, frames []string) string {
	joined := strings.Join(frames, "\n")
	hasDisk := strings.Contains(joined, "logsim/internal/disk")
	hasLockedLogger := strings.Contains(joined, "logsim/internal/logio.(*LockedLogger)")
	hasAsyncLogger := strings.Contains(joined, "logsim/internal/logio.(*AsyncLogger)")
	hasStdoutLogger := strings.Contains(joined, "logsim/internal/logio.(*StdoutLogger)")

	// State-line driven classification (exact runtime wait reason).
	switch {
	case strings.Contains(stateLine, "[chan send]") && hasAsyncLogger:
		return "channel_send_blocked"
	case strings.Contains(stateLine, "[semacquire]") && hasLockedLogger:
		return "mutex_lock_wait"
	case strings.Contains(stateLine, "[sync.Mutex]") && hasLockedLogger:
		return "mutex_lock_wait"
	}

	switch {
	case strings.Contains(joined, "os.(*File).Write") && strings.Contains(joined, "internal/poll"):
		if hasStdoutLogger || strings.Contains(joined, "logsim/internal/crash") {
			return "pipe_or_file_write"
		}
		if hasDisk {
			return "disk_write"
		}
		return "pipe_or_file_write"
	case hasLockedLogger && (strings.Contains(joined, "sync.(*Mutex).Lock") || strings.Contains(joined, "semacquire")):
		return "mutex_lock_wait"
	case hasAsyncLogger && (strings.Contains(joined, "chan send") || strings.Contains(joined, "chansend")):
		return "channel_send_blocked"
	case hasDisk:
		return "disk_write"
	case strings.Contains(joined, "chan send") && strings.Contains(joined, "logsim/internal/logio"):
		return "channel_send_blocked"
	case strings.Contains(joined, "time.Sleep"):
		return "sleeping"
	default:
		return "runnable_or_other"
	}
}
