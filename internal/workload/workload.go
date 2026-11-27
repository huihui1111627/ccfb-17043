// Package workload runs the simulated business service: a fixed-size worker
// pool handling requests, each request doing a bit of business work and
// emitting several log lines through the configured logger.
package workload

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"logsim/internal/logio"
	"logsim/internal/threadstate"
)

type Profile struct {
	Name         string        `json:"name"`
	Concurrency  int           `json:"concurrency"`
	LogsPerReq   int           `json:"logs_per_req"`
	LogSize      int           `json:"log_size"` // bytes including trailing newline
	BusinessWork time.Duration `json:"business_work"`
	ThinkTime    time.Duration `json:"think_time"` // delay between requests per worker
}

// Preset profiles requested by the scenario: chatty, quiet, large lines,
// high concurrency.
func Presets() map[string]Profile {
	return map[string]Profile{
		"chatty":          {Name: "chatty", Concurrency: 32, LogsPerReq: 12, LogSize: 256, BusinessWork: 2 * time.Millisecond, ThinkTime: 0},
		"quiet":           {Name: "quiet", Concurrency: 32, LogsPerReq: 1, LogSize: 128, BusinessWork: 2 * time.Millisecond, ThinkTime: 0},
		"fatline":         {Name: "fatline", Concurrency: 32, LogsPerReq: 2, LogSize: 4096, BusinessWork: 2 * time.Millisecond, ThinkTime: 0},
		"highconcurrency": {Name: "highconcurrency", Concurrency: 128, LogsPerReq: 4, LogSize: 256, BusinessWork: 2 * time.Millisecond, ThinkTime: 0},
	}
}

type RequestResult struct {
	StartElapsed time.Duration `json:"start_elapsed"`
	TotalLatency time.Duration `json:"total_latency"`
	LogTime      time.Duration `json:"log_time"`
	BusinessTime time.Duration `json:"business_time"`
	Lines        int           `json:"lines"`
	Dropped      int           `json:"dropped"`
	LockWait     time.Duration `json:"lock_wait"`
	DiskQueue    time.Duration `json:"disk_queue"`
	DiskSvc      time.Duration `json:"disk_svc"`
	RealIO       time.Duration `json:"real_io"`
	QueueWait    time.Duration `json:"queue_wait"`
	PipeWait     time.Duration `json:"pipe_wait"`
	ReqSeq       uint64        `json:"req_seq"`
}

type Workload struct {
	profile  Profile
	logger   logio.Logger
	registry *threadstate.Registry
	reqSeq   atomic.Uint64
	lineSeq  atomic.Uint64

	mu   sync.Mutex
	reqs []RequestResult
}

func New(p Profile, lg logio.Logger, reg *threadstate.Registry) *Workload {
	return &Workload{profile: p, logger: lg, registry: reg}
}

func (w *Workload) buildLine(reqSeq uint64, lineIdx int) []byte {
	header := []byte("INFO req=" + itoaPad(int(reqSeq), 8) + " line=" + itoaPad(lineIdx, 4) + " ")
	buf := bytes.NewBuffer(make([]byte, 0, w.profile.LogSize))
	buf.Write(header)
	for buf.Len() < w.profile.LogSize-1 {
		buf.WriteByte('x')
	}
	buf.WriteByte('\n')
	return buf.Bytes()
}

func (w *Workload) Run(ctx context.Context, start time.Time, deadline time.Time) []RequestResult {
	var wg sync.WaitGroup
	for i := 0; i < w.profile.Concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			st := threadstate.NewState(workerName(id))
			w.registry.Register(st)
			for ctx.Err() == nil && time.Now().Before(deadline) {
				w.handleOne(st, start)
				if w.profile.ThinkTime > 0 {
					select {
					case <-ctx.Done():
						return
					case <-time.After(w.profile.ThinkTime):
					}
				}
			}
		}(i)
	}
	wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reqs
}

func (w *Workload) handleOne(st *threadstate.State, start time.Time) {
	reqStart := time.Now()
	seq := w.reqSeq.Add(1)
	res := RequestResult{StartElapsed: reqStart.Sub(start), ReqSeq: seq}

	half := w.profile.BusinessWork / 2
	b0 := time.Now()
	time.Sleep(half)
	res.BusinessTime += time.Since(b0)

	for i := 0; i < w.profile.LogsPerReq; i++ {
		lineSeq := w.lineSeq.Add(1)
		line := w.buildLine(seq, i)
		_ = lineSeq
		cs := w.logger.Log(line, st)
		res.Lines++
		if cs.Dropped {
			res.Dropped++
		}
		res.LogTime += cs.Elapsed
		res.LockWait += cs.LockWait
		res.DiskQueue += cs.DiskQueue
		res.DiskSvc += cs.DiskSvc
		res.RealIO += cs.RealIO
		res.QueueWait += cs.QueueWait
		res.PipeWait += cs.PipeWait
	}

	b1 := time.Now()
	time.Sleep(half)
	res.BusinessTime += time.Since(b1)

	res.TotalLatency = time.Since(reqStart)
	w.mu.Lock()
	w.reqs = append(w.reqs, res)
	w.mu.Unlock()
}

func workerName(id int) string { return "worker-" + itoaPad(id, 3) }

func itoaPad(n, width int) string {
	var b [20]byte
	pos := len(b)
	if n == 0 {
		pos--
		b[pos] = '0'
	}
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	for len(b)-pos < width {
		pos--
		b[pos] = '0'
	}
	return string(b[pos:])
}
