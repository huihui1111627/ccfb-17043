package logio

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"logsim/internal/disk"
	"logsim/internal/threadstate"
)

// AsyncLogger hands lines to a bounded channel served by one background
// writer. On a full queue the caller either blocks (queue_wait, backpressure
// reaches the business) or the line is dropped (business stays fast but logs
// are lost). A crash loses everything still resident in the queue and the
// in-flight batch.
type AsyncLogger struct {
	ch             chan []byte
	policy         FullPolicy
	disk           *disk.Disk
	flushThreshold int
	maxBatchWait   time.Duration
	capacityBytes  int64

	queuedBytes atomic.Int64
	accepted    atomic.Int64
	dropped     atomic.Int64
	durable     durableCounter
	stop        chan struct{}
	wg          sync.WaitGroup
	workerState *threadstate.State
}

func NewAsyncLogger(cfg Config) *AsyncLogger {
	l := &AsyncLogger{
		ch:             make(chan []byte, cfg.QueueCapacity),
		policy:         cfg.FullPolicy,
		disk:           cfg.Disk,
		flushThreshold: cfg.FlushThreshold,
		maxBatchWait:   cfg.MaxBatchWait,
		capacityBytes:  int64(cfg.QueueCapacity) * int64(max(1, cfg.FlushThreshold/4)),
		workerState:    threadstate.NewState("log-worker"),
		stop:           make(chan struct{}),
	}
	l.wg.Add(1)
	go l.writeLoop()
	return l
}

func (l *AsyncLogger) WorkerState() *threadstate.State { return l.workerState }
func (l *AsyncLogger) Mode() Mode                      { return ModeAsync }

func (l *AsyncLogger) Log(line []byte, st *threadstate.State) CallStats {
	start := time.Now()
	cs := CallStats{Accepted: true}
	if l.policy == PolicyDrop {
		select {
		case l.ch <- line:
			l.queuedBytes.Add(int64(len(line)))
			l.accepted.Add(1)
		default:
			cs.Accepted = false
			cs.Dropped = true
			l.dropped.Add(1)
		}
		return cs
	}
	// block policy
	if st != nil {
		st.Set(threadstate.ReasonQueueWait)
	}
	l.ch <- line
	if st != nil {
		st.Set(threadstate.ReasonRunning)
	}
	l.queuedBytes.Add(int64(len(line)))
	l.accepted.Add(1)
	cs.QueueWait = time.Since(start)
	cs.Elapsed = time.Since(start)
	return cs
}

func (l *AsyncLogger) writeLoop() {
	defer l.wg.Done()
	var batch bytes.Buffer
	timer := time.NewTimer(l.maxBatchWait)
	defer timer.Stop()
	flush := func() {
		if batch.Len() == 0 {
			return
		}
		data := append([]byte(nil), batch.Bytes()...)
		r := l.disk.Write(data, l.workerState)
		l.workerState.Set(threadstate.ReasonRunning)
		l.queuedBytes.Add(-int64(len(data)))
		if r.Err == nil {
			l.durable.add(int64(bytes.Count(data, []byte{'\n'})))
		}
		batch.Reset()
	}
	for {
		select {
		case line := <-l.ch:
			if line == nil {
				flush()
				return
			}
			batch.Write(line)
			if batch.Len() >= l.flushThreshold {
				flush()
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(l.maxBatchWait)
			}
		case <-timer.C:
			flush()
			timer.Reset(l.maxBatchWait)
		case <-l.stop:
			flush()
			return
		}
	}
}

func (l *AsyncLogger) Close(timeout time.Duration) error {
	// Graceful close: signal end and drain the queue. A killed process skips
	// this entirely, which is exactly what the crash experiment exercises.
	close(l.stop)
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
	}
	return nil
}

func (l *AsyncLogger) Occupancy() (int64, int64) {
	return l.queuedBytes.Load(), l.capacityBytes
}

func (l *AsyncLogger) Counts() (int64, int64, int64) {
	return l.accepted.Load(), l.dropped.Load(), l.durable.get()
}
