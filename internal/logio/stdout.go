package logio

import (
	"os"
	"sync/atomic"
	"time"

	"logsim/internal/threadstate"
)

// StdoutLogger writes lines to the write end of an os.Pipe. A real collector
// holds the read end. When the collector stops reading, the kernel pipe fills
// (Darwin/Linux pipe capacity is typically 16KiB) and Write blocks the
// business goroutine — the exact container-stdout stall from the incident.
type StdoutLogger struct {
	f        *os.File
	accepted atomic.Int64
	dropped  atomic.Int64
	durable  durableCounter
}

func NewStdoutLogger(f *os.File) *StdoutLogger { return &StdoutLogger{f: f} }

func (l *StdoutLogger) Mode() Mode { return ModeStdout }

func (l *StdoutLogger) Log(line []byte, st *threadstate.State) CallStats {
	start := time.Now()
	if st != nil {
		st.Set(threadstate.ReasonPipeWait)
	}
	n, err := l.f.Write(line) // one syscall; blocks when the pipe is full
	if st != nil {
		st.Set(threadstate.ReasonRunning)
	}
	cs := CallStats{Elapsed: time.Since(start), Accepted: err == nil}
	if err == nil {
		l.accepted.Add(1)
	}
	// Pipe wait *is* the whole write time here.
	cs.PipeWait = cs.Elapsed
	_ = n
	return cs
}

func (l *StdoutLogger) Close(timeout time.Duration) error { return l.f.Close() }

// Capacity is the kernel pipe capacity; measured on this platform in init().
func (l *StdoutLogger) Occupancy() (int64, int64) {
	return 0, PipeCapacity()
}

func (l *StdoutLogger) Counts() (int64, int64, int64) {
	return l.accepted.Load(), l.dropped.Load(), l.durable.get()
}
