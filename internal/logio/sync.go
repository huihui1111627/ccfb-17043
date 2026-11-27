package logio

import (
	"sync/atomic"
	"time"

	"logsim/internal/disk"
	"logsim/internal/threadstate"
)

// SyncLogger: each Log() is one device write on the caller's goroutine. The
// business thread pays full device latency and queues behind every other
// writer (neighbor included).
type SyncLogger struct {
	disk     *disk.Disk
	accepted atomic.Int64
	durable  durableCounter
}

func NewSyncLogger(d *disk.Disk) *SyncLogger {
	return &SyncLogger{disk: d}
}

func (l *SyncLogger) Mode() Mode { return ModeSync }

func (l *SyncLogger) Log(line []byte, st *threadstate.State) CallStats {
	start := time.Now()
	r := l.disk.Write(line, st)
	el := time.Since(start)
	if r.Err == nil {
		l.accepted.Add(1)
		l.durable.add(1)
	}
	return CallStats{
		Accepted:  r.Err == nil,
		Elapsed:   el,
		DiskQueue: r.QueueWait,
		DiskSvc:   r.ServiceWait,
		RealIO:    r.RealIOWait,
	}
}

func (l *SyncLogger) Close(timeout time.Duration) error { return nil }
func (l *SyncLogger) Occupancy() (int64, int64)         { return 0, 0 }
func (l *SyncLogger) Counts() (int64, int64, int64) {
	return l.accepted.Load(), 0, l.durable.get()
}
