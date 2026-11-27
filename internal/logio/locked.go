package logio

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"logsim/internal/disk"
	"logsim/internal/threadstate"
)

// LockedLogger emulates a buffered logger guarded by one global mutex.
// Flushing happens while the mutex is held (the typical failure mode: every
// business goroutine blocks on the lock behind one slow disk write). A
// background ticker flushes aged data, also under the same mutex.
type LockedLogger struct {
	disk           *disk.Disk
	mu             sync.Mutex
	buf            bytes.Buffer
	flushThreshold int
	maxBatchWait   time.Duration

	usedBytes atomic.Int64
	accepted  atomic.Int64
	dropped   atomic.Int64
	durable   durableCounter
	stop      chan struct{}
	wg        sync.WaitGroup
}

func NewLockedLogger(d *disk.Disk, flushThreshold int, maxBatchWait time.Duration) *LockedLogger {
	l := &LockedLogger{
		disk:           d,
		flushThreshold: flushThreshold,
		maxBatchWait:   maxBatchWait,
		stop:           make(chan struct{}),
	}
	l.wg.Add(1)
	go l.flushLoop()
	return l
}

func (l *LockedLogger) Mode() Mode { return ModeLocked }

func (l *LockedLogger) Log(line []byte, st *threadstate.State) CallStats {
	start := time.Now()
	if st != nil {
		st.Set(threadstate.ReasonLockWait)
	}
	lockStart := time.Now()
	l.mu.Lock()
	lockWait := time.Since(lockStart)
	defer l.mu.Unlock()

	var cs CallStats
	l.buf.Write(line)
	l.usedBytes.Store(int64(l.buf.Len()))
	l.accepted.Add(1)

	if l.buf.Len() >= l.flushThreshold {
		cs = l.flushLocked(st)
	}
	cs.LockWait = lockWait
	cs.Elapsed = time.Since(start)
	cs.Accepted = true
	return cs
}

// flushLocked writes and resets the buffer. Caller must hold l.mu.
func (l *LockedLogger) flushLocked(st *threadstate.State) CallStats {
	if l.buf.Len() == 0 {
		return CallStats{}
	}
	data := append([]byte(nil), l.buf.Bytes()...)
	if st != nil {
		st.Set(threadstate.ReasonDiskWrite)
	}
	r := l.disk.Write(data, st)
	if st != nil {
		st.Set(threadstate.ReasonRunning)
	}
	l.buf.Reset()
	l.usedBytes.Store(0)
	lines := int64(bytes.Count(data, []byte{'\n'}))
	if r.Err == nil {
		l.durable.add(lines)
	}
	return CallStats{
		Elapsed:   r.QueueWait + r.ServiceWait + r.RealIOWait,
		DiskQueue: r.QueueWait,
		DiskSvc:   r.ServiceWait,
		RealIO:    r.RealIOWait,
	}
}

func (l *LockedLogger) flushLoop() {
	defer l.wg.Done()
	ticker := time.NewTicker(l.maxBatchWait)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			l.mu.Lock()
			l.flushLocked(nil)
			l.mu.Unlock()
		}
	}
}

func (l *LockedLogger) Close(timeout time.Duration) error {
	close(l.stop)
	l.wg.Wait()
	l.mu.Lock()
	l.flushLocked(nil)
	l.mu.Unlock()
	return nil
}

func (l *LockedLogger) Occupancy() (int64, int64) {
	return l.usedBytes.Load(), int64(l.flushThreshold)
}

func (l *LockedLogger) Counts() (int64, int64, int64) {
	return l.accepted.Load(), l.dropped.Load(), l.durable.get()
}
