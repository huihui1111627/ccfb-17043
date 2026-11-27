// Package logio implements four real logging write paths behind one interface:
//
//   - sync:      every log line is one serialized device write (no buffer)
//   - locked:    append to an in-memory buffer under a mutex; flush under the
//     same mutex (all other business goroutines pile up on the lock)
//   - async:     bounded queue + one background writer; on full queue either
//     block the caller or drop the line
//   - stdout:    write into an os.Pipe whose read end is the collector; when
//     the collector stalls, the kernel pipe fills and the writer
//     really blocks
//
// Every byte written through disk paths lands in a real file; the stdout path
// really blocks on a real kernel pipe.
package logio

import (
	"os"
	"sync/atomic"
	"time"

	"logsim/internal/disk"
	"logsim/internal/threadstate"
)

type Mode string

const (
	ModeSync   Mode = "sync"
	ModeLocked Mode = "locked"
	ModeAsync  Mode = "async"
	ModeStdout Mode = "stdout"
)

type FullPolicy string

const (
	PolicyBlock FullPolicy = "block"
	PolicyDrop  FullPolicy = "drop"
)

// CallStats describes what happened to one Log call.
type CallStats struct {
	Accepted  bool
	Dropped   bool
	Elapsed   time.Duration // total wall time spent inside Log
	LockWait  time.Duration
	DiskQueue time.Duration // waiting for the device mutex
	DiskSvc   time.Duration // device latency + transfer
	RealIO    time.Duration // actual WriteAt syscall
	QueueWait time.Duration // async queue full, block policy
	PipeWait  time.Duration // blocked writing the stdout pipe
}

// Logger is the write path used by business goroutines.
type Logger interface {
	Log(line []byte, st *threadstate.State) CallStats
	// Close flushes buffered data. A killed process never reaches Close;
	// anything still resident in userspace is lost — that loss is the point
	// of the crash experiments.
	Close(timeout time.Duration) error
	// Occupancy returns current userspace-buffered bytes and capacity bytes
	// (0/0 when the path has no bounded userspace buffer).
	Occupancy() (used, capacity int64)
	// Counts since start.
	Counts() (accepted, dropped, durableLines int64)
	Mode() Mode
}

type Config struct {
	Mode           Mode
	FullPolicy     FullPolicy
	QueueCapacity  int // entries
	FlushThreshold int // bytes
	MaxBatchWait   time.Duration
	Disk           *disk.Disk
	PipeWrite      *os.File // nil except stdout mode
}

// durableCounter is shared by loggers that want the engine to see how many
// complete lines have reached a durable file.
type durableCounter struct{ n atomic.Int64 }

func (c *durableCounter) add(n int64) { c.n.Add(n) }
func (c *durableCounter) get() int64  { return c.n.Load() }
