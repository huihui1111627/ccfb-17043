// Package disk simulates a block device whose latency and throughput change
// over time. Every simulated write is a real pwrite(2)-equivalent
// (os.File.WriteAt) to a backing file; the injected service time serializes on
// a single mutex so writers genuinely queue, modelling one device.
//
// A "noisy neighbor" is implemented as a real background goroutine issuing its
// own writes through the same device: it consumes real wall-clock device time
// and queue positions instead of being a mere bandwidth formula.
package disk

import (
	"os"
	"sync"
	"sync/atomic"
	"time"

	"logsim/internal/threadstate"
)

// Phase describes device parameters starting at time Start (offset from run
// start). BandwidthBytesPerSec == 0 means unlimited throughput (only the
// per-op latency applies). NeighborBytesPerSec > 0 spawns a real writer that
// continuously consumes that share of the device.
type Phase struct {
	Start                time.Duration `json:"start"`
	Latency              time.Duration `json:"latency"`
	BandwidthBytesPerSec int64         `json:"bandwidth_bytes_per_sec"`
	NeighborBytesPerSec  int64         `json:"neighbor_bytes_per_sec"`
}

// Stutter is an occasional freeze: every Interval, for Duration, each write
// incurs ExtraLatency (and bandwidth collapses to StutterBandwidth).
type Stutter struct {
	Start            time.Duration `json:"start"`
	Interval         time.Duration `json:"interval"`
	Duration         time.Duration `json:"duration"`
	ExtraLatency     time.Duration `json:"extra_latency"`
	StutterBandwidth int64         `json:"stutter_bandwidth"` // 0 = keep normal bandwidth
}

type Config struct {
	BackingFile string           `json:"backing_file"`
	Phases      []Phase          `json:"phases"`
	Stutter     *Stutter         `json:"stutter,omitempty"`
	Now         func() time.Time `json:"-"`
}

type WriteResult struct {
	N           int           `json:"n"`
	QueueWait   time.Duration `json:"queue_wait"`   // time waiting for the device mutex
	ServiceWait time.Duration `json:"service_wait"` // injected latency + transfer time
	RealIOWait  time.Duration `json:"real_io_wait"` // actual WriteAt syscall time
	Err         error         `json:"-"`
}

type Snapshot struct {
	ElapsedMS      int64 `json:"elapsed_ms"`
	LatencyUsec    int64 `json:"latency_us"`
	BandwidthBps   int64 `json:"bandwidth_bps"`
	NeighborBps    int64 `json:"neighbor_bps"`
	InStutter      bool  `json:"in_stutter"`
	Inflight       int64 `json:"inflight"`
	QueueLength    int64 `json:"queue_length"`
	Writes         int64 `json:"writes"`
	BytesCompleted int64 `json:"bytes_completed"`
	NeighborWrites int64 `json:"neighbor_writes"`
	NeighborBytes  int64 `json:"neighbor_bytes"`
}

type Disk struct {
	cfg      Config
	file     *os.File
	mu       sync.Mutex
	start    time.Time
	inflight atomic.Int64
	queued   atomic.Int64

	writes         atomic.Int64
	bytesCompleted atomic.Int64
	neighborWrites atomic.Int64
	neighborBytes  atomic.Int64
	durableBytes   atomic.Int64

	stopCh chan struct{}
	doneCh chan struct{}
}

func Open(cfg Config) (*Disk, error) {
	f, err := os.OpenFile(cfg.BackingFile, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	d := &Disk{cfg: cfg, file: f, start: cfg.Now(), stopCh: make(chan struct{}), doneCh: make(chan struct{})}
	go d.neighborLoop()
	return d, nil
}

func (d *Disk) now() time.Time { return d.cfg.Now() }

func (d *Disk) elapsed() time.Duration { return d.now().Sub(d.start) }

// paramsAt returns the effective per-op latency and bandwidth at time t.
func (d *Disk) paramsAt(t time.Duration) (lat time.Duration, bw int64, neighbor int64, stutter bool) {
	lat, bw, neighbor = 0, int64(0), int64(0)
	for _, p := range d.cfg.Phases {
		if t >= p.Start {
			lat, bw, neighbor = p.Latency, p.BandwidthBytesPerSec, p.NeighborBytesPerSec
		} else {
			break
		}
	}
	if s := d.cfg.Stutter; s != nil && s.Interval > 0 && t >= s.Start {
		rel := t - s.Start
		pos := rel % s.Interval
		if pos < s.Duration {
			lat += s.ExtraLatency
			if s.StutterBandwidth > 0 {
				bw = s.StutterBandwidth
			}
			stutter = true
		}
	}
	return lat, bw, neighbor, stutter
}

// Write performs one serialized device write. st (optional) is marked
// disk_write for the duration so thread-state samples attribute the block.
func (d *Disk) Write(p []byte, st *threadstate.State) WriteResult {
	arrival := d.now()
	d.queued.Add(1)
	if st != nil {
		st.Set(threadstate.ReasonDiskWrite)
	}
	d.mu.Lock()
	d.queued.Add(-1)
	d.inflight.Add(1)
	defer func() {
		d.inflight.Add(-1)
		d.mu.Unlock()
		if st != nil {
			st.Set(threadstate.ReasonRunning)
		}
	}()

	gotLock := d.now()
	res := WriteResult{QueueWait: gotLock.Sub(arrival)}

	lat, bw, _, _ := d.paramsAt(gotLock.Sub(d.start))
	var transfer time.Duration
	if bw > 0 {
		transfer = time.Duration(int64(float64(len(p)) / float64(bw) * float64(time.Second)))
	}
	service := lat + transfer
	res.ServiceWait = service

	// Charge the simulated device time, then issue the real write. The real
	// syscall time is reported separately and is on top of the model time.
	if service > 0 {
		sleepUntil(d.now().Add(service), d.stopCh)
	}
	writeStart := d.now()
	n, err := d.file.WriteAt(p, int64(d.durableBytes.Load()))
	res.RealIOWait = d.now().Sub(writeStart)
	res.N = n
	res.Err = err
	if err == nil {
		d.writes.Add(1)
		d.bytesCompleted.Add(int64(n))
		d.durableBytes.Add(int64(n))
	}
	return res
}

// neighborLoop issues real writes whenever the active phase asks for a noisy
// neighbor. The write rate is shaped in 100ms ticks; each write goes through
// the same mutex and bandwidth model as business traffic.
func (d *Disk) neighborLoop() {
	defer close(d.doneCh)
	const tick = 100 * time.Millisecond
	timer := time.NewTimer(tick)
	defer timer.Stop()
	buf := make([]byte, 4096)
	for {
		select {
		case <-d.stopCh:
			return
		case <-timer.C:
			_, bw, neighbor, _ := d.paramsAt(d.elapsed())
			if neighbor > 0 {
				want := int64(float64(neighbor) * tick.Seconds())
				for remaining := want; remaining > 0; {
					sz := int64(len(buf))
					if remaining < sz {
						sz = remaining
					}
					r := d.Write(buf[:sz], nil)
					if r.Err != nil {
						return
					}
					d.neighborWrites.Add(1)
					d.neighborBytes.Add(int64(r.N))
					remaining -= int64(r.N)
				}
			}
			_ = bw
			timer.Reset(tick)
		}
	}
}

func (d *Disk) Snapshot() Snapshot {
	lat, bw, neighbor, stutter := d.paramsAt(d.elapsed())
	return Snapshot{
		ElapsedMS:      d.elapsed().Milliseconds(),
		LatencyUsec:    lat.Microseconds(),
		BandwidthBps:   bw,
		NeighborBps:    neighbor,
		InStutter:      stutter,
		Inflight:       d.inflight.Load(),
		QueueLength:    d.queued.Load(),
		Writes:         d.writes.Load(),
		BytesCompleted: d.bytesCompleted.Load(),
		NeighborWrites: d.neighborWrites.Load(),
		NeighborBytes:  d.neighborBytes.Load(),
	}
}

func (d *Disk) BytesDurable() int64 { return d.durableBytes.Load() }

func (d *Disk) Close() error {
	close(d.stopCh)
	<-d.doneCh
	return d.file.Sync()
}

// sleepUntil is split out so tests can replace timing if ever needed.
func sleepUntil(t time.Time, stop <-chan struct{}) {
	d := time.Until(t)
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-stop:
	}
}
