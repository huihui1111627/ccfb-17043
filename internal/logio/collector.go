package logio

import (
	"bufio"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type CollectorState string

const (
	CollectorNormal CollectorState = "normal"
	CollectorSlow   CollectorState = "slow"
	CollectorDown   CollectorState = "down"
)

// CollectorSchedule switches collector state at offsets from run start.
type CollectorSchedule struct {
	Start time.Duration
	State CollectorState
}

type CollectorConfig struct {
	ReadPipe     *os.File
	OutputFile   string
	SlowBytesSec int64 // read rate while in slow mode
	Schedule     []CollectorSchedule
}

// Collector reads the stdout pipe and persists lines to a file. In down mode
// it keeps the read end open but stops reading, so the kernel pipe genuinely
// fills and business writers block (closing the fd would produce EPIPE
// instead, which is a different failure mode).
type Collector struct {
	cfg    CollectorConfig
	state  atomic.Value // CollectorState
	out    *os.File
	reader *bufio.Reader

	lines   atomic.Int64
	bytesIn atomic.Int64
	stop    chan struct{}
	done    chan struct{}
	wg      sync.WaitGroup
}

func NewCollector(cfg CollectorConfig) (*Collector, error) {
	out, err := os.OpenFile(cfg.OutputFile, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	c := &Collector{
		cfg:    cfg,
		out:    out,
		reader: bufio.NewReaderSize(cfg.ReadPipe, 64*1024),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	c.state.Store(CollectorNormal)
	return c, nil
}

func (c *Collector) SetState(s CollectorState) { c.state.Store(s) }
func (c *Collector) State() CollectorState     { return c.state.Load().(CollectorState) }
func (c *Collector) LinesDurable() int64       { return c.lines.Load() }
func (c *Collector) BytesRead() int64          { return c.bytesIn.Load() }

// Run blocks until Stop. stateAt maps run-relative time to scheduled state.
func (c *Collector) Run(start time.Time) {
	defer close(c.done)
	c.wg.Add(1)
	defer c.wg.Done()

	// scheduler
	schedStop := make(chan struct{})
	go func() {
		if len(c.cfg.Schedule) == 0 {
			return
		}
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-schedStop:
				return
			case now := <-t.C:
				el := now.Sub(start)
				st := CollectorNormal
				for _, sc := range c.cfg.Schedule {
					if el >= sc.Start {
						st = sc.State
					}
				}
				c.SetState(st)
			}
		}
	}()
	defer close(schedStop)

	scanner := bufio.NewScanner(c.reader)
	scanner.Buffer(make([]byte, 0, 256*1024), 4*1024*1024)
	lines := make(chan []byte, 128)

	// Reader goroutine: in down mode it simply does not issue reads.
	go func() {
		for {
			if c.State() == CollectorDown {
				select {
				case <-c.stop:
					close(lines)
					return
				case <-time.After(25 * time.Millisecond):
					continue
				}
			}
			ok := scanner.Scan()
			if !ok {
				close(lines)
				return
			}
			b := append([]byte(nil), scanner.Bytes()...)
			c.bytesIn.Add(int64(len(b) + 1))
			select {
			case lines <- b:
			case <-c.stop:
				close(lines)
				return
			}
		}
	}()

	var windowBytes int64
	windowStart := time.Now()
	for line := range lines {
		if c.State() == CollectorSlow && c.cfg.SlowBytesSec > 0 {
			windowBytes += int64(len(line) + 1)
			windowLen := time.Since(windowStart)
			expected := time.Duration(float64(windowBytes) / float64(c.cfg.SlowBytesSec) * float64(time.Second))
			if windowLen < expected {
				select {
				case <-time.After(expected - windowLen):
				case <-c.stop:
					return
				}
			}
			if time.Since(windowStart) > 500*time.Millisecond {
				windowBytes, windowStart = 0, time.Now()
			}
		}
		entry := append(line, '\n')
		if _, err := c.out.Write(entry); err == nil {
			c.lines.Add(1)
		}
	}
}

func (c *Collector) Stop() {
	close(c.stop)
	_ = c.out.Sync()
	_ = c.out.Close()
	<-c.done
}
