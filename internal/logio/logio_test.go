package logio

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestPipeCapacityProbed(t *testing.T) {
	c := PipeCapacity()
	if c < 4096 {
		t.Fatalf("pipe capacity probe returned implausible %d", c)
	}
}

func TestStdoutBlocksWhenCollectorStopsReading(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	lg := NewStdoutLogger(w)

	// Fill the pipe with no reader. The blocking write call never returns, so
	// detect the stall by counting how many writes complete: once the pipe is
	// full the count freezes and the goroutine stays parked in the write.
	var completed atomic.Int64
	stop := make(chan struct{})
	go func() {
		line := make([]byte, 256)
		for {
			select {
			case <-stop:
				return
			default:
			}
			lg.Log(line, nil)
			completed.Add(1)
		}
	}()

	time.Sleep(300 * time.Millisecond)
	first := completed.Load()
	time.Sleep(300 * time.Millisecond)
	second := completed.Load()
	if second != first {
		t.Fatalf("writer kept progressing (%d -> %d) with no reader; pipe never filled", first, second)
	}
	if first*256 < PipeCapacity()/2 {
		t.Fatalf("only %d bytes written before stall, expected to fill ~%d byte pipe", first*256, PipeCapacity())
	}
	close(stop)

	// draining the pipe unblocks the parked writer
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := r.Read(buf); err != nil {
				return
			}
		}
	}()
	w.Close()
}

func TestCollectorPersistsLines(t *testing.T) {
	dir := t.TempDir()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewCollector(CollectorConfig{
		ReadPipe:   r,
		OutputFile: filepath.Join(dir, "out.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	go c.Run(start)

	for i := 0; i < 100; i++ {
		w.Write([]byte("line\n"))
	}
	time.Sleep(200 * time.Millisecond)
	w.Close()
	c.Stop()

	if got := c.LinesDurable(); got < 90 {
		t.Fatalf("collector durable lines = %d, want ~100", got)
	}
}
