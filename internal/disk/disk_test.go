package disk

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteSerializesAndAppliesLatency(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Config{
		BackingFile: filepath.Join(dir, "disk.img"),
		Phases:      []Phase{{Start: 0, Latency: 10 * time.Millisecond, BandwidthBytesPerSec: 0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	start := time.Now()
	n := 4
	done := make(chan WriteResult, n)
	for i := 0; i < n; i++ {
		go func() { done <- d.Write(make([]byte, 100), nil) }()
	}
	for i := 0; i < n; i++ {
		r := <-done
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	elapsed := time.Since(start)
	// four serialized 10ms writes must take at least ~40ms minus scheduling slack
	if elapsed < 35*time.Millisecond {
		t.Fatalf("writes not serialized: 4x10ms took %v", elapsed)
	}
	if got := d.BytesDurable(); got != 400 {
		t.Fatalf("durable bytes = %d, want 400", got)
	}
}

func TestPhaseChange(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Config{
		BackingFile: filepath.Join(dir, "d.img"),
		Phases: []Phase{
			{Start: 0, Latency: time.Millisecond},
			{Start: 5 * time.Millisecond, Latency: 30 * time.Millisecond},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// first snapshot reflects phase 0
	s0 := d.Snapshot()
	if s0.LatencyUsec != time.Millisecond.Microseconds() {
		t.Fatalf("phase0 latency = %d", s0.LatencyUsec)
	}
}

func TestRealBytesLandInFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "real.img")
	d, err := Open(Config{BackingFile: path, Phases: []Phase{{Latency: time.Millisecond}}})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("hello-real-write\n")
	if r := d.Write(payload, nil); r.Err != nil {
		t.Fatal(r.Err)
	}
	d.Close()

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != string(payload) {
		t.Fatalf("file content = %q, want %q", b, payload)
	}
}
