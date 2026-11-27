package logio

import (
	"os"
	"sync/atomic"
	"time"
)

// pipeCapacity is discovered once by probing a fresh pipe.
var pipeCap atomic.Int64

// PipeCapacity returns the probed kernel pipe capacity in bytes (16KiB on
// typical Darwin/Linux kernels).
func PipeCapacity() int64 {
	if c := pipeCap.Load(); c > 0 {
		return c
	}
	r, w, err := os.Pipe()
	if err != nil {
		return 16 * 1024
	}
	defer r.Close()
	defer w.Close()
	buf := make([]byte, 4096)
	var total int64
	w.SetWriteDeadline(time.Now().Add(2 * time.Second))
	for {
		n, err := w.Write(buf)
		total += int64(n)
		if err != nil {
			break
		}
		if total > 1<<20 { // sanity bound
			break
		}
	}
	pipeCap.Store(total)
	return total
}
