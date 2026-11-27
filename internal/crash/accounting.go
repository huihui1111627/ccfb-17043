package crash

import (
	"strconv"
	"sync/atomic"
	"time"

	"logsim/internal/logio"
	"logsim/internal/threadstate"
)

// accountingLogger writes an "ATTEMPT <seq>" record to the accounting pipe
// before each inner Log call. Sequential seq => the maximum seq the parent
// reads equals the number of lines the child attempted.
type accountingLogger struct {
	inner   logio.Logger
	account interface{ Write([]byte) (int, error) }
	seq     atomic.Int64
}

func (a *accountingLogger) Log(line []byte, st *threadstate.State) logio.CallStats {
	n := a.seq.Add(1)
	if a.account != nil {
		_, _ = a.account.Write([]byte("ATTEMPT " + strconv.FormatInt(n, 10) + "\n"))
	}
	return a.inner.Log(line, st)
}

func (a *accountingLogger) Close(timeout time.Duration) error { return a.inner.Close(timeout) }

func (a *accountingLogger) Occupancy() (int64, int64) { return a.inner.Occupancy() }
func (a *accountingLogger) Counts() (int64, int64, int64) {
	return a.inner.Counts()
}
func (a *accountingLogger) Mode() logio.Mode { return a.inner.Mode() }
