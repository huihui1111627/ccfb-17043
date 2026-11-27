// Package diagnose answers question (2): given only the externally observable
// evidence — request-latency time series and periodic goroutine stack samples
// (what a real SRE has: metrics + goroutine profiles) — decide whether a
// latency spike is caused by logging and, if so, which failure mode.
//
// It deliberately never reads simulator-internal counters. Evidence kinds
// mirror what goroutine stacks actually show in production incidents.
package diagnose

import (
	"sort"

	"logsim/internal/engine"
)

type Verdict struct {
	CausedByLogging bool     `json:"caused_by_logging"`
	RootCause       string   `json:"root_cause"`
	Confidence      string   `json:"confidence"` // high / medium / low
	Evidence        []string `json:"evidence"`
	SpikeWindowMS   []int64  `json:"spike_window_ms"`
}

// evidence counts during a window.
type stackEvidence struct {
	pipeOrFile int
	mutex      int
	chanSend   int
	diskWrite  int
	sleeping   int
	other      int
	total      int
}

func aggregateStacks(samples []engine.StackSample) stackEvidence {
	var e stackEvidence
	for _, s := range samples {
		for _, sig := range s.Signatures {
			switch sig.Kind {
			case "pipe_or_file_write":
				e.pipeOrFile += sig.Count
			case "mutex_lock_wait":
				e.mutex += sig.Count
			case "channel_send_blocked":
				e.chanSend += sig.Count
			case "disk_write":
				e.diskWrite += sig.Count
			case "sleeping":
				e.sleeping += sig.Count
			default:
				e.other += sig.Count
			}
		}
	}
	e.total = e.pipeOrFile + e.mutex + e.chanSend + e.diskWrite + e.sleeping + e.other
	return e
}

// Diagnose runs the black-box analysis. baselineP95 is the median p95 of the
// first warm third of the run; windows exceeding 2x that are spikes.
func Diagnose(reqSeries []engine.RequestBucket, stackSeries []engine.StackSample) Verdict {
	v := Verdict{RootCause: "none", Confidence: "low"}
	if len(reqSeries) < 3 {
		v.Evidence = append(v.Evidence, "insufficient samples")
		return v
	}

	baseline := baselineP95(reqSeries)
	baseCount := baselineWindowCount(reqSeries)
	var spikeIdx []int
	var lowIdx []int
	for i, b := range reqSeries {
		if baseline > 0 && b.P99US >= 2*baseline {
			spikeIdx = append(spikeIdx, i)
		}
		// A window is "low" when request completions fall under a quarter of
		// the steady-state window count (including zero-completion windows).
		if baseCount > 0 && float64(b.Count) < 0.25*float64(baseCount) {
			lowIdx = append(lowIdx, i)
		}
	}
	// A real hard stall (full pipe, every worker parked) persists: low windows
	// form a sustained run. A single low window on a long-cycle synchronous
	// service is just request-completion jitter, not a cliff. Require at least
	// three consecutive low windows.
	cliffIdx := sustainedRuns(lowIdx, 3)
	anomalyIdx := mergeIdx(spikeIdx, cliffIdx)
	if len(anomalyIdx) == 0 {
		v.Evidence = append(v.Evidence, "no latency window exceeds 2x baseline p95 and no sustained throughput cliff")
		v.Confidence = "high"
		return v
	}
	if len(spikeIdx) == 0 {
		v.Evidence = append(v.Evidence,
			"no p99 spike but throughput stayed below 25% of baseline for 3+ windows — a hard stall (workers blocked, nothing completing)")
	}
	startMS := reqSeries[anomalyIdx[0]].ElapsedMS
	endMS := reqSeries[anomalyIdx[len(anomalyIdx)-1]].ElapsedMS
	v.SpikeWindowMS = []int64{startMS, endMS}

	// restrict stack evidence to the anomaly windows (with one tick margin)
	var inWindow []engine.StackSample
	anomalySet := map[int64]bool{}
	for _, i := range anomalyIdx {
		anomalySet[reqSeries[i].ElapsedMS] = true
	}
	for _, s := range stackSeries {
		if anomalySet[s.ElapsedMS] || nearAny(s.ElapsedMS, anomalySet, 100) {
			inWindow = append(inWindow, s)
		}
	}
	if len(inWindow) == 0 {
		inWindow = stackSeries
	}
	e := aggregateStacks(inWindow)
	share := func(n int) float64 {
		if e.total == 0 {
			return 0
		}
		return float64(n) / float64(e.total)
	}
	v.Evidence = append(v.Evidence,
		"baseline p95 "+itoa(baseline)+"us; p99-spike windows="+itoa(int64(len(spikeIdx)))+
			" throughput-cliff windows="+itoa(int64(len(cliffIdx))),
		"goroutine block shares during anomaly: pipe/file-write="+pct(share(e.pipeOrFile))+
			" mutex-wait="+pct(share(e.mutex))+
			" channel-send="+pct(share(e.chanSend))+
			" disk-write="+pct(share(e.diskWrite))+
			" sleeping="+pct(share(e.sleeping)),
	)

	// Rule 1: most blocked goroutines sit in a file write via poll — the
	// stdout/pipe stall signature (or sync writer blocked in write syscall).
	switch {
	case share(e.pipeOrFile) >= 0.35 && e.pipeOrFile >= e.mutex && e.pipeOrFile >= e.chanSend:
		v.CausedByLogging = true
		v.RootCause = "stdout pipe full: collector stalled or died"
		v.Confidence = conf(share(e.pipeOrFile))
		v.Evidence = append(v.Evidence,
			"dominant stack: os.File.Write parked in internal/poll — classic full-pipe block",
			"check whether the log collector process is alive and reading",
		)
	case share(e.mutex) >= 0.25:
		v.CausedByLogging = true
		v.RootCause = "global logger lock convoy: flush blocked on slow disk"
		v.Confidence = conf(share(e.mutex))
		v.Evidence = append(v.Evidence,
			"many goroutines parked on sync.Mutex.Lock inside the logger",
			"one slow disk write holds the lock; every business goroutine queues behind it",
		)
	case share(e.chanSend) >= 0.25:
		v.CausedByLogging = true
		v.RootCause = "async log queue saturated: producer backpressure"
		v.Confidence = conf(share(e.chanSend))
		v.Evidence = append(v.Evidence,
			"goroutines parked on channel send (or drops rising) — the background writer cannot keep up",
			"disk is slower than the log production rate; block policy stalls callers, drop policy loses lines",
		)
	case share(e.diskWrite) >= 0.25:
		v.CausedByLogging = true
		v.RootCause = "slow/throttled disk on synchronous log writes"
		v.Confidence = conf(share(e.diskWrite))
		v.Evidence = append(v.Evidence,
			"goroutines parked inside the disk write path without an intervening lock",
			"device latency/bandwidth degraded (throttle, noisy neighbor or stutter)",
		)
	default:
		v.RootCause = "latency spike not explained by logging stacks"
		v.Confidence = "low"
		v.Evidence = append(v.Evidence,
			"no logging-related block signature dominates; look at downstream/GC/CPU causes",
		)
	}
	return v
}

func baselineP95(s []engine.RequestBucket) int64 {
	cut := len(s) / 3
	if cut < 1 {
		cut = 1
	}
	vals := make([]int64, cut)
	for i := 0; i < cut; i++ {
		vals[i] = s[i].P95US
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	return vals[len(vals)/2]
}

// baselineWindowCount is the median per-window request count over the first
// third of the run, representing steady-state throughput.
func baselineWindowCount(s []engine.RequestBucket) int64 {
	cut := len(s) / 3
	if cut < 1 {
		cut = 1
	}
	vals := make([]int64, cut)
	for i := 0; i < cut; i++ {
		vals[i] = s[i].Count
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	return vals[len(vals)/2]
}

func mergeIdx(a, b []int) []int {
	seen := map[int]bool{}
	var out []int
	for _, x := range append(append([]int{}, a...), b...) {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	sort.Ints(out)
	return out
}

// sustainedRuns returns indices that belong to a consecutive run of at least
// minRun entries in the (sorted) input. Indices must be adjacent integers,
// matching request-bucket positions.
func sustainedRuns(idx []int, minRun int) []int {
	if len(idx) < minRun {
		return nil
	}
	var out []int
	runStart := 0
	for i := 1; i <= len(idx); i++ {
		if i == len(idx) || idx[i] != idx[i-1]+1 {
			run := idx[runStart:i]
			if len(run) >= minRun {
				out = append(out, run...)
			}
			runStart = i
		}
	}
	return out
}

func nearAny(ms int64, set map[int64]bool, tol int64) bool {
	for k := range set {
		d := ms - k
		if d < 0 {
			d = -d
		}
		if d <= tol {
			return true
		}
	}
	return false
}

func conf(share float64) string {
	switch {
	case share >= 0.5:
		return "high"
	case share >= 0.35:
		return "medium"
	default:
		return "low"
	}
}

func pct(f float64) string {
	return itoa(int64(f*100)) + "%"
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	return string(b[pos:])
}
