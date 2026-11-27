// Package predict is an independent discrete-event simulator: given the same
// scenario description it predicts the request-latency distribution, time
// spent on logging, buffer occupancy and crash loss *without* running real
// goroutines or real I/O. The matrix runner compares its output against the
// engine's real measurements.
//
// Model: a closed pool of Concurrency workers. Each request does business
// work then emits LogsPerReq lines. All device writes share one serialized
// disk (a single "disk free at" instant). Async loggers have one background
// writer and a bounded queue; stdout loggers write to a pipe of fixed kernel
// capacity drained (or not) by a collector. Time advances in 1ms ticks.
package predict

import (
	"math"
	"sort"
	"time"

	"logsim/internal/logio"
	"logsim/internal/workload"
)

type Spec struct {
	Profile         workload.Profile
	Phases          []DiskPhase
	Stutter         *Stutter
	LoggerMode      logio.Mode
	FullPolicy      logio.FullPolicy
	QueueCapacity   int
	FlushThreshold  int
	MaxBatchWait    time.Duration
	CollectorDownAt time.Duration
	CollectorSlowAt time.Duration
	SlowBytesSec    int64
	PipeCapacity    int64
	Duration        time.Duration
	Warmup          time.Duration
	KillAt          time.Duration // 0 = no crash; otherwise instant the process is SIGKILLed
	Seed            int64
}

type DiskPhase struct {
	Start                time.Duration
	Latency              time.Duration
	BandwidthBytesPerSec int64
	NeighborBytesPerSec  int64
}

type Stutter struct {
	Start            time.Duration
	Interval         time.Duration
	Duration         time.Duration
	ExtraLatency     time.Duration
	StutterBandwidth int64
}

type Prediction struct {
	Requests       int64              `json:"requests"`
	P50US          int64              `json:"p50_us"`
	P95US          int64              `json:"p95_us"`
	P99US          int64              `json:"p99_us"`
	MeanTotalUS    int64              `json:"mean_total_us"`
	MeanLogUS      int64              `json:"mean_log_us"`
	LogFraction    float64            `json:"log_fraction"`
	CrashLossMin   int64              `json:"crash_loss_min"`
	CrashLossMax   int64              `json:"crash_loss_max"`
	DroppedTotal   int64              `json:"dropped_total"`
	MeanOccupancy  float64            `json:"mean_occupancy_fraction"`
	MaxOccupancy   float64            `json:"max_occupancy_fraction"`
	BlockedReasons map[string]float64 `json:"blocked_reason_share"`
}

// dt is the simulation tick. It must be finer than the fastest request cycle
// (business work can be sub-millisecond) or tick quantization throttles the
// modeled throughput; 50us keeps 12s runs at ~240k ticks, still sub-second.
const dt = 50 * time.Microsecond

type diskState struct{ freeAt time.Duration }

func (d *diskState) submit(t time.Duration, n int, s Spec) (start, finish time.Duration) {
	if d.freeAt < t {
		d.freeAt = t
	}
	lat, bw, _, _ := paramsAt(s, d.freeAt)
	svc := lat
	if bw > 0 {
		svc += time.Duration(float64(n) / float64(bw) * float64(time.Second))
	}
	start = d.freeAt
	d.freeAt += svc
	return start, d.freeAt
}

type reqState struct {
	start     time.Duration
	readyAt   time.Duration
	nextLine  int
	logSpent  time.Duration
	blocked   map[string]time.Duration
	finishing bool
}

type qItem struct{ size int }

func Run(s Spec) Prediction {
	pred, _ := runRaw(s)
	return pred
}

func runRaw(s Spec) (Prediction, rawEndState) {
	disk := &diskState{}

	freeWorkers := s.Profile.Concurrency
	var inflight []*reqState

	// async
	var asyncQueue []qItem
	asyncWorkerFreeAt := time.Duration(0)
	batchBytes := 0
	batchSince := time.Duration(-1)
	// locked
	lockedBuf := 0
	lockFreeAt := time.Duration(0)
	// pipe
	pipeUsed := int64(0)

	var latencies, logTimes []time.Duration
	blockedTotal := map[string]time.Duration{}
	var occSamples []float64
	var dropped int64

	lineSize := s.Profile.LogSize
	linesPerReq := s.Profile.LogsPerReq
	business := s.Profile.BusinessWork
	// Closed loop with continuous-time admission: each of the Concurrency
	// workers cycles every (business + per-line overhead) independently, so
	// the aggregate arrival rate is C / cycle. Requests are admitted inside
	// ticks with fractional carry to avoid tick quantization throttling.
	cycle := business + 50*time.Microsecond
	admitRatePerTick := float64(s.Profile.Concurrency) * dt.Seconds() / cycle.Seconds()
	admitCarry := 0.0

	// Deterministic per-worker phase offset: staggers requests inside a tick
	// so sub-tick business work is not quantized away when many workers run.
	workerPhase := make([]time.Duration, max(1, s.Profile.Concurrency))
	phaseStep := dt / time.Duration(max(1, s.Profile.Concurrency))
	for i := range workerPhase {
		workerPhase[i] = time.Duration(i) * phaseStep
	}
	now := time.Duration(0)
	for now <= s.Duration {
		// 1) admit: continuous-time closed loop; fractional arrivals carry
		//    across ticks so sub-tick cycles are not quantized away
		admitCarry += admitRatePerTick
		nAdmit := int(admitCarry)
		if freeWorkers < nAdmit {
			nAdmit = freeWorkers // backpressure: blocked workers can't start new work
		}
		admitCarry -= float64(nAdmit)
		for i := 0; i < nAdmit; i++ {
			freeWorkers--
			phase := workerPhase[len(inflight)%len(workerPhase)]
			inflight = append(inflight, &reqState{
				start: now + phase, readyAt: now + phase + business/2,
				blocked: map[string]time.Duration{},
			})
		}

		// 2) async background writer: queue -> batch -> disk
		if s.LoggerMode == logio.ModeAsync {
			if batchSince >= 0 && now-batchSince >= s.MaxBatchWait &&
				batchBytes > 0 && now >= asyncWorkerFreeAt {
				_, fin := disk.submit(now, batchBytes, s)
				asyncWorkerFreeAt = fin
				batchBytes, batchSince = 0, -1
			}
			for now >= asyncWorkerFreeAt && len(asyncQueue) > 0 {
				it := asyncQueue[0]
				asyncQueue = asyncQueue[1:]
				batchBytes += it.size
				if batchSince < 0 {
					batchSince = now
				}
				if batchBytes >= s.FlushThreshold {
					_, fin := disk.submit(now, batchBytes, s)
					asyncWorkerFreeAt = fin
					batchBytes, batchSince = 0, -1
				}
			}
		}

		// 3) advance ready inflight requests
		for _, req := range inflight {
			if req.finishing {
				if req.readyAt <= now {
					lat := now - req.start
					if req.start >= s.Warmup {
						latencies = append(latencies, lat)
						logTimes = append(logTimes, req.logSpent)
						for k, v := range req.blocked {
							blockedTotal[k] += v
						}
					}
					req.readyAt = s.Duration + dt // mark completed
					freeWorkers++
				}
				continue
			}
			if req.readyAt > now {
				continue
			}
			for req.nextLine < linesPerReq {
				switch s.LoggerMode {
				case logio.ModeSync:
					_, fin := disk.submit(now, lineSize, s)
					wait := fin - now
					req.logSpent += wait
					req.blocked["disk_write"] += wait
					req.readyAt = fin
					req.nextLine++
				case logio.ModeLocked:
					if lockFreeAt > now {
						w := lockFreeAt - now
						req.blocked["lock_wait"] += w
						req.logSpent += w
						req.readyAt = lockFreeAt
						break
					}
					lockedBuf += lineSize
					req.nextLine++
					if lockedBuf >= s.FlushThreshold {
						acquired := now
						_, fin := disk.submit(acquired, lockedBuf, s)
						lockFreeAt = fin
						lockedBuf = 0
						req.blocked["disk_write"] += fin - acquired
					}
					continue
				case logio.ModeAsync:
					// channel capacity is in entries, exactly like the real logger
					if len(asyncQueue) >= s.QueueCapacity {
						if s.FullPolicy == logio.PolicyDrop {
							dropped++
							req.nextLine++
							continue
						}
						wake := asyncWorkerFreeAt
						if wake <= now {
							wake = now + dt
						}
						w := wake - now
						req.blocked["queue_wait"] += w
						req.logSpent += w
						req.readyAt = wake
						break
					}
					asyncQueue = append(asyncQueue, qItem{size: lineSize})
					req.nextLine++
					continue
				case logio.ModeStdout:
					cap := s.PipeCapacity
					if cap <= 0 {
						cap = 16 * 1024
					}
					if pipeUsed+int64(lineSize) >= cap {
						if s.CollectorDownAt > 0 && now >= s.CollectorDownAt {
							w := s.Duration - now
							req.blocked["pipe_wait"] += w
							req.logSpent += w
							req.readyAt = s.Duration + dt
							break
						}
						if s.SlowBytesSec > 0 && s.CollectorSlowAt > 0 && now >= s.CollectorSlowAt {
							need := pipeUsed + int64(lineSize) - cap
							w := time.Duration(float64(need)/float64(s.SlowBytesSec)*float64(time.Second)) + dt
							req.blocked["pipe_wait"] += w
							req.logSpent += w
							req.readyAt = now + w
							pipeUsed = cap - int64(lineSize)
							break
						}
						pipeUsed = 0
					}
					pipeUsed += int64(lineSize)
					req.nextLine++
					continue
				}
				break // parked; resume at readyAt
			}
			if req.nextLine >= linesPerReq && !req.finishing {
				req.finishing = true
				req.readyAt = maxDur(req.readyAt, now) + business/2
			}
		}

		// drop completed requests: only requests that were actually finalized
		// (the finishing branch sets readyAt past the run end AND frees the
		// worker) leave the inflight set. Requests merely parked beyond the
		// run end (e.g. full pipe after collector death) must stay so their
		// blocked time is attributed at flush.
		kept := inflight[:0]
		for _, req := range inflight {
			if req.finishing && req.readyAt > s.Duration {
				continue
			}
			kept = append(kept, req)
		}
		inflight = kept

		// 4) collector drains pipe
		if s.LoggerMode == logio.ModeStdout {
			switch {
			case s.CollectorDownAt > 0 && now >= s.CollectorDownAt:
			case s.CollectorSlowAt > 0 && now >= s.CollectorSlowAt && s.SlowBytesSec > 0:
				pipeUsed -= int64(float64(s.SlowBytesSec) * dt.Seconds())
				if pipeUsed < 0 {
					pipeUsed = 0
				}
			default:
				pipeUsed = 0
			}
		}

		// occupancy
		occSamples = append(occSamples, occupancyFraction(s, batchBytes, len(asyncQueue), lockedBuf, pipeUsed))
		now += dt
	}

	// Flush block attribution for requests still in flight at the run end
	// (e.g. every worker parked on a full pipe after the collector died). They
	// never complete, but their blocked time is a real diagnostic signal.
	for _, req := range inflight {
		if req.start >= s.Warmup {
			for k, v := range req.blocked {
				blockedTotal[k] += v
			}
		}
	}

	pred := buildPrediction(s, latencies, logTimes, blockedTotal, occSamples, dropped,
		batchBytes, len(asyncQueue), lockedBuf)
	end := rawEndState{
		lockedBuf:  lockedBuf,
		asyncBatch: batchBytes,
		qLen:       len(asyncQueue),
	}
	applyCrashLoss(&pred, s, dropped, end, occSamples)
	return pred, end
}

func queueCapBytes(s Spec) float64 {
	// Capacity is expressed in entries to match the real Go channel; convert
	// to bytes for occupancy reporting using the modeled line size.
	return float64(s.QueueCapacity) * float64(max(1, s.Profile.LogSize))
}

func asyncUsedBytes(s Spec, batchBytes, qLen int) float64 {
	return float64(batchBytes) + float64(qLen)*float64(max(1, s.Profile.LogSize))
}

func occupancyFraction(s Spec, asyncBatch, qLen, lockedBuf int, pipeUsed int64) float64 {
	switch s.LoggerMode {
	case logio.ModeAsync:
		return asyncUsedBytes(s, asyncBatch, qLen) / queueCapBytes(s)
	case logio.ModeLocked:
		return float64(lockedBuf) / float64(max(1, s.FlushThreshold))
	case logio.ModeStdout:
		cap := float64(s.PipeCapacity)
		if cap <= 0 {
			cap = 16 * 1024
		}
		return float64(pipeUsed) / cap
	default:
		return 0
	}
}

func buildPrediction(s Spec, lat, logT []time.Duration, blocked map[string]time.Duration,
	occ []float64, dropped int64, asyncBatch, qLen, lockedBuf int) Prediction {
	p := Prediction{
		Requests:       int64(len(lat)),
		DroppedTotal:   dropped,
		BlockedReasons: map[string]float64{},
	}
	if len(lat) > 0 {
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		p.P50US = lat[len(lat)/2].Microseconds()
		p.P95US = lat[int(float64(len(lat)-1)*0.95)].Microseconds()
		p.P99US = lat[int(float64(len(lat)-1)*0.99)].Microseconds()
		var sumT, sumL time.Duration
		for i, d := range lat {
			sumT += d
			sumL += logT[i]
		}
		p.MeanTotalUS = (sumT / time.Duration(len(lat))).Microseconds()
		p.MeanLogUS = (sumL / time.Duration(len(lat))).Microseconds()
		if sumT > 0 {
			p.LogFraction = float64(sumL) / float64(sumT)
		}
	}
	if len(occ) > 0 {
		var sum, mx float64
		for _, v := range occ {
			sum += v
			if v > mx {
				mx = v
			}
		}
		p.MeanOccupancy = sum / float64(len(occ))
		p.MaxOccupancy = mx
	}
	var tot time.Duration
	for _, d := range blocked {
		tot += d
	}
	if tot > 0 {
		for k, d := range blocked {
			p.BlockedReasons[k] = float64(d) / float64(tot)
		}
	}
	return p
}

func paramsAt(s Spec, t time.Duration) (lat time.Duration, bw, neighbor int64, stutter bool) {
	for _, ph := range s.Phases {
		if t >= ph.Start {
			lat, bw, neighbor = ph.Latency, ph.BandwidthBytesPerSec, ph.NeighborBytesPerSec
		}
	}
	if s.Stutter != nil && s.Stutter.Interval > 0 && t >= s.Stutter.Start {
		rel := t - s.Stutter.Start
		if rel%s.Stutter.Interval < s.Stutter.Duration {
			lat += s.Stutter.ExtraLatency
			if s.Stutter.StutterBandwidth > 0 {
				bw = s.Stutter.StutterBandwidth
			}
			stutter = true
		}
	}
	return lat, bw, neighbor, stutter
}

func maxDur(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// applyCrashLoss predicts how many accepted log lines are missing from the
// durable file after a SIGKILL. The model is deliberately conservative: the
// lower bound is deterministic queue/buffer residency, the upper bound adds
// one full flush batch per async writer and one in-flight line per worker,
// because real batch boundaries and scheduling jitter are not knowable
// offline. Drop-policy losses also include every line dropped while alive.
func applyCrashLoss(p *Prediction, s Spec, droppedInFullRun int64, end rawEndState, occ []float64) {
	perLine := float64(max(1, s.Profile.LogSize))
	tolerance := int64(s.Profile.Concurrency) // one in-flight line per worker
	switch s.LoggerMode {
	case logio.ModeSync:
		p.CrashLossMin = 0
		p.CrashLossMax = tolerance
	case logio.ModeLocked:
		// use peak observed buffer occupancy: the kill can land mid-batch
		peak := peakLockedLines(occ, s)
		p.CrashLossMin = int64(float64(end.lockedBuf) / perLine)
		p.CrashLossMax = peak + tolerance
	case logio.ModeAsync:
		inQueue := int64(end.qLen)
		inBatch := int64(float64(end.asyncBatch) / perLine)
		maxBatch := int64(math.Ceil(float64(s.FlushThreshold) / perLine))
		p.CrashLossMin = inQueue + inBatch
		p.CrashLossMax = inQueue + maxBatch + tolerance
		if s.FullPolicy == logio.PolicyDrop {
			p.DroppedTotal = droppedInFullRun
			p.CrashLossMin += droppedInFullRun
			p.CrashLossMax += droppedInFullRun + maxBatch + tolerance
		}
	default:
		p.CrashLossMin, p.CrashLossMax = 0, 0
	}
}

// peakLockedLines converts the modeled occupancy peak into a line count.
func peakLockedLines(occ []float64, s Spec) int64 {
	var peak float64
	for _, v := range occ {
		if v > peak {
			peak = v
		}
	}
	perLine := float64(max(1, s.Profile.LogSize))
	return int64(peak * float64(s.FlushThreshold) / perLine)
}

// rawEndState captures userspace-resident state at the end of a run.
type rawEndState struct {
	lockedBuf  int
	asyncBatch int
	qLen       int
}
