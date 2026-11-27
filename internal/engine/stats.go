package engine

import (
	"sort"
	"time"

	"logsim/internal/workload"
)

func percentileUS(sorted []time.Duration, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx].Microseconds()
}

func bucketRequests(reqs []workload.RequestResult, start time.Time, warmup, runDuration time.Duration) []RequestBucket {
	type window struct {
		total, logT, lock, diskQ, diskSvc, queueW, pipeW []time.Duration
	}
	tickMS := int64(sampleTick / time.Millisecond)
	// Emit a continuous timeline from warmup to run end. Windows with no
	// completed request are kept (count=0) so a hard stall — every worker
	// blocked, nothing completing — shows up as a sustained zero region rather
	// than disappearing from the series.
	firstKey := warmup.Milliseconds() / tickMS
	lastKey := (runDuration - time.Millisecond).Milliseconds() / tickMS
	windows := make(map[int64]*window)
	for _, r := range reqs {
		if r.StartElapsed < warmup {
			continue
		}
		key := r.StartElapsed.Milliseconds() / tickMS
		w, ok := windows[key]
		if !ok {
			w = &window{}
			windows[key] = w
		}
		w.total = append(w.total, r.TotalLatency)
		w.logT = append(w.logT, r.LogTime)
		w.lock = append(w.lock, r.LockWait)
		w.diskQ = append(w.diskQ, r.DiskQueue)
		w.diskSvc = append(w.diskSvc, r.DiskSvc)
		w.queueW = append(w.queueW, r.QueueWait)
		w.pipeW = append(w.pipeW, r.PipeWait)
	}
	out := make([]RequestBucket, 0, lastKey-firstKey+1)
	meanUS := func(d []time.Duration) int64 {
		if len(d) == 0 {
			return 0
		}
		var sum time.Duration
		for _, v := range d {
			sum += v
		}
		return (sum / time.Duration(len(d))).Microseconds()
	}
	for k := firstKey; k <= lastKey; k++ {
		bucket := RequestBucket{ElapsedMS: k * tickMS}
		if w, ok := windows[k]; ok {
			tot := append([]time.Duration(nil), w.total...)
			sort.Slice(tot, func(i, j int) bool { return tot[i] < tot[j] })
			bucket.Count = int64(len(tot))
			bucket.P50US = percentileUS(tot, 0.50)
			bucket.P95US = percentileUS(tot, 0.95)
			bucket.P99US = percentileUS(tot, 0.99)
			bucket.MeanLogUS = meanUS(w.logT)
			bucket.MeanLockWaitUS = meanUS(w.lock)
			bucket.MeanDiskQueueUS = meanUS(w.diskQ)
			bucket.MeanDiskSvcUS = meanUS(w.diskSvc)
			bucket.MeanQueueWaitUS = meanUS(w.queueW)
			bucket.MeanPipeWaitUS = meanUS(w.pipeW)
		}
		out = append(out, bucket)
	}
	return out
}

func aggregate(reqs []workload.RequestResult, window time.Duration) Aggregate {
	var a Aggregate
	a.Requests = int64(len(reqs))
	if len(reqs) == 0 {
		return a
	}
	tot := make([]time.Duration, len(reqs))
	var sumTotal, sumLog, sumLock, sumDQ, sumDS, sumPipe, sumQ time.Duration
	for i, r := range reqs {
		tot[i] = r.TotalLatency
		sumTotal += r.TotalLatency
		sumLog += r.LogTime
		sumLock += r.LockWait
		sumDQ += r.DiskQueue
		sumDS += r.DiskSvc
		sumPipe += r.PipeWait
		sumQ += r.QueueWait
	}
	sort.Slice(tot, func(i, j int) bool { return tot[i] < tot[j] })
	n := time.Duration(len(reqs))
	a.P50US = percentileUS(tot, 0.50)
	a.P95US = percentileUS(tot, 0.95)
	a.P99US = percentileUS(tot, 0.99)
	a.MaxUS = tot[len(tot)-1].Microseconds()
	a.MeanTotalUS = (sumTotal / n).Microseconds()
	a.MeanLogUS = (sumLog / n).Microseconds()
	a.MeanLockUS = (sumLock / n).Microseconds()
	a.MeanDiskQUS = (sumDQ / n).Microseconds()
	a.MeanDiskSvcUS = (sumDS / n).Microseconds()
	a.MeanPipeUS = (sumPipe / n).Microseconds()
	a.MeanQueueUS = (sumQ / n).Microseconds()
	if sumTotal > 0 {
		a.LogFraction = float64(sumLog) / float64(sumTotal)
	}
	if window > 0 {
		a.ThroughputRPS = float64(len(reqs)) / window.Seconds()
	}
	return a
}
