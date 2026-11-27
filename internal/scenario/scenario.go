// Package scenario defines the experiment matrix: service profiles, disk
// degradation shapes, collector failures and logger write paths, plus the
// threshold sweep that finds how slow a disk must get before each write path
// violates the latency SLO.
package scenario

import (
	"time"

	"logsim/internal/disk"
	"logsim/internal/engine"
	"logsim/internal/logio"
	"logsim/internal/predict"
	"logsim/internal/workload"
)

const (
	RunDuration = 12 * time.Second
	Warmup      = 2 * time.Second
)

// DiskDef is a named disk degradation shape.
type DiskDef struct {
	Name    string
	Phases  []disk.Phase
	Stutter *disk.Stutter
}

func DiskDefs() map[string]DiskDef {
	healthy := []disk.Phase{{Start: 0, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 200 * 1024 * 1024}}
	throttle := []disk.Phase{
		{Start: 0, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 200 * 1024 * 1024},
		{Start: 4 * time.Second, Latency: 8 * time.Millisecond, BandwidthBytesPerSec: 2 * 1024 * 1024},
	}
	neighbor := []disk.Phase{
		{Start: 0, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 200 * 1024 * 1024},
		{Start: 4 * time.Second, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 50 * 1024 * 1024, NeighborBytesPerSec: 48 * 1024 * 1024},
	}
	return map[string]DiskDef{
		"healthy": {Name: "healthy", Phases: healthy},
		"stutter": {
			Name:   "stutter",
			Phases: healthy,
			Stutter: &disk.Stutter{
				Start: 4 * time.Second, Interval: 1500 * time.Millisecond,
				Duration: 400 * time.Millisecond, ExtraLatency: 60 * time.Millisecond,
			},
		},
		"throttle": {Name: "throttle", Phases: throttle},
		"neighbor": {Name: "neighbor", Phases: neighbor},
	}
}

type CollectorDef struct {
	Name     string
	Schedule []logio.CollectorSchedule
	SlowBps  int64
}

func CollectorDefs() map[string]CollectorDef {
	return map[string]CollectorDef{
		"normal": {Name: "normal"},
		"slow": {Name: "slow", SlowBps: 256 * 1024,
			Schedule: []logio.CollectorSchedule{{Start: 4 * time.Second, State: logio.CollectorSlow}}},
		"down": {Name: "down",
			Schedule: []logio.CollectorSchedule{{Start: 4 * time.Second, State: logio.CollectorDown}}},
	}
}

type LoggerDef struct {
	Name       string
	Mode       logio.Mode
	Policy     logio.FullPolicy
	QueueCap   int
	FlushBytes int
}

func LoggerDefs() []LoggerDef {
	return []LoggerDef{
		{Name: "sync", Mode: logio.ModeSync},
		{Name: "locked", Mode: logio.ModeLocked, FlushBytes: 64 * 1024},
		{Name: "async-block", Mode: logio.ModeAsync, Policy: logio.PolicyBlock, QueueCap: 4096, FlushBytes: 64 * 1024},
		{Name: "async-drop", Mode: logio.ModeAsync, Policy: logio.PolicyDrop, QueueCap: 4096, FlushBytes: 64 * 1024},
		{Name: "stdout", Mode: logio.ModeStdout},
	}
}

// Build constructs a runnable engine scenario.
func Build(name, outDir string, profileName string, ddef DiskDef, cdef CollectorDef, ldef LoggerDef) engine.Scenario {
	p := mustProfile(profileName)
	sc := engine.Scenario{
		Name:           name,
		Profile:        p,
		Disk:           disk.Config{BackingFile: outDir + "/disk.img", Phases: ddef.Phases, Stutter: ddef.Stutter},
		LoggerMode:     ldef.Mode,
		FullPolicy:     ldef.Policy,
		QueueCapacity:  ldef.QueueCap,
		FlushThreshold: ldef.FlushBytes,
		MaxBatchWait:   200 * time.Millisecond,
		CollectorSched: cdef.Schedule,
		SlowBytesSec:   cdef.SlowBps,
		Duration:       RunDuration,
		Warmup:         Warmup,
		OutDir:         outDir,
	}
	return sc
}

// ToPredictionSpec converts the same scenario into predictor input.
func ToPredictionSpec(sc engine.Scenario, pipeCap int64, seed int64) predict.Spec {
	phases := make([]predict.DiskPhase, len(sc.Disk.Phases))
	for i, p := range sc.Disk.Phases {
		phases[i] = predict.DiskPhase{Start: p.Start, Latency: p.Latency, BandwidthBytesPerSec: p.BandwidthBytesPerSec, NeighborBytesPerSec: p.NeighborBytesPerSec}
	}
	var st *predict.Stutter
	if sc.Disk.Stutter != nil {
		st = &predict.Stutter{
			Start: sc.Disk.Stutter.Start, Interval: sc.Disk.Stutter.Interval, Duration: sc.Disk.Stutter.Duration,
			ExtraLatency: sc.Disk.Stutter.ExtraLatency, StutterBandwidth: sc.Disk.Stutter.StutterBandwidth,
		}
	}
	spec := predict.Spec{
		Profile:        sc.Profile,
		Phases:         phases,
		Stutter:        st,
		LoggerMode:     sc.LoggerMode,
		FullPolicy:     sc.FullPolicy,
		QueueCapacity:  sc.QueueCapacity,
		FlushThreshold: sc.FlushThreshold,
		MaxBatchWait:   sc.MaxBatchWait,
		SlowBytesSec:   sc.SlowBytesSec,
		PipeCapacity:   pipeCap,
		Duration:       sc.Duration,
		Warmup:         sc.Warmup,
		Seed:           seed,
	}
	for _, cs := range sc.CollectorSched {
		switch cs.State {
		case logio.CollectorSlow:
			spec.CollectorSlowAt = cs.Start
		case logio.CollectorDown:
			spec.CollectorDownAt = cs.Start
		}
	}
	return spec
}

// Matrix returns the reduced, coverage-complete experiment list:
//   - every profile x every disk shape on the two asynchronous paths and the
//     two synchronous paths (disk-bound loggers)
//   - stdout logger paired with every collector failure mode, across profiles
func Matrix(outRoot string) []engine.Scenario {
	profiles := []string{"chatty", "quiet", "fatline", "highconcurrency"}
	disks := DiskDefs()
	collectors := CollectorDefs()
	loggers := LoggerDefs()

	var out []engine.Scenario
	for _, prof := range profiles {
		for _, dname := range []string{"healthy", "stutter", "throttle", "neighbor"} {
			for _, ldef := range loggers {
				// disk shapes matter for disk-backed loggers; collector shapes
				// matter only for stdout.
				cname := "normal"
				if ldef.Mode == logio.ModeStdout {
					if dname != "healthy" {
						continue // avoid redundant combinations
					}
					for _, cn := range []string{"slow", "down"} {
						sc := Build(prof+"_stdout-"+cn, outRoot+"/"+prof+"_stdout-"+cn,
							prof, disks["healthy"], collectors[cn], ldef)
						out = append(out, sc)
					}
				}
				sc := Build(prof+"_"+dname+"_"+ldef.Name, outRoot+"/"+prof+"_"+dname+"_"+ldef.Name,
					prof, disks[dname], collectors[cname], ldef)
				out = append(out, sc)
			}
		}
	}
	return out
}

// ThresholdSweep returns latency-throttle scenarios sweeping the injected disk
// latency from 1ms to 64ms, for one profile and one logger definition.
func ThresholdSweep(outRoot, profileName string, ldef LoggerDef) []engine.Scenario {
	latencies := []time.Duration{1, 2, 4, 8, 16, 32, 64}
	latenciesMS := make([]time.Duration, 0, len(latencies))
	for _, ms := range latencies {
		latenciesMS = append(latenciesMS, ms*time.Millisecond)
	}
	var out []engine.Scenario
	for _, lat := range latenciesMS {
		ddef := DiskDef{
			Name: "sweep-" + lat.String(),
			Phases: []disk.Phase{
				{Start: 0, Latency: 500 * time.Microsecond, BandwidthBytesPerSec: 200 * 1024 * 1024},
				{Start: 3 * time.Second, Latency: lat, BandwidthBytesPerSec: 10 * 1024 * 1024},
			},
		}
		name := profileName + "_sweep-" + lat.String() + "_" + ldef.Name
		out = append(out, Build(name, outRoot+"/"+name, profileName, ddef, CollectorDefs()["normal"], ldef))
	}
	return out
}

func mustProfile(name string) workload.Profile {
	for _, v := range workload.Presets() {
		if v.Name == name {
			return v
		}
	}
	return workload.Presets()["chatty"]
}
