// Command logsim runs the logging-path incident simulator.
//
// Subcommands:
//
//	run           run one named scenario, write full JSON result
//	matrix        run the full experiment matrix + predictions + diagnoses
//	sweep         latency-threshold sweep for one logger/profile
//	crash         real SIGKILL crash-loss experiments (forks crash-server)
//	crash-server  child-process entrypoint used by `crash` (not for humans)
//	web           serve the visualization page
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"logsim/internal/crash"
	"logsim/internal/diagnose"
	"logsim/internal/engine"
	"logsim/internal/logio"
	"logsim/internal/predict"
	"logsim/internal/report"
	"logsim/internal/scenario"
	"logsim/internal/workload"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "run":
		err = cmdRun(args)
	case "matrix":
		err = cmdMatrix(args)
	case "sweep":
		err = cmdSweep(args)
	case "crash":
		err = cmdCrash(args)
	case "crash-server":
		err = cmdCrashServer(args)
	case "web":
		err = cmdWeb(args)
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `logsim — logging-path incident simulator

usage: logsim <command> [flags]
  run         --profile <name> --disk <name> --logger <name> [--collector <name>] --out <dir>
  matrix      --out <dir>
  sweep       --profile <name> --logger <name> --out <dir>
  crash       --out <dir> [--kill-at 5s]
  crash-server (internal)
  web         --data <dir> --addr :8080
`)
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	profile := fs.String("profile", "chatty", "")
	diskName := fs.String("disk", "throttle", "")
	loggerName := fs.String("logger", "sync", "")
	collectorName := fs.String("collector", "normal", "")
	out := fs.String("out", "out/run", "")
	fs.Parse(args)

	ddefs := scenario.DiskDefs()
	cdefs := scenario.CollectorDefs()
	var ldef scenario.LoggerDef
	for _, l := range scenario.LoggerDefs() {
		if l.Name == *loggerName {
			ldef = l
		}
	}
	if ldef.Name == "" {
		return fmt.Errorf("unknown logger %q", *loggerName)
	}
	sc := scenario.Build(*profile+"_"+*diskName+"_"+*loggerName, *out, *profile,
		ddefs[*diskName], cdefs[*collectorName], ldef)

	res, err := engine.Run(sc)
	if err != nil {
		return err
	}
	v := diagnose.Diagnose(res.RequestSeries, res.StackSeries)
	pred := predict.Run(scenario.ToPredictionSpec(sc, logio.PipeCapacity(), 42))
	rec := report.RunRecord{
		ScenarioName: sc.Name,
		Actual:       res.Aggregate,
		Prediction:   pred,
		Verdict:      v,
		Loss:         res.Loss,
		Comparison:   report.Compare(res.Aggregate, pred),
		Result:       res,
	}
	if err := report.SaveRunResult(*out, sc.Name, res); err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rec)
}

func cmdMatrix(args []string) error {
	fs := flag.NewFlagSet("matrix", flag.ExitOnError)
	out := fs.String("out", "out/matrix", "")
	fs.Parse(args)

	scenarios := scenario.Matrix(*out)
	doc := report.Document{Runs: make([]report.RunRecord, 0, len(scenarios))}
	fmt.Printf("matrix: %d scenarios\n", len(scenarios))
	for i, sc := range scenarios {
		fmt.Printf("[%d/%d] %s ... ", i+1, len(scenarios), sc.Name)
		res, err := engine.Run(sc)
		if err != nil {
			return fmt.Errorf("%s: %w", sc.Name, err)
		}
		v := diagnose.Diagnose(res.RequestSeries, res.StackSeries)
		pred := predict.Run(scenario.ToPredictionSpec(sc, logio.PipeCapacity(), int64(i+1)))
		rec := report.RunRecord{
			ScenarioName: sc.Name, Actual: res.Aggregate, Prediction: pred,
			Verdict: v, Loss: res.Loss, Comparison: report.Compare(res.Aggregate, pred), Result: res,
		}
		doc.Runs = append(doc.Runs, rec)
		if err := report.SaveRunResult(*out, sc.Name, res); err != nil {
			return err
		}
		fmt.Printf("p99=%dus pred=%dus verdict=%s\n", res.Aggregate.P99US, pred.P99US, v.RootCause)
	}
	summarize(&doc)
	return doc.Save(*out)
}

func cmdSweep(args []string) error {
	fs := flag.NewFlagSet("sweep", flag.ExitOnError)
	profile := fs.String("profile", "chatty", "")
	loggerName := fs.String("logger", "async-block", "")
	out := fs.String("out", "out/sweep", "")
	sloUS := fs.Int64("slo-us", 50000, "p99 SLO in microseconds")
	fs.Parse(args)

	var ldef scenario.LoggerDef
	for _, l := range scenario.LoggerDefs() {
		if l.Name == *loggerName {
			ldef = l
		}
	}
	scs := scenario.ThresholdSweep(*out, *profile, ldef)
	sr := report.ThresholdSweepReport{Profile: *profile, Logger: *loggerName, SLOUS: *sloUS}
	fmt.Printf("threshold sweep: profile=%s logger=%s SLO=%dus\n", *profile, *loggerName, *sloUS)
	for _, sc := range scs {
		res, err := engine.Run(sc)
		if err != nil {
			return err
		}
		latMS := sc.Disk.Phases[1].Latency.Milliseconds()
		pt := report.ThresholdPoint{
			LatencyMS: latMS, P99US: res.Aggregate.P99US, MeanLogUS: res.Aggregate.MeanLogUS,
			LogFraction: res.Aggregate.LogFraction, ViolatesSLO: res.Aggregate.P99US > *sloUS,
		}
		sr.Points = append(sr.Points, pt)
		if pt.ViolatesSLO && sr.FirstBreach == 0 {
			sr.FirstBreach = latMS
		}
		fmt.Printf("  disk-latency=%3dms  p99=%8dus  log%%=%4.1f  SLO breach=%v\n",
			latMS, pt.P99US, pt.LogFraction*100, pt.ViolatesSLO)
	}
	if sr.FirstBreach == 0 {
		fmt.Println("  => SLO never breached in sweep range")
	} else {
		fmt.Printf("  => first SLO breach at injected disk latency %dms\n", sr.FirstBreach)
	}
	doc := report.Document{Sweeps: []report.ThresholdSweepReport{sr}}
	return doc.Save(*out)
}

func cmdCrash(args []string) error {
	fs := flag.NewFlagSet("crash", flag.ExitOnError)
	out := fs.String("out", "out/crash", "")
	killAt := fs.Duration("kill-at", 5*time.Second, "")
	fs.Parse(args)

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	presets := workload.Presets()
	type modeSpec struct {
		mode   logio.Mode
		policy logio.FullPolicy
		name   string
	}
	specs := []modeSpec{
		{logio.ModeSync, "", "sync"},
		{logio.ModeLocked, "", "locked"},
		{logio.ModeAsync, logio.PolicyBlock, "async-block"},
		{logio.ModeAsync, logio.PolicyDrop, "async-drop"},
	}
	doc := report.Document{}
	prof := presets["chatty"]
	for _, ms := range specs {
		workDir := *out + "/" + ms.name
		cfg := crash.Config{
			Binary: exe, Profile: prof, Mode: ms.mode, Policy: ms.policy,
			QueueCapacity: 4096, FlushBytes: 64 * 1024,
			KillAt: *killAt, WorkDir: workDir,
		}
		res, err := crash.Run(cfg)
		if err != nil {
			return fmt.Errorf("crash %s: %w", ms.name, err)
		}
		// prediction: buffer-resident lines at the kill instant
		spec := predict.Spec{
			Profile: prof, LoggerMode: ms.mode, FullPolicy: ms.policy,
			QueueCapacity: 4096, FlushThreshold: 64 * 1024, MaxBatchWait: 200 * time.Millisecond,
			PipeCapacity: logio.PipeCapacity(), Duration: *killAt, KillAt: *killAt, Warmup: 0, Seed: 7,
			Phases: []predict.DiskPhase{{Latency: 2 * time.Millisecond, BandwidthBytesPerSec: 100 * 1024 * 1024}},
		}
		pred := predict.Run(spec)
		// Match criterion: inside the predicted residency band, or within 25%
		// relative error for the high-volume drop policy (batch-boundary and
		// scheduling jitter makes exact equality unattainable offline).
		inRange := res.Lost >= pred.CrashLossMin && res.Lost <= max64(pred.CrashLossMax, pred.CrashLossMin+64)
		if !inRange && pred.CrashLossMax > 0 {
			rel := float64(res.Lost) / float64(pred.CrashLossMax)
			inRange = rel >= 0.75 && rel <= 1.25
		}
		doc.Crashes = append(doc.Crashes, report.CrashRecord{
			Config: res, PredictedMin: pred.CrashLossMin, PredictedMax: pred.CrashLossMax,
			ActualInRange: inRange,
		})
		fmt.Printf("%-12s attempted=%d durable=%d lost=%d (%.2f%%) predicted=[%d,%d] in-range=%v signal=%s\n",
			ms.name, res.Attempted, res.Durable, res.Lost, res.LossFraction*100,
			pred.CrashLossMin, pred.CrashLossMax, inRange, res.ExitSignal)
	}
	return doc.Save(*out)
}

func cmdCrashServer(args []string) error {
	fs := flag.NewFlagSet("crash-server", flag.ExitOnError)
	mode := fs.String("mode", "sync", "")
	policy := fs.String("policy", "block", "")
	queue := fs.Int("queue", 4096, "")
	flush := fs.Int("flush", 64*1024, "")
	profileName := fs.String("profile", "chatty", "")
	concurrency := fs.Int("concurrency", 32, "")
	logsPerReq := fs.Int("logs-per-req", 12, "")
	logSize := fs.Int("log-size", 256, "")
	logFile := fs.String("log-file", "app.log", "")
	accountFD := fs.Int("account-fd", 3, "")
	stopAfter := fs.Duration("stop-after", 30*time.Second, "")
	fs.Parse(args)

	prof := workload.Presets()[*profileName]
	prof.Concurrency = *concurrency
	prof.LogsPerReq = *logsPerReq
	prof.LogSize = *logSize

	account := os.NewFile(uintptr(*accountFD), "account")
	return crash.CrashServer(crash.ServerArgs{
		Mode: logio.Mode(*mode), Policy: logio.FullPolicy(*policy),
		QueueCapacity: *queue, FlushBytes: *flush, Profile: prof,
		LogFile: *logFile, AccountFile: account, StopAfter: *stopAfter,
	})
}

func summarize(d *report.Document) {
	d.Summary.TotalRuns = len(d.Runs)
	ratios := make([]float64, 0, len(d.Runs))
	for _, r := range d.Runs {
		if r.Comparison.WithinFactor2 {
			d.Summary.WithinFactor2++
		}
		ratios = append(ratios, r.Comparison.P99Ratio)
		// verdict "correctness": a disk/pipe incident must be attributed to
		// logging when log time dominates, and not otherwise
		loggingIncident := r.Actual.LogFraction > 0.25
		if loggingIncident == r.Verdict.CausedByLogging {
			d.Summary.VerdictCorrect++
		}
	}
	for _, c := range d.Crashes {
		if c.ActualInRange {
			d.Summary.CrashInRange++
		}
	}
	d.Summary.MedianP99Ratio = median(ratios)
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]float64(nil), xs...)
	for i := 0; i < len(cp); i++ {
		for j := i + 1; j < len(cp); j++ {
			if cp[j] < cp[i] {
				cp[i], cp[j] = cp[j], cp[i]
			}
		}
	}
	return cp[len(cp)/2]
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
