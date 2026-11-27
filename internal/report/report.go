// Package report assembles the run report: real engine measurements vs.
// predictor output, black-box verdicts, crash-loss comparisons and threshold
// sweep findings.
package report

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"

	"logsim/internal/crash"
	"logsim/internal/diagnose"
	"logsim/internal/engine"
	"logsim/internal/predict"
)

type RunRecord struct {
	ScenarioName string              `json:"scenario"`
	Actual       engine.Aggregate    `json:"actual"`
	Prediction   predict.Prediction  `json:"prediction"`
	Verdict      diagnose.Verdict    `json:"verdict"`
	Loss         engine.LossCounters `json:"loss"`
	Comparison   Comparison          `json:"comparison"`
	Result       *engine.Result      `json:"-"`
}

type Comparison struct {
	P99Ratio      float64 `json:"p99_ratio_actual_over_pred"`
	P50Ratio      float64 `json:"p50_ratio"`
	MeanLogRatio  float64 `json:"mean_log_ratio"`
	LogFractionOK bool    `json:"log_fraction_direction_ok"`
	WithinFactor2 bool    `json:"within_factor_2"`
	Notes         string  `json:"notes"`
}

type CrashRecord struct {
	Config        crash.Result `json:"actual"`
	PredictedMin  int64        `json:"predicted_loss_min"`
	PredictedMax  int64        `json:"predicted_loss_max"`
	ActualInRange bool         `json:"actual_in_pred_range"`
}

type ThresholdPoint struct {
	LatencyMS   int64   `json:"latency_ms"`
	P99US       int64   `json:"p99_us"`
	MeanLogUS   int64   `json:"mean_log_us"`
	LogFraction float64 `json:"log_fraction"`
	ViolatesSLO bool    `json:"violates_slo"`
}

type ThresholdSweepReport struct {
	Profile     string           `json:"profile"`
	Logger      string           `json:"logger"`
	SLOUS       int64            `json:"slo_us"`
	Points      []ThresholdPoint `json:"points"`
	FirstBreach int64            `json:"first_breach_latency_ms"` // 0 = never
}

type Document struct {
	Runs    []RunRecord            `json:"runs"`
	Crashes []CrashRecord          `json:"crashes,omitempty"`
	Sweeps  []ThresholdSweepReport `json:"sweeps,omitempty"`
	Summary Summary                `json:"summary"`
}

type Summary struct {
	TotalRuns      int     `json:"total_runs"`
	WithinFactor2  int     `json:"within_factor_2"`
	VerdictCorrect int     `json:"verdict_correct"`
	CrashInRange   int     `json:"crash_in_range"`
	MedianP99Ratio float64 `json:"median_p99_ratio"`
}

func Compare(agg engine.Aggregate, p predict.Prediction) Comparison {
	c := Comparison{}
	c.P99Ratio = safeRatio(agg.P99US, p.P99US)
	c.P50Ratio = safeRatio(agg.P50US, p.P50US)
	c.MeanLogRatio = safeRatio(agg.MeanLogUS, p.MeanLogUS)
	c.LogFractionOK = (agg.LogFraction > 0.1) == (p.LogFraction > 0.1)
	c.WithinFactor2 = inFactor2(c.P99Ratio) && inFactor2(c.P50Ratio) && inFactor2(c.MeanLogRatio)
	return c
}

func safeRatio(a, b int64) float64 {
	if b == 0 {
		if a == 0 {
			return 1
		}
		return 0 // predictor produced no samples; flagged as a miss, not Inf
	}
	return float64(a) / float64(b)
}

func inFactor2(r float64) bool {
	if math.IsInf(r, 0) || math.IsNaN(r) {
		return false
	}
	return r >= 0.5 && r <= 2.0
}

func (d *Document) Save(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "report.json"), b, 0o644)
}

// SaveRunResult persists one full engine result for the web UI. base is the
// scenario's own output directory; results land in base/runs/<name>.
func SaveRunResult(base string, name string, r *engine.Result) error {
	runDir := filepath.Join(base, "runs", name)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(runDir, "result.json"), b, 0o644)
}
