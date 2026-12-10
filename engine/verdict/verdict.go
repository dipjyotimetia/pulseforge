package verdict

import (
	"bytes"
	"encoding/json"
	"sort"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

// Gate is a validity limit on one counter signal.
type Gate struct {
	Comparison string
	Limit      float64
}

// Input is a finished run plus the gates and objective plan to judge.
type Input struct {
	Plan       *planv0.Plan
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	Gates      map[string]Gate
}

// Report is the validity-then-objective verdict.
// Exit codes: 0 pass, 1 objective fail, 2 invalid, 3 tool error.
type Report struct {
	Validity      []evidencev0.ValidityRecord
	Objectives    []evidencev0.ObjectiveRecord
	ExitCode      int
	Invalid       bool
	ObjectiveFail bool
}

// Evaluate judges validity gates first, then objective thresholds.
// A failed validity gate forces exit code 2 even when an objective also fails.
// An unknown objective statistic forces exit code 3 when validity passed.
func Evaluate(in Input) Report {
	validity := make([]evidencev0.ValidityRecord, 0)
	signals := make([]string, 0, len(in.Gates))
	for sig := range in.Gates {
		signals = append(signals, sig)
	}
	sort.Strings(signals)

	invalid := false
	for _, sig := range signals {
		g := in.Gates[sig]
		observed := float64(in.Counters[sig])
		cmp := normalizeComparison(g.Comparison)
		passed := compare(cmp, observed, g.Limit)
		if !passed {
			invalid = true
		}
		validity = append(validity, evidencev0.ValidityRecord{
			Signal:     sig,
			Observed:   observed,
			Limit:      g.Limit,
			Comparison: cmp,
			Passed:     passed,
		})
	}

	objectives := make([]evidencev0.ObjectiveRecord, 0)
	objectiveFail := false
	toolError := false
	var thresholds []*planv0.Threshold
	if in.Plan != nil {
		thresholds = in.Plan.GetThresholds()
	}
	for i := range thresholds {
		th := thresholds[i]
		if th == nil {
			toolError = true
			continue
		}
		key, keyOK := metricKey(in.Plan, th.GetMetricId())
		cmp := normalizeComparison(th.GetComparison())
		stat := th.GetStatistic()
		if !keyOK {
			toolError = true
			objectives = append(objectives, evidencev0.ObjectiveRecord{
				ThresholdId: uint32(i),
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		var observed float64
		switch stat {
		case "count":
			observed = float64(in.Counters[key])
		case "p99":
			var h *hdr.Histogram
			if in.Histograms != nil {
				h = in.Histograms[key]
			}
			observed = float64(iev.Percentile(h, 99))
		default:
			toolError = true
			objectives = append(objectives, evidencev0.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   key,
				Statistic:   stat,
				Observed:    0,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		passed := compare(cmp, observed, th.GetLimit())
		if !passed {
			objectiveFail = true
		}
		objectives = append(objectives, evidencev0.ObjectiveRecord{
			ThresholdId: uint32(i),
			MetricKey:   key,
			Statistic:   stat,
			Observed:    observed,
			Limit:       th.GetLimit(),
			Comparison:  cmp,
			Passed:      passed,
		})
	}

	exit := 0
	switch {
	case invalid:
		exit = 2
	case toolError:
		exit = 3
	case objectiveFail:
		exit = 1
	}
	return Report{
		Validity:      validity,
		Objectives:    objectives,
		ExitCode:      exit,
		Invalid:       invalid,
		ObjectiveFail: objectiveFail,
	}
}

func metricKey(plan *planv0.Plan, id uint32) (string, bool) {
	if plan == nil || int(id) >= len(plan.GetMetrics()) {
		return "", false
	}
	m := plan.Metrics[id]
	if m == nil {
		return "", false
	}
	return m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure(), true
}

func normalizeComparison(s string) string {
	switch s {
	case "<=", "lte":
		return "lte"
	case "<", "lt":
		return "lt"
	case ">=", "gte":
		return "gte"
	case ">", "gt":
		return "gt"
	default:
		return s
	}
}

func compare(op string, observed, limit float64) bool {
	switch op {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	default:
		return false
	}
}

type summaryDoc struct {
	SchemaVersion string                       `json:"schema_version"`
	ExitCode      int                          `json:"exit_code"`
	Invalid       bool                         `json:"invalid"`
	ObjectiveFail bool                         `json:"objective_fail"`
	Validity      []evidencev0.ValidityRecord  `json:"validity"`
	Objectives    []evidencev0.ObjectiveRecord `json:"objectives"`
}

// SummaryJSON is a byte-stable evidence/v0 summary for CI parsers.
func (r Report) SummaryJSON() ([]byte, error) {
	validity := r.Validity
	if validity == nil {
		validity = []evidencev0.ValidityRecord{}
	}
	objectives := r.Objectives
	if objectives == nil {
		objectives = []evidencev0.ObjectiveRecord{}
	}
	doc := summaryDoc{
		SchemaVersion: "evidence/v0",
		ExitCode:      r.ExitCode,
		Invalid:       r.Invalid,
		ObjectiveFail: r.ObjectiveFail,
		Validity:      validity,
		Objectives:    objectives,
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
