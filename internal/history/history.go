// Package history stores run summaries as JSONL and compares latency samples.
package history

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
)

// Record is one run summary appended to history.jsonl.
type Record struct {
	RunID      string
	AtUnixNano int64
	PlanDigest string
	ExitCode   int
	// P99Nanos is the worst p99 across the run's plan metrics. Records
	// written before Metrics existed hold the p99 of one series only.
	P99Nanos int64
	Counters map[string]uint64
	Samples  []float64
	// Scenario is the plan name; Verdict is PASS, FAIL, INVALID or ERROR.
	Scenario string `json:",omitempty"`
	Verdict  string `json:",omitempty"`
	// Metrics holds each plan metric's latency and rate.
	Metrics map[string]MetricStats `json:",omitempty"`
	// RateWindow names the window the metrics' RatePerS are over: "send"
	// (start to the hard end) or "" for records written before send
	// windows, or whose run knew only its collection window (the
	// graceful drain included, so their rates read lower).
	RateWindow string `json:",omitempty"`
}

// RateWindowSend is Record.RateWindow for rates over the send window.
const RateWindowSend = "send"

// MetricStats is one metric series in a history record.
type MetricStats struct {
	NoSamples bool `json:",omitempty"`
	P50Nanos  int64
	P95Nanos  int64
	P99Nanos  int64
	Count     uint64
	Errors    uint64
	RatePerS  float64
}

// WorstP99 is the largest p99 across metrics, or 0.
func WorstP99(m map[string]MetricStats) int64 {
	var worst int64
	for _, s := range m {
		worst = max(worst, s.P99Nanos)
	}
	return worst
}

// Report is a comparison of a candidate run against a baseline.
type Report struct {
	CounterDelta map[string]int64
	// P99Ratio is candidate/baseline p99: the worst ratio across the
	// metrics both runs have, or the single-p99 ratio of older records.
	P99Ratio float64
	// MetricRatios is candidate/baseline p99 per shared metric.
	MetricRatios map[string]float64
	U            float64
	PValue       float64
	Ranked       bool
	Regression   bool
}

// Append writes rec as one JSON line at dir/history.jsonl.
func Append(dir string, rec Record) (err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "history.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	enc := json.NewEncoder(f)
	enc.SetEscapeHTML(false)
	return enc.Encode(rec)
}

// List reads dir/history.jsonl in append order. Blank lines are ignored.
// A directory without the file is an empty history; a missing directory
// is an error (a mistyped path must not read as "no runs").
func List(dir string) ([]Record, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("history: %s is not a directory", dir)
	}
	f, err := os.Open(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	return readRecords(f)
}

// readRecords decodes one Record per non-blank line.
func readRecords(r io.Reader) ([]Record, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 10<<20)
	var out []Record
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytesTrimSpace(line)) == 0 {
			continue
		}
		var rec Record
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func bytesTrimSpace(b []byte) []byte {
	i, j := 0, len(b)
	for i < j && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r') {
		i++
	}
	for j > i && (b[j-1] == ' ' || b[j-1] == '\t' || b[j-1] == '\r') {
		j--
	}
	return b[i:j]
}

// Compare reports counter deltas, the p99 ratio, and a Mann-Whitney test.
// threshold 0 means 0.10. Regression is set when the candidate p99 exceeds
// the baseline by more than that fraction. A zero baseline p99 yields ratio 0
// and does not set Regression.
func Compare(baseline, candidate Record, threshold float64) Report {
	if threshold == 0 {
		threshold = 0.10
	}
	rep := Report{CounterDelta: counterDelta(baseline.Counters, candidate.Counters)}
	if len(baseline.Metrics) > 0 && len(candidate.Metrics) > 0 {
		rep.MetricRatios = map[string]float64{}
		for k, b := range baseline.Metrics {
			c, ok := candidate.Metrics[k]
			if !ok || c.NoSamples || b.P99Nanos <= 0 {
				continue
			}
			r := float64(c.P99Nanos) / float64(b.P99Nanos)
			rep.MetricRatios[k] = r
			if r > rep.P99Ratio {
				rep.P99Ratio = r
			}
			if c.P99Nanos > b.P99Nanos && r-1 > threshold {
				rep.Regression = true
			}
		}
		if len(rep.MetricRatios) > 0 {
			rep.U, rep.PValue, rep.Ranked = mannWhitney(candidate.Samples, baseline.Samples)
			return rep
		}
	}
	if baseline.P99Nanos > 0 {
		rep.P99Ratio = float64(candidate.P99Nanos) / float64(baseline.P99Nanos)
		if candidate.P99Nanos > baseline.P99Nanos && rep.P99Ratio-1 > threshold {
			rep.Regression = true
		}
	}
	rep.U, rep.PValue, rep.Ranked = mannWhitney(candidate.Samples, baseline.Samples)
	return rep
}

// counterDelta is candidate minus baseline for every counter either has.
func counterDelta(baseline, candidate map[string]uint64) map[string]int64 {
	delta := make(map[string]int64, max(len(baseline), len(candidate)))
	for k, b := range baseline {
		delta[k] = int64(candidate[k]) - int64(b)
	}
	for k, c := range candidate {
		if _, ok := baseline[k]; !ok {
			delta[k] = int64(c)
		}
	}
	return delta
}

// mannWhitney scores candidate observations against baseline.
// U counts candidate wins plus half a tie. Both sides empty leaves U and p at 0
// and Ranked false. Any observation sets Ranked.
func mannWhitney(candidate, baseline []float64) (u, p float64, ranked bool) {
	if len(candidate) == 0 || len(baseline) == 0 {
		return 0, 0, false
	}
	for _, c := range candidate {
		for _, b := range baseline {
			switch {
			case c > b:
				u += 1
			case c == b:
				u += 0.5
			}
		}
	}
	n1 := float64(len(candidate))
	n2 := float64(len(baseline))
	n := n1 + n2
	mu := n1 * n2 / 2
	all := make([]float64, 0, len(candidate)+len(baseline))
	all = append(all, candidate...)
	all = append(all, baseline...)
	slices.Sort(all)
	var tieSum float64
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && all[j] == all[i] {
			j++
		}
		t := float64(j - i)
		if t > 1 {
			tieSum += t*t*t - t
		}
		i = j
	}
	variance := (n1 * n2 / 12) * ((n + 1) - tieSum/(n*(n-1)))
	if variance <= 0 || math.IsNaN(variance) {
		if u == mu {
			return u, 1, true
		}
		return u, 0, true
	}
	z := (u - mu) / math.Sqrt(variance)
	p = math.Erfc(math.Abs(z) / math.Sqrt2)
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	return u, p, true
}
