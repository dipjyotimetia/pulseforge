// Package history stores run summaries as JSONL and compares latency samples.
package history

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
)

// Record is one run summary appended to history.jsonl.
type Record struct {
	RunID      string
	AtUnixNano int64
	PlanDigest string
	ExitCode   int
	P99Nanos   int64
	Counters   map[string]uint64
	Samples    []float64
}

// Report is a comparison of a candidate run against a baseline.
type Report struct {
	CounterDelta map[string]int64
	P99Ratio     float64
	U            float64
	PValue       float64
	Ranked       bool
	Regression   bool
}

// Append writes rec as one JSON line at dir/history.jsonl.
func Append(dir string, rec Record) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "history.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetEscapeHTML(false)
	return enc.Encode(rec)
}

// List reads dir/history.jsonl in append order. Blank lines are ignored.
// A missing file is an empty history.
func List(dir string) ([]Record, error) {
	f, err := os.Open(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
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
	delta := map[string]int64{}
	seen := map[string]struct{}{}
	for k := range baseline.Counters {
		seen[k] = struct{}{}
	}
	for k := range candidate.Counters {
		seen[k] = struct{}{}
	}
	for k := range seen {
		delta[k] = int64(candidate.Counters[k]) - int64(baseline.Counters[k])
	}
	rep := Report{CounterDelta: delta}
	if baseline.P99Nanos > 0 {
		rep.P99Ratio = float64(candidate.P99Nanos) / float64(baseline.P99Nanos)
		if candidate.P99Nanos > baseline.P99Nanos && rep.P99Ratio-1 > threshold {
			rep.Regression = true
		}
	}
	rep.U, rep.PValue, rep.Ranked = mannWhitney(candidate.Samples, baseline.Samples)
	return rep
}

// mannWhitney scores candidate observations against baseline.
// U counts candidate wins plus half a tie. Both sides empty leaves U and p at 0
// and Ranked false. Any observation sets Ranked.
func mannWhitney(candidate, baseline []float64) (u, p float64, ranked bool) {
	if len(candidate) == 0 && len(baseline) == 0 {
		return 0, 0, false
	}
	ranked = true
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
	if n1 == 0 || n2 == 0 {
		return u, 1, true
	}
	n := n1 + n2
	mu := n1 * n2 / 2
	all := make([]float64, 0, len(candidate)+len(baseline))
	all = append(all, candidate...)
	all = append(all, baseline...)
	sort.Float64s(all)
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
