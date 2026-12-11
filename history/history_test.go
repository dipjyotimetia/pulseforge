package history

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestAppendList(t *testing.T) {
	dir := t.TempDir()
	a := Record{
		RunID: "a", AtUnixNano: 1, PlanDigest: "aa", ExitCode: 0, P99Nanos: 100,
		Counters: map[string]uint64{"ok": 3}, Samples: []float64{1, 2},
	}
	b := Record{
		RunID: "b", AtUnixNano: 2, PlanDigest: "bb", ExitCode: 1, P99Nanos: 120,
		Counters: map[string]uint64{"ok": 5, "err": 1}, Samples: []float64{3, 4},
	}
	if err := Append(dir, a); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "history.jsonl"), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := Append(dir, b); err != nil {
		t.Fatal(err)
	}
	got, err := List(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len %d", len(got))
	}
	if !reflect.DeepEqual(got[0], a) || !reflect.DeepEqual(got[1], b) {
		t.Fatalf("got %#v", got)
	}
}

func TestCompareRegression(t *testing.T) {
	base := Record{P99Nanos: 100, Counters: map[string]uint64{"ok": 2}, Samples: []float64{1, 2}}
	cand := Record{P99Nanos: 120, Counters: map[string]uint64{"ok": 5, "fail": 1}, Samples: []float64{3, 4}}
	rep := Compare(base, cand, 0.10)
	if !rep.Regression {
		t.Fatal("expected regression")
	}
	if rep.P99Ratio != float64(120)/float64(100) {
		t.Fatalf("ratio %v", rep.P99Ratio)
	}
	if rep.CounterDelta["ok"] != 3 || rep.CounterDelta["fail"] != 1 {
		t.Fatalf("delta %v", rep.CounterDelta)
	}
	if rep.U != 4 || !rep.Ranked {
		t.Fatalf("U %v ranked %v p %v", rep.U, rep.Ranked, rep.PValue)
	}
	if rep.PValue < 0 || rep.PValue > 1 {
		t.Fatalf("p %v", rep.PValue)
	}
	equal := Compare(base, Record{P99Nanos: 100}, 0.10)
	if equal.Regression {
		t.Fatal("equal p99 is not a regression")
	}
	def := Compare(base, cand, 0)
	if !def.Regression {
		t.Fatal("default threshold should flag 20%")
	}
	zero := Compare(Record{P99Nanos: 0}, cand, 0.10)
	if zero.Regression || zero.P99Ratio != 0 {
		t.Fatalf("zero baseline %+v", zero)
	}
	empty := Compare(Record{}, Record{}, 0.10)
	if empty.Ranked || empty.U != 0 || empty.PValue != 0 {
		t.Fatalf("empty %+v", empty)
	}
}

func TestListErrors(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T) string
		wantN   int
		wantErr bool
	}{
		{"missing dir", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nope") }, 0, true},
		{"not a dir", func(t *testing.T) string {
			p := filepath.Join(t.TempDir(), "f")
			writeFile(t, p, "")
			return p
		}, 0, true},
		{"no history file", func(t *testing.T) string { return t.TempDir() }, 0, false},
		{"bad json", func(t *testing.T) string {
			d := t.TempDir()
			writeFile(t, filepath.Join(d, "history.jsonl"), "{\"RunID\":\"a\"}\n{not json\n")
			return d
		}, 0, true},
		{"blank lines", func(t *testing.T) string {
			d := t.TempDir()
			writeFile(t, filepath.Join(d, "history.jsonl"), " \t\r\n{\"RunID\":\"a\"}\n\n")
			return d
		}, 1, false},
		{"history is a directory", func(t *testing.T) string {
			d := t.TempDir()
			if err := os.Mkdir(filepath.Join(d, "history.jsonl"), 0o755); err != nil {
				t.Fatal(err)
			}
			return d
		}, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := List(tt.setup(t))
			if (err != nil) != tt.wantErr {
				t.Fatalf("List() error = %v, wantErr %v", err, tt.wantErr)
			}
			if len(got) != tt.wantN {
				t.Fatalf("List() = %d records, want %d", len(got), tt.wantN)
			}
		})
	}
}

func TestAppendErrors(t *testing.T) {
	d := t.TempDir()
	file := filepath.Join(d, "f")
	writeFile(t, file, "")
	if err := Append(filepath.Join(file, "sub"), Record{}); err == nil {
		t.Fatal("Append under a file: want an error")
	}
	if err := os.Mkdir(filepath.Join(d, "h"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(d, "h", "history.jsonl"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Append(filepath.Join(d, "h"), Record{}); err == nil {
		t.Fatal("Append over a directory: want an error")
	}
}

func TestAppendKeepsHTML(t *testing.T) {
	d := t.TempDir()
	if err := Append(d, Record{RunID: "<a&b>"}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(d, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"RunID":"<a&b>"`) {
		t.Fatalf("HTML was escaped: %s", raw)
	}
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestWorstP99(t *testing.T) {
	tests := []struct {
		name string
		m    map[string]MetricStats
		want int64
	}{
		{"nil", nil, 0},
		{"one", map[string]MetricStats{"a": {P99Nanos: 5}}, 5},
		{"max", map[string]MetricStats{"a": {P99Nanos: 5}, "b": {P99Nanos: 9}, "c": {P99Nanos: 1}}, 9},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := WorstP99(tt.m); got != tt.want {
				t.Fatalf("WorstP99() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestCounterDelta(t *testing.T) {
	tests := []struct {
		name      string
		base, can map[string]uint64
		want      map[string]int64
	}{
		{"both nil", nil, nil, map[string]int64{}},
		{"only baseline", map[string]uint64{"a": 3}, nil, map[string]int64{"a": -3}},
		{"only candidate", nil, map[string]uint64{"b": 2}, map[string]int64{"b": 2}},
		{"shared", map[string]uint64{"a": 3, "c": 1}, map[string]uint64{"a": 5, "b": 1}, map[string]int64{"a": 2, "b": 1, "c": -1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := counterDelta(tt.base, tt.can); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("counterDelta() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCompareMetrics(t *testing.T) {
	tests := []struct {
		name       string
		base, cand map[string]MetricStats
		threshold  float64
		wantRatio  float64
		wantRatios map[string]float64
		wantReg    bool
	}{
		{
			name:       "worst ratio wins",
			base:       map[string]MetricStats{"a": {P99Nanos: 100}, "b": {P99Nanos: 100}},
			cand:       map[string]MetricStats{"a": {P99Nanos: 105}, "b": {P99Nanos: 150}},
			threshold:  0.10,
			wantRatio:  1.5,
			wantRatios: map[string]float64{"a": 1.05, "b": 1.5},
			wantReg:    true,
		},
		{
			name:       "inside threshold",
			base:       map[string]MetricStats{"a": {P99Nanos: 100}},
			cand:       map[string]MetricStats{"a": {P99Nanos: 105}},
			threshold:  0.10,
			wantRatio:  1.05,
			wantRatios: map[string]float64{"a": 1.05},
		},
		{
			name:       "faster",
			base:       map[string]MetricStats{"a": {P99Nanos: 100}},
			cand:       map[string]MetricStats{"a": {P99Nanos: 50}},
			wantRatio:  0.5,
			wantRatios: map[string]float64{"a": 0.5},
		},
		{
			// No shared metric with a baseline p99: falls back to the
			// single p99 fields, which are zero here.
			name:       "no shared metric",
			base:       map[string]MetricStats{"a": {P99Nanos: 100}, "z": {P99Nanos: 0}},
			cand:       map[string]MetricStats{"b": {P99Nanos: 100}, "z": {P99Nanos: 10}},
			wantRatios: map[string]float64{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rep := Compare(Record{Metrics: tt.base}, Record{Metrics: tt.cand}, tt.threshold)
			if rep.P99Ratio != tt.wantRatio || rep.Regression != tt.wantReg {
				t.Fatalf("ratio %v regression %v; want %v %v", rep.P99Ratio, rep.Regression, tt.wantRatio, tt.wantReg)
			}
			if !reflect.DeepEqual(rep.MetricRatios, tt.wantRatios) {
				t.Fatalf("MetricRatios = %v, want %v", rep.MetricRatios, tt.wantRatios)
			}
		})
	}
}

func TestMannWhitney(t *testing.T) {
	tests := []struct {
		name       string
		cand, base []float64
		wantU      float64
		wantP      float64
		wantRanked bool
	}{
		{"empty candidate", nil, []float64{1}, 0, 0, false},
		{"empty baseline", []float64{1}, nil, 0, 0, false},
		{"all tied", []float64{1, 1}, []float64{1, 1}, 2, 1, true},
		{"single pair, candidate wins", []float64{2}, []float64{1}, 1, 0.31731050786291404, true},
		{"identical spread", []float64{1, 2, 3}, []float64{1, 2, 3}, 4.5, 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, p, ranked := mannWhitney(tt.cand, tt.base)
			if u != tt.wantU || ranked != tt.wantRanked || math.Abs(p-tt.wantP) > 1e-12 {
				t.Fatalf("mannWhitney() = %v, %v, %v; want %v, %v, %v", u, p, ranked, tt.wantU, tt.wantP, tt.wantRanked)
			}
		})
	}
}

func TestBytesTrimSpace(t *testing.T) {
	tests := map[string]string{"": "", "  ": "", "\t a \r": "a", "a b": "a b", "\va\v": "\va\v"}
	for in, want := range tests {
		if got := string(bytesTrimSpace([]byte(in))); got != want {
			t.Errorf("bytesTrimSpace(%q) = %q, want %q", in, got, want)
		}
	}
}
