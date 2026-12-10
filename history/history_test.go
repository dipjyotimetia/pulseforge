package history

import (
	"os"
	"path/filepath"
	"reflect"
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
