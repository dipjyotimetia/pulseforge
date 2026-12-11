package run

import (
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/interp"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
)

func TestPhaseKeyNames(t *testing.T) {
	if got := PhaseSeries("dns"); got != "phase_nano:dns" {
		t.Fatal(got)
	}
	if got := PhaseStepSeries("dns", "browse", "get"); got != "phase_nano:dns:browse.get" {
		t.Fatal(got)
	}
	if s, r := ScenarioBytesKeys("browse"); s != "bytes.browse.sent" || r != "bytes.browse.received" {
		t.Fatal(s, r)
	}
}

func TestOpKeyTable(t *testing.T) {
	plan := compileYAML(t, phasePlan)
	tbl := newOpKeyTable(plan, scenarioNames(plan))
	var get *planv0.Step
	for st, info := range stepInfos(plan) {
		if info.name == "get" {
			get = st
		}
	}
	k := tbl.forOp(0, get)
	if k.canon[opmeta.PhaseIndex("tls")] != "phase_nano:tls:browse.get" || k.sent != "bytes.browse.sent" {
		t.Fatalf("keys %+v", k)
	}
	if tbl.forOp(0, get) != k {
		t.Fatal("prebuilt keys not reused")
	}
	// An op outside the table (no plan step) gets keys built on first use.
	late := tbl.forOp(1, nil)
	if late.canon[0] != "phase_nano:blocked:pay.unknown" || tbl.forOp(1, nil) != late {
		t.Fatalf("late keys %+v", late)
	}
	// A step whose series would not fit a bundle file name keeps only the
	// run-wide series.
	long := newOpKeys(strings.Repeat("s", 200), strings.Repeat("t", 60))
	op := interp.OpSample{Phases: opmeta.PhasesFrom(map[string]int64{"dns": 5000, "rtt": 9000}), BytesSent: 3}
	rec := record.New()
	rec.Update(func(tx record.Tx) { recordPhasesAndBytes(tx, long, &op) })
	hs := rec.Histograms()
	if len(hs) != 2 || hs["phase_nano:dns"] == nil || hs["phase_nano:rtt"] == nil {
		t.Fatalf("histograms %v", keysOf(hs))
	}
	if rec.Counters()["bytes."+strings.Repeat("s", 200)+".sent"] != 3 {
		t.Fatalf("counters %v", rec.Counters())
	}
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func BenchmarkRecordPhasesAndBytes(b *testing.B) {
	k := newOpKeys("browse", "get")
	op := interp.OpSample{BytesSent: 10, BytesRecv: 20, Phases: opmeta.PhasesFrom(map[string]int64{
		"blocked": 1, "dns": 2, "connect": 3, "tls": 4, "sending": 5, "waiting": 6, "receiving": 7,
	})}
	rec := record.New()
	b.ReportAllocs()
	for b.Loop() {
		rec.Update(func(tx record.Tx) { recordPhasesAndBytes(tx, k, &op) })
	}
}
