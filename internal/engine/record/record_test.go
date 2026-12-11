package record

import (
	"runtime"
	"sync"
	"testing"
	"time"

	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func TestMergeEightEqualsSerial(t *testing.T) {
	const (
		n       = 800
		workers = 8
		series  = "op.latency_nano"
	)
	serial := New()
	parts := make([]*Recorder, workers)
	for i := range parts {
		parts[i] = New()
		parts[i].SetGauge("load", float64(i))
	}
	serial.SetGauge("load", float64(workers-1))

	for i := 0; i < n; i++ {
		v := int64(1_000_000 + (i%100)*50_000)
		serial.Observe(series, v)
		serial.Add("ops", 1)
		parts[i%workers].Observe(series, v)
		parts[i%workers].Add("ops", 1)
		if i%11 == 0 {
			serial.Add("errors", 1)
			parts[i%workers].Add("errors", 1)
		}
	}

	merged := Merge(parts...)
	if merged.Gauges()["load"] != serial.Gauges()["load"] {
		t.Fatalf("gauge max %v != serial %v", merged.Gauges()["load"], serial.Gauges()["load"])
	}
	sc, mc := serial.Counters(), merged.Counters()
	if len(sc) != len(mc) {
		t.Fatalf("counter keys %d != %d", len(mc), len(sc))
	}
	for k, v := range sc {
		if mc[k] != v {
			t.Fatalf("counter %s merged %d != serial %d", k, mc[k], v)
		}
	}
	sh := serial.Histograms()[series]
	mh := merged.Histograms()[series]
	if sh == nil || mh == nil {
		t.Fatal("missing histogram")
	}
	if sh.TotalCount() != mh.TotalCount() {
		t.Fatalf("histogram count %d != %d", mh.TotalCount(), sh.TotalCount())
	}
	sp := iev.Percentile(sh, 99)
	mp := iev.Percentile(mh, 99)
	if sp != mp {
		t.Fatalf("p99 merged %d != serial %d", mp, sp)
	}
}

func TestNotesMoveSignals(t *testing.T) {
	r := New()
	r.NoteMiss("drop")
	if r.Counters()["missed_arrival"] != 1 || r.Counters()["missed_arrival.drop"] != 1 {
		t.Fatalf("miss counters: %#v", r.Counters())
	}
	r.NoteLag(2_000_000)
	if r.Counters()["scheduler_lag_samples"] != 1 {
		t.Fatalf("lag samples: %#v", r.Counters())
	}
	if r.Histograms()["scheduler_lag_nano"] == nil || r.Histograms()["scheduler_lag_nano"].TotalCount() != 1 {
		t.Fatal("scheduler lag histogram")
	}
	beforeC := len(r.Counters())
	r.NoteCreditStarvation()
	if r.Counters()["credit_starvation"] != 1 || len(r.Counters()) <= beforeC {
		t.Fatalf("credit starvation: %#v", r.Counters())
	}
	r.NoteSocketError()
	if r.Counters()["socket_errors"] != 1 {
		t.Fatalf("socket errors: %#v", r.Counters())
	}
	if len(r.Gauges()) != 0 {
		t.Fatal("gauges set before pressure")
	}
	r.NoteFDPressure(42)
	if r.Gauges()["fd_pressure"] != 42 {
		t.Fatalf("fd gauge: %#v", r.Gauges())
	}
	r.NotePortPressure(1000)
	if r.Gauges()["port_pressure"] != 1000 {
		t.Fatalf("port gauge: %#v", r.Gauges())
	}
}

func TestSampleCPU(t *testing.T) {
	burn(20 * time.Millisecond)
	r := New()
	r.SampleCPU()
	if r.Counters()["cpu_nanos"] == 0 {
		t.Fatal("cpu_nanos == 0 after burn")
	}
}

func burn(d time.Duration) {
	deadline := time.Now().Add(d)
	var x uint64
	for time.Now().Before(deadline) {
		x += x ^ 0x9e3779b97f4a7c15
	}
	runtime.KeepAlive(x)
}

func TestSnapshotResetsIntervalOnly(t *testing.T) {
	r := New()
	r.Add("ops", 5)
	r.Observe("op.latency_nano", 2_000_000)
	snap := r.Snapshot(10, 20)
	if snap.GetCounters().GetValues()["ops"] != 5 {
		t.Fatalf("snapshot ops %d", snap.GetCounters().GetValues()["ops"])
	}
	if snap.StartUnixNano != 10 || snap.EndUnixNano != 20 {
		t.Fatalf("window %d %d", snap.StartUnixNano, snap.EndUnixNano)
	}
	if len(snap.Histograms) != 1 || snap.Histograms[0].GetSeriesKey() != "op.latency_nano" {
		t.Fatalf("histograms %+v", snap.Histograms)
	}
	h, err := iev.Decompress(snap.Histograms[0].GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	if h.TotalCount() != 1 {
		t.Fatalf("interval count %d", h.TotalCount())
	}
	if r.Counters()["ops"] != 5 {
		t.Fatal("run total changed")
	}
	if r.Histograms()["op.latency_nano"].TotalCount() != 1 {
		t.Fatal("run histogram reset")
	}

	r.Add("ops", 1)
	snap2 := r.Snapshot(20, 30)
	if snap2.GetCounters().GetValues()["ops"] != 1 {
		t.Fatalf("second interval %d", snap2.GetCounters().GetValues()["ops"])
	}
	if len(snap2.Histograms) != 0 {
		t.Fatal("interval histogram was not reset")
	}
	if r.Counters()["ops"] != 6 {
		t.Fatalf("run total %d", r.Counters()["ops"])
	}
	if snap.GetCounters().GetValues()["ops"] != 5 {
		t.Fatal("first snapshot mutated")
	}
}

func TestSnapshotConcurrent(t *testing.T) {
	parts := make([]*Recorder, 4)
	for i := range parts {
		parts[i] = New()
	}
	var wg sync.WaitGroup
	for _, p := range parts {
		wg.Add(1)
		go func(p *Recorder) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				p.Add("ops", 1)
				p.Observe("op.latency_nano", 50_000+int64(i%10)*1_000)
				p.SetGauge("q", float64(i))
				if i%5 == 0 {
					_ = p.Snapshot(int64(i), int64(i+1))
				}
			}
		}(p)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 80; i++ {
			m := Merge(parts...)
			_ = m.Counters()
			_ = m.Gauges()
			_ = m.Histograms()
		}
	}()
	wg.Wait()
	merged := Merge(parts...)
	if merged.Counters()["ops"] == 0 {
		t.Fatal("expected ops")
	}
}

// A lane records under its own lock, and every read of the parent folds it
// in: totals, run histograms, quantiles and the interval snapshot.
func TestLaneFoldsIntoReads(t *testing.T) {
	r := New()
	l := r.Lane()
	r.Add("ops", 2)
	l.Add("ops", 3)
	l.Add("lag_samples", 1)
	r.Observe("lat", 10_000)
	l.Observe("lat", 20_000)
	l.Observe("lag", 5_000)
	if c := r.Counters(); c["ops"] != 5 || c["lag_samples"] != 1 {
		t.Fatalf("counters %v", c)
	}
	h := r.Histograms()
	if h["lat"].TotalCount() != 2 || h["lag"].TotalCount() != 1 {
		t.Fatalf("histograms lat %d lag %d", h["lat"].TotalCount(), h["lag"].TotalCount())
	}
	if r.histograms["lat"].TotalCount() != 1 {
		t.Fatal("Histograms merged a lane into the recorder's own histogram")
	}
	if q := r.Quantiles(100)["lat"]; q.Count != 2 || q.Values[0] < 19_000 {
		t.Fatalf("quantiles %+v", q)
	}
	snap := r.Snapshot(0, 1)
	if v := snap.GetCounters().GetValues(); v["ops"] != 5 || v["lag_samples"] != 1 {
		t.Fatalf("snapshot counters %v", v)
	}
	got := map[string]int64{}
	for _, m := range snap.GetHistograms() {
		hh, err := iev.Decompress(m.GetHdrCompressed())
		if err != nil {
			t.Fatal(err)
		}
		got[m.GetSeriesKey()] = hh.TotalCount()
	}
	if got["lat"] != 2 || got["lag"] != 1 {
		t.Fatalf("snapshot histograms %v", got)
	}
	// The next interval starts empty on both.
	l.Observe("lat", 30_000)
	next := r.Snapshot(1, 2)
	if v := next.GetCounters().GetValues(); v["ops"] != 0 {
		t.Fatalf("second interval counters %v", v)
	}
	if len(next.GetHistograms()) != 1 {
		t.Fatalf("second interval %d histograms", len(next.GetHistograms()))
	}
	if m := Merge(r); m.Counters()["ops"] != 5 || m.Histograms()["lat"].TotalCount() != 3 {
		t.Fatalf("Merge lost the lane: ops %d lat %d", m.Counters()["ops"], m.Histograms()["lat"].TotalCount())
	}
}
