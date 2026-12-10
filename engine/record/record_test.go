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
