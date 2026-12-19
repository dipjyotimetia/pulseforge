package record

import (
	"maps"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	iev "github.com/dipjyotimetia/typhon/internal/evidence"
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

	for i := range n {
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
		wg.Go(func() {
			for i := range 400 {
				p.Add("ops", 1)
				p.Observe("op.latency_nano", 50_000+int64(i%10)*1_000)
				p.SetGauge("q", float64(i))
				if i%5 == 0 {
					_ = p.Snapshot(int64(i), int64(i+1))
				}
			}
		})
	}
	wg.Go(func() {
		for range 80 {
			m := Merge(parts...)
			_ = m.Counters()
			_ = m.Gauges()
			_ = m.Histograms()
		}
	})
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

// Recording through lanes from many goroutines gives the same totals,
// quantiles, interval snapshot and merge as recording everything into one
// recorder: HDR histograms with the same settings merge exactly.
func TestLanesMergeLikeOneRecorder(t *testing.T) {
	const workers, perWorker = 16, 500
	series := []string{"a.latency_nano", "b.latency_nano", "journey_nano:s"}
	apply := func(tx Tx, w, i int) {
		v := int64(1_000 + (w*7919+i*104729)%5_000_000)
		tx.Add("ops.total", 1)
		tx.Add(series[(w+i)%len(series)]+".count", 1)
		tx.Observe(series[(w+i)%len(series)], v)
		if i%10 == 0 {
			tx.NoteLag(v / 3)
			tx.NoteMiss("queue_full")
		}
	}
	want := New()
	for w := range workers {
		for i := range perWorker {
			want.Update(func(tx Tx) { apply(tx, w, i) })
		}
	}
	got := New()
	lanes := got.Lanes(4)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			l := lanes[w%len(lanes)]
			for i := range perWorker {
				l.Update(func(tx Tx) { apply(tx, w, i) })
			}
		})
	}
	wg.Wait()

	if w, g := want.Counters(), got.Counters(); !maps.Equal(w, g) {
		t.Fatalf("counters\nwant %v\n got %v", w, g)
	}
	ps := []float64{0, 50, 90, 99, 99.9, 100}
	wq, gq := want.Quantiles(ps...), got.Quantiles(ps...)
	if len(wq) != len(gq) {
		t.Fatalf("quantile series want %d got %d", len(wq), len(gq))
	}
	for k, w := range wq {
		if g := gq[k]; g.Count != w.Count || !slices.Equal(g.Values, w.Values) {
			t.Fatalf("%s quantiles want %+v got %+v", k, w, g)
		}
	}
	for k, h := range want.Histograms() {
		if g := got.Histograms()[k]; g == nil || !g.Equals(h) {
			t.Fatalf("%s run histogram differs", k)
		}
	}
	snapCounts := func(r *Recorder) (map[string]uint64, map[string]int64) {
		snap := r.Snapshot(0, 1)
		hs := map[string]int64{}
		for _, m := range snap.GetHistograms() {
			h, err := iev.Decompress(m.GetHdrCompressed())
			if err != nil {
				t.Fatal(err)
			}
			hs[m.GetSeriesKey()] = h.TotalCount()
		}
		return snap.GetCounters().GetValues(), hs
	}
	wc, wh := snapCounts(want)
	gc, gh := snapCounts(got)
	if !maps.Equal(wc, gc) || !maps.Equal(wh, gh) {
		t.Fatalf("interval snapshot\nwant %v %v\n got %v %v", wc, wh, gc, gh)
	}
	if w, g := Merge(want).Counters(), Merge(got).Counters(); !maps.Equal(w, g) {
		t.Fatalf("merged counters\nwant %v\n got %v", w, g)
	}
}

// A lane keeps only its current interval: a snapshot folds it into the
// recorder's run totals, and the lane gets its histogram back, reset, to
// reuse next interval.
func TestSnapshotReturnsLaneHistograms(t *testing.T) {
	r := New()
	l := r.Lane()
	l.Observe("lat", 10_000)
	lh := l.intervalHistograms["lat"]
	if len(l.histograms) != 0 {
		t.Fatal("a lane keeps no run totals")
	}
	snap := r.Snapshot(0, 1)
	if len(snap.GetHistograms()) != 1 {
		t.Fatalf("snapshot has %d histograms", len(snap.GetHistograms()))
	}
	if l.spare["lat"] != lh || lh.TotalCount() != 0 {
		t.Fatal("the lane did not get its reset histogram back")
	}
	if r.histograms["lat"].TotalCount() != 1 {
		t.Fatal("the snapshot did not fold the lane into the run totals")
	}
	l.Observe("lat", 20_000)
	if l.intervalHistograms["lat"] != lh {
		t.Fatal("the lane did not reuse its histogram")
	}
	if q := r.Quantiles(100)["lat"]; q.Count != 2 {
		t.Fatalf("run total count %d, want 2", q.Count)
	}
	if h := r.Histograms()["lat"]; h.TotalCount() != 2 {
		t.Fatalf("dense run total count %d, want 2", h.TotalCount())
	}
}
