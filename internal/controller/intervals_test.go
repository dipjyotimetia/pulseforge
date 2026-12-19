package controller

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

const ivSeries = "browse.list.latency_nano"

// workerSeries is n one-second intervals from start, each with ops
// operations at latency lat.
func workerSeries(t *testing.T, start time.Time, n int, ops uint64, lat time.Duration) []*evidencev0.IntervalSnapshot {
	t.Helper()
	var out []*evidencev0.IntervalSnapshot
	for i := range n {
		h := iev.NewLatencyHistogram()
		for range ops {
			_ = h.RecordValue(int64(lat))
		}
		msg, err := iev.ToProto(ivSeries, h)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, &evidencev0.IntervalSnapshot{
			StartUnixNano: start.Add(time.Duration(i) * time.Second).UnixNano(),
			EndUnixNano:   start.Add(time.Duration(i+1) * time.Second).UnixNano(),
			Counters:      &evidencev0.Counters{Values: map[string]uint64{"ops.total": ops, ivSeries + ".total": ops}},
			Histograms:    []*evidencev0.Histogram{msg},
		})
	}
	return out
}

// Workers cut intervals on their own clocks. Merging must line them up on
// the controller clock (by each worker's offset) and sum each bucket.
func TestMergeIntervalsAlignsWorkers(t *testing.T) {
	origin := time.Unix(1_700_000_000, 0)
	// Worker a's clock matches the controller and it started 100ms late;
	// worker b's clock runs 2s behind (offset +2s) and it started on time.
	a := workerSeries(t, origin.Add(100*time.Millisecond), 5, 10, time.Millisecond)
	b := workerSeries(t, origin.Add(-2*time.Second), 5, 20, 100*time.Millisecond)
	got, err := MergeIntervals([]IntervalPart{{Snapshots: a}, {Snapshots: b, Offset: 2 * time.Second}}, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	// a's intervals straddle the buckets (90% / 10%), so its counts are
	// split in proportion and the series has a sixth, 100ms bucket for
	// a's last 10%. Its histograms go whole to the bucket each overlaps
	// most.
	if len(got) != 6 {
		t.Fatalf("buckets %d, want 6", len(got))
	}
	wantOps := []uint64{29, 30, 30, 30, 30, 1}
	var sum uint64
	for i, snap := range got {
		if c := snap.GetCounters().GetValues()["ops.total"]; c != wantOps[i] {
			t.Errorf("bucket %d ops.total %d, want %d", i, c, wantOps[i])
		}
		sum += snap.GetCounters().GetValues()["ops.total"]
		if want := origin.Add(time.Duration(i) * time.Second).UnixNano(); snap.GetStartUnixNano() != want {
			t.Errorf("bucket %d starts at %d, want %d", i, snap.GetStartUnixNano(), want)
		}
		if i == 5 {
			if end := origin.Add(5100 * time.Millisecond).UnixNano(); snap.GetEndUnixNano() != end {
				t.Errorf("last bucket ends at %d, want %d", snap.GetEndUnixNano(), end)
			}
			if len(snap.GetHistograms()) != 0 {
				t.Errorf("last bucket has histograms")
			}
			continue
		}
		if len(snap.GetHistograms()) != 1 {
			t.Fatalf("bucket %d histograms %d", i, len(snap.GetHistograms()))
		}
		h, err := iev.Decompress(snap.GetHistograms()[0].GetHdrCompressed())
		if err != nil {
			t.Fatal(err)
		}
		if h.TotalCount() != 30 {
			t.Errorf("bucket %d merged histogram count %d, want 30", i, h.TotalCount())
		}
	}
	if sum != 150 {
		t.Fatalf("merged series sums to %d, want 150", sum)
	}
}

func zipWithIntervals(t *testing.T, counters map[string]uint64, ivs []*evidencev0.IntervalSnapshot) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	add := func(name string, m proto.Message) {
		raw, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	add("counters.pb", &evidencev0.Counters{Values: counters})
	total := iev.NewLatencyHistogram()
	for i, s := range ivs {
		add(fmt.Sprintf("intervals/%03d.pb", i), s)
		for _, hm := range s.GetHistograms() {
			h, err := iev.Decompress(hm.GetHdrCompressed())
			if err != nil {
				t.Fatal(err)
			}
			total.Merge(h)
		}
	}
	msg, err := iev.ToProto(ivSeries, total)
	if err != nil {
		t.Fatal(err)
	}
	add("histograms/"+ivSeries+".pb", msg)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// A fleet's merged directory gets the single-run layout: a merged time
// series, counters.pb, validity.json, objectives.json and run.json, and
// latency.json carries p95. `report --html` on it used to fail with
// "open .../merged/validity.json: no such file".
func TestFinishWritesMergedTimeSeries(t *testing.T) {
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for i, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		ivs := workerSeries(t, start, 3, uint64(10*(i+1)), time.Duration(i+1)*10*time.Millisecond)
		ops := uint64(30 * (i + 1))
		body := zipWithIntervals(t, map[string]uint64{"ops.total": ops, ivSeries + ".total": ops}, ivs)
		up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
			RunId: "demo", WorkerId: sub, FencingToken: resp.GetFencingToken(),
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
		})
		if err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s %+v %v", sub, up, err)
		}
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	merged := filepath.Join(dir, "demo", "merged")
	entries, err := os.ReadDir(filepath.Join(merged, "intervals"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) < 3 {
		t.Fatalf("merged intervals %d, want at least 3", len(entries))
	}
	var total uint64
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(merged, "intervals", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var snap evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(raw, &snap); err != nil {
			t.Fatal(err)
		}
		total += snap.GetCounters().GetValues()["ops.total"]
	}
	if total != 90 {
		t.Fatalf("merged time series sums to %d ops, want 90", total)
	}
	for _, f := range []string{"counters.pb", "validity.json", "objectives.json", "run.json"} {
		if _, err := os.Stat(filepath.Join(merged, f)); err != nil {
			t.Errorf("merged dir lacks %s: %v", f, err)
		}
	}
	raw, err := os.ReadFile(filepath.Join(merged, "latency.json"))
	if err != nil {
		t.Fatal(err)
	}
	var lat map[string]SeriesSummary
	if err := json.Unmarshal(raw, &lat); err != nil {
		t.Fatal(err)
	}
	if p95 := lat[ivSeries].P95; p95 < int64(19*time.Millisecond) {
		t.Fatalf("merged p95 %d, want about 20ms", p95)
	}
	if !strings.Contains(string(raw), `"p95_nano"`) {
		t.Fatal("latency.json has no p95_nano")
	}
	raw, err = os.ReadFile(filepath.Join(merged, "fleet.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fleet struct {
		PerWorker map[string]workerSummary `json:"per_worker"`
	}
	if err := json.Unmarshal(raw, &fleet); err != nil {
		t.Fatal(err)
	}
	if w := fleet.PerWorker["b"]; !w.Uploaded || w.Requests != 60 || w.P99Nano < int64(19*time.Millisecond) {
		t.Fatalf("per_worker b = %+v", w)
	}
	// Both the run directory and the merged directory render.
	for _, d := range []string{filepath.Join(dir, "demo"), merged} {
		var html bytes.Buffer
		if err := report.WriteHTML(d, &html, report.Options{}); err != nil {
			t.Fatalf("report on %s: %v", d, err)
		}
		if !strings.Contains(html.String(), `id="throughput-svg"`) || !strings.Contains(html.String(), `id="workers"`) {
			t.Fatalf("fleet report from %s lacks the time series or worker table", d)
		}
	}
}
