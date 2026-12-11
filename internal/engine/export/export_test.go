package export

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"google.golang.org/protobuf/encoding/protowire"
)

func fed() *Registry {
	r := NewRegistry("r1", "")
	r.Declare("browse")
	ph := opmeta.PhasesFrom(map[string]int64{"dns": int64(time.Millisecond), "waiting": int64(2 * time.Millisecond)})
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "200", LatencyNanos: int64(3 * time.Millisecond), BytesSent: 100, BytesRecv: 1000})
	r.ObservePhases("browse", "get", &ph)
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "200", LatencyNanos: int64(40 * time.Millisecond), BytesSent: 100, BytesRecv: 1000})
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "503", ErrorClass: "http_status", LatencyNanos: int64(2 * time.Second)})
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "error", ErrorClass: "timeout", LatencyNanos: -1})
	r.Journey("browse", OutcomeCompleted)
	r.Journey("browse", OutcomeFailed)
	r.AddVUs("browse", 2)
	r.AddUsers("browse", 3)
	r.AddInFlight(3)
	r.DroppedArrival("browse")
	r.SchedulerLag(int64(200 * time.Microsecond))
	r.ObserveJourney("browse", int64(120*time.Millisecond))
	r.ObserveJourney("browse", int64(3*time.Second))
	r.DeclareChecks("browse", "status is 200", "has body")
	r.Check("browse", "status is 200", true)
	r.Check("browse", "status is 200", false)
	r.Check("browse", "status is 200", true)
	r.SetRunInfo(RunInfo{Plan: "checkout", Version: "v1.2.3", Start: time.Unix(1765000000, 500_000_000)})
	return r
}

func parse(t *testing.T, body string) map[string]*dto.MetricFamily {
	t.Helper()
	p := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := p.TextToMetricFamilies(strings.NewReader(body))
	if err != nil {
		t.Fatalf("exposition does not parse: %v\n%s", err, body)
	}
	return fams
}

func labels(m *dto.Metric) map[string]string {
	out := map[string]string{}
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

// The exposition parses with the reference parser, every contract family is
// present with HELP and the right TYPE, names carry no doubled suffix, and
// histograms are real classic histograms.
func TestExpositionIsValidAndFollowsContract(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteText(&buf, fed().Gather()); err != nil {
		t.Fatal(err)
	}
	body := buf.String()
	if strings.Contains(body, "_total_total") {
		t.Fatalf("doubled _total suffix:\n%s", body)
	}
	fams := parse(t, body)
	want := map[string]dto.MetricType{
		NameRequests:      dto.MetricType_COUNTER,
		NameDuration:      dto.MetricType_HISTOGRAM,
		NamePhase:         dto.MetricType_HISTOGRAM,
		NameJourneys:      dto.MetricType_COUNTER,
		NameVUs:           dto.MetricType_GAUGE,
		NameUsers:         dto.MetricType_GAUGE,
		NameInFlight:      dto.MetricType_GAUGE,
		NameBytesSent:     dto.MetricType_COUNTER,
		NameBytesReceived: dto.MetricType_COUNTER,
		NameDropped:       dto.MetricType_COUNTER,
		NameSchedulerLag:  dto.MetricType_HISTOGRAM,
		NameJourneyDur:    dto.MetricType_HISTOGRAM,
		NameChecks:        dto.MetricType_COUNTER,
		NameRunInfo:       dto.MetricType_GAUGE,
		NameRunStart:      dto.MetricType_GAUGE,
	}
	if len(want) != len(Names) {
		t.Fatalf("test covers %d families, Names lists %d", len(want), len(Names))
	}
	for _, n := range Names {
		if _, ok := want[n]; !ok {
			t.Fatalf("Names lists %s, which the test does not cover", n)
		}
		if Histograms[n] != (want[n] == dto.MetricType_HISTOGRAM) {
			t.Fatalf("Histograms[%s] = %v", n, Histograms[n])
		}
	}
	for name, typ := range want {
		f := fams[name]
		if f == nil {
			t.Fatalf("family %s missing:\n%s", name, body)
		}
		if f.GetType() != typ {
			t.Errorf("%s type %v, want %v", name, f.GetType(), typ)
		}
		if f.GetHelp() == "" {
			t.Errorf("%s has no HELP", name)
		}
		for _, m := range f.GetMetric() {
			l := labels(m)
			if l["run"] != "r1" || l["worker"] != "local" {
				t.Errorf("%s labels %v lack run/worker", name, l)
			}
		}
	}
	// Request counter: labelled by status and error class.
	var ok200, timeout float64
	for _, m := range fams[NameRequests].GetMetric() {
		l := labels(m)
		if l["scenario"] != "browse" || l["step"] != "get" {
			t.Errorf("request labels %v", l)
		}
		switch {
		case l["status"] == "200" && l["error_class"] == "":
			ok200 = m.GetCounter().GetValue()
		case l["status"] == "error" && l["error_class"] == "timeout":
			timeout = m.GetCounter().GetValue()
		}
	}
	if ok200 != 2 || timeout != 1 {
		t.Fatalf("requests 200=%g timeout=%g", ok200, timeout)
	}
	// Duration histogram: three timed ops (the timeout has no latency),
	// buckets cumulative, 3ms below 5ms, 2s below 2.5s.
	h := fams[NameDuration].GetMetric()[0].GetHistogram()
	if h.GetSampleCount() != 3 {
		t.Fatalf("duration count %d, want 3", h.GetSampleCount())
	}
	if math.Abs(h.GetSampleSum()-2.043) > 1e-9 {
		t.Fatalf("duration sum %g, want 2.043", h.GetSampleSum())
	}
	var prev uint64
	for _, b := range h.GetBucket() {
		if b.GetCumulativeCount() < prev {
			t.Fatalf("buckets not cumulative: %v", h.GetBucket())
		}
		prev = b.GetCumulativeCount()
		switch b.GetUpperBound() {
		case 0.0025:
			if b.GetCumulativeCount() != 0 {
				t.Errorf("le=0.0025 %d", b.GetCumulativeCount())
			}
		case 0.005:
			if b.GetCumulativeCount() != 1 {
				t.Errorf("le=0.005 %d", b.GetCumulativeCount())
			}
		case 1:
			if b.GetCumulativeCount() != 2 {
				t.Errorf("le=1 %d", b.GetCumulativeCount())
			}
		case 2.5:
			if b.GetCumulativeCount() != 3 {
				t.Errorf("le=2.5 %d", b.GetCumulativeCount())
			}
		}
	}
	if n := len(h.GetBucket()); n < 15 {
		t.Fatalf("only %d buckets", n)
	}
	// Journeys by outcome, with declared zeros for the others.
	outcomes := map[string]float64{}
	for _, m := range fams[NameJourneys].GetMetric() {
		outcomes[labels(m)["outcome"]] = m.GetCounter().GetValue()
	}
	if len(outcomes) != 5 || outcomes["completed"] != 1 || outcomes["failed"] != 1 || outcomes["missed"] != 0 {
		t.Fatalf("journeys %v", outcomes)
	}
	if v := fams[NameBytesSent].GetMetric()[0].GetCounter().GetValue(); v != 200 {
		t.Fatalf("bytes sent %g", v)
	}
	if l := labels(fams[NameBytesSent].GetMetric()[0]); l["scenario"] != "browse" {
		t.Fatalf("bytes sent labels %v", l)
	}
	if v := fams[NameBytesReceived].GetMetric()[0].GetCounter().GetValue(); v != 2000 {
		t.Fatalf("bytes received %g", v)
	}
	if v := fams[NameInFlight].GetMetric()[0].GetGauge().GetValue(); v != 3 {
		t.Fatalf("in flight %g", v)
	}
	if v := fams[NameVUs].GetMetric()[0].GetGauge().GetValue(); v != 2 {
		t.Fatalf("vus %g", v)
	}
	if v := fams[NameDropped].GetMetric()[0].GetCounter().GetValue(); v != 1 {
		t.Fatalf("dropped %g", v)
	}
	if c := fams[NameSchedulerLag].GetMetric()[0].GetHistogram().GetSampleCount(); c != 1 {
		t.Fatalf("lag count %d", c)
	}
	jh := fams[NameJourneyDur].GetMetric()[0]
	if l := labels(jh); l["scenario"] != "browse" {
		t.Fatalf("journey duration labels %v", l)
	}
	if c, s := jh.GetHistogram().GetSampleCount(), jh.GetHistogram().GetSampleSum(); c != 2 || math.Abs(s-3.12) > 1e-9 {
		t.Fatalf("journey duration count %d sum %g", c, s)
	}
	// Checks: declared zeros for both results, then the counts.
	checks := map[[2]string]float64{}
	for _, m := range fams[NameChecks].GetMetric() {
		l := labels(m)
		checks[[2]string{l["check"], l["result"]}] = m.GetCounter().GetValue()
	}
	wantChecks := map[[2]string]float64{
		{"status is 200", "pass"}: 2, {"status is 200", "fail"}: 1,
		{"has body", "pass"}: 0, {"has body", "fail"}: 0,
	}
	if len(checks) != len(wantChecks) {
		t.Fatalf("checks %v", checks)
	}
	for k, v := range wantChecks {
		if checks[k] != v {
			t.Errorf("checks %v = %g, want %g", k, checks[k], v)
		}
	}
	info := labels(fams[NameRunInfo].GetMetric()[0])
	if info["plan"] != "checkout" || info["version"] != "v1.2.3" || fams[NameRunInfo].GetMetric()[0].GetGauge().GetValue() != 1 {
		t.Fatalf("run info %v", fams[NameRunInfo].GetMetric()[0])
	}
	if v := fams[NameRunStart].GetMetric()[0].GetGauge().GetValue(); v != 1765000000.5 {
		t.Fatalf("run start %f", v)
	}
}

// Before SetRunInfo, run_info carries the build version and no start
// timestamp is exported.
func TestRunInfoDefaults(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteText(&buf, NewRegistry("r", "w").Gather()); err != nil {
		t.Fatal(err)
	}
	fams := parse(t, buf.String())
	if v := labels(fams[NameRunInfo].GetMetric()[0])["version"]; v != BuildVersion() || v == "" {
		t.Fatalf("version %q", v)
	}
	if fams[NameRunStart] != nil {
		t.Fatal("start timestamp exported before the run started")
	}
}

// Distinct check names are capped; the excess shares one overflow series.
func TestChecksCardinalityIsBounded(t *testing.T) {
	r := NewRegistry("r", "")
	for i := range MaxChecks + 10 {
		r.Check("s", "check "+strconv.Itoa(i), i%2 == 0)
	}
	r.Check("s", "check 0", true) // an admitted name keeps its own series
	names := map[string]float64{}
	for _, s := range r.Gather() {
		if s.Name != NameChecks {
			continue
		}
		for _, smp := range s.Samples {
			for _, l := range smp.Labels {
				if l.Name == "check" {
					names[l.Value] += smp.Value
				}
			}
		}
	}
	if len(names) != MaxChecks+1 {
		t.Fatalf("%d check names, want %d plus overflow", len(names), MaxChecks)
	}
	if names[OverflowCheck] != 10 || names["check 0"] != 2 {
		t.Fatalf("overflow %g, check 0 %g", names[OverflowCheck], names["check 0"])
	}
}

// Observations land in the bucket whose bound is the first >= the value;
// the scheduler-lag layout has a bound exactly at the 2ms validity gate.
func TestHistogramBuckets(t *testing.T) {
	tests := []struct {
		name   string
		bounds []float64
		nanos  int64
		le     float64 // smallest bucket that counts it
	}{
		{"lag at the gate", LagBuckets, 2_000_000, 0.002},
		{"lag just over the gate", LagBuckets, 2_000_001, 0.003},
		{"lag well under", LagBuckets, 30_000, 0.00005},
		{"request 3ms", DurationBuckets, 3_000_000, 0.003},
		{"request just over 3ms", DurationBuckets, 3_000_001, 0.004},
		{"journey 90s", JourneyBuckets, 90 * 1e9, 120},
		{"negative is zero", DurationBuckets, -5, 0.00025},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHistogram(tt.bounds)
			h.Observe(tt.nanos)
			s := h.Snapshot()
			for i, b := range s.Bounds {
				want := uint64(0)
				if b >= tt.le {
					want = 1
				}
				if s.Cumulative[i] != want {
					t.Fatalf("le=%g count %d, want %d", b, s.Cumulative[i], want)
				}
			}
		})
	}
	for _, b := range [][]float64{DurationBuckets, LagBuckets, JourneyBuckets} {
		if !sort.Float64sAreSorted(b) {
			t.Fatalf("bounds not ascending: %v", b)
		}
	}
}

// Label values with quotes, backslashes and newlines are escaped.
func TestExpositionEscapesLabels(t *testing.T) {
	r := NewRegistry(`run "x"`, "w\\1")
	r.ObserveRequest(Request{Scenario: "a\nb", Step: `s"q`, Status: "ok", LatencyNanos: 1})
	var buf bytes.Buffer
	_ = WriteText(&buf, r.Gather())
	fams := parse(t, buf.String())
	l := labels(fams[NameRequests].GetMetric()[0])
	if l["run"] != `run "x"` || l["worker"] != `w\1` || l["scenario"] != "a\nb" || l["step"] != `s"q` {
		t.Fatalf("labels round trip: %v", l)
	}
}

// The endpoint serves the text format and keeps serving through the linger.
func TestServerLingerAndClose(t *testing.T) {
	r := fed()
	srv, err := Serve("127.0.0.1:0", r)
	if err != nil {
		t.Fatal(err)
	}
	get := func() (string, error) {
		res, err := http.Get("http://" + srv.Addr() + "/metrics")
		if err != nil {
			return "", err
		}
		defer res.Body.Close()
		if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
			t.Errorf("content type %q", ct)
		}
		b, err := io.ReadAll(res.Body)
		return string(b), err
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv.CloseAfter(ctx, time.Hour)
	if body, err := get(); err != nil || !strings.Contains(body, NameRequests) {
		t.Fatalf("during linger: %v", err)
	}
	select {
	case <-srv.Done():
		t.Fatal("closed during linger")
	default:
	}
	cancel()
	select {
	case <-srv.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("linger not ended by ctx")
	}
	if _, err := get(); err == nil {
		t.Fatal("still serving after close")
	}
}

func TestServerZeroLingerClosesNow(t *testing.T) {
	srv, err := Serve("127.0.0.1:0", fed())
	if err != nil {
		t.Fatal(err)
	}
	srv.CloseAfter(context.Background(), 0)
	select {
	case <-srv.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("not closed")
	}
}

type decodedSeries struct {
	labels map[string]string
	value  float64
	ts     int64
}

// decodeWriteRequest is an independent decoder of prometheus.WriteRequest.
func decodeWriteRequest(t *testing.T, b []byte) []decodedSeries {
	t.Helper()
	var out []decodedSeries
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || num != 1 || typ != protowire.BytesType {
			t.Fatalf("bad WriteRequest tag %d/%d", num, typ)
		}
		b = b[n:]
		ts, n := protowire.ConsumeBytes(b)
		b = b[n:]
		s := decodedSeries{labels: map[string]string{}}
		var order []string
		for len(ts) > 0 {
			num, _, n := protowire.ConsumeTag(ts)
			ts = ts[n:]
			body, n := protowire.ConsumeBytes(ts)
			ts = ts[n:]
			switch num {
			case 1:
				var name, val string
				for len(body) > 0 {
					fnum, _, n := protowire.ConsumeTag(body)
					body = body[n:]
					str, n := protowire.ConsumeString(body)
					body = body[n:]
					if fnum == 1 {
						name = str
					} else {
						val = str
					}
				}
				s.labels[name] = val
				order = append(order, name)
			case 2:
				for len(body) > 0 {
					fnum, _, n := protowire.ConsumeTag(body)
					body = body[n:]
					if fnum == 1 {
						v, n := protowire.ConsumeFixed64(body)
						body = body[n:]
						s.value = math.Float64frombits(v)
					} else {
						v, n := protowire.ConsumeVarint(body)
						body = body[n:]
						s.ts = int64(v)
					}
				}
			}
		}
		if !sort.StringsAreSorted(order) {
			t.Fatalf("labels not sorted: %v", order)
		}
		out = append(out, s)
	}
	return out
}

// Remote-write pushes snappy-compressed protobuf with the 0.1.0 headers and
// the configured extra headers, on the interval and once more on Stop.
func TestRemoteWritePushesAndFlushes(t *testing.T) {
	var mu sync.Mutex
	var bodies [][]byte
	var hdrs []http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		dec, err := snappy.Decode(nil, raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		bodies = append(bodies, dec)
		hdrs = append(hdrs, r.Header.Clone())
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	reg := fed()
	h, err := ParseHeaders([]string{"Authorization=Bearer tok", "X-Scope-OrgID=team"})
	if err != nil {
		t.Fatal(err)
	}
	w := StartRemoteWrite(reg, RemoteWriteConfig{URL: srv.URL, Headers: h, Interval: 20 * time.Millisecond})
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(bodies)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The final flush must carry values recorded after the last tick.
	reg.ObserveRequest(Request{Scenario: "browse", Step: "late", Status: "200", LatencyNanos: 1})
	w.Stop(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) < 2 {
		t.Fatalf("pushes = %d, want periodic and final", len(bodies))
	}
	hd := hdrs[0]
	if hd.Get("Content-Encoding") != "snappy" || hd.Get("Content-Type") != "application/x-protobuf" ||
		hd.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" || hd.Get("Authorization") != "Bearer tok" || hd.Get("X-Scope-OrgID") != "team" {
		t.Fatalf("headers %v", hd)
	}
	series := decodeWriteRequest(t, bodies[len(bodies)-1])
	found := map[string]bool{}
	for _, s := range series {
		found[s.labels["__name__"]] = true
		if s.ts <= 0 {
			t.Fatalf("no timestamp: %+v", s)
		}
		if s.labels["__name__"] == NameRequests && s.labels["step"] == "late" && s.value != 1 {
			t.Fatalf("late request %+v", s)
		}
		if s.labels["__name__"] == NameDuration+"_bucket" && s.labels["le"] == "" {
			t.Fatalf("bucket without le: %+v", s)
		}
	}
	for _, n := range []string{NameRequests, NameDuration + "_bucket", NameDuration + "_sum", NameDuration + "_count", NameJourneys, NameBytesSent, NameSchedulerLag + "_count", NameJourneyDur + "_bucket", NameChecks, NameRunInfo, NameRunStart} {
		if !found[n] {
			t.Errorf("series %s not pushed", n)
		}
	}
	var late bool
	for _, s := range series {
		late = late || (s.labels["__name__"] == NameRequests && s.labels["step"] == "late")
	}
	if !late {
		t.Fatal("final flush missed a value recorded after the last tick")
	}
}

func TestRemoteWriteErrorsReported(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusUnauthorized)
	}))
	defer srv.Close()
	var got error
	w := StartRemoteWrite(fed(), RemoteWriteConfig{URL: srv.URL, Interval: time.Hour, OnError: func(err error) { got = err }})
	w.Stop(context.Background())
	if got == nil || !strings.Contains(got.Error(), "401") {
		t.Fatalf("error %v", got)
	}
	if p, f := w.Stats(); p != 1 || f != 1 {
		t.Fatalf("stats %d/%d", p, f)
	}
	if _, err := ParseHeaders([]string{"novalue"}); err == nil {
		t.Fatal("header without = accepted")
	}
}

func TestRawCSVAndJSONL(t *testing.T) {
	dir := t.TempDir()
	rec := RawRecord{TS: time.Unix(1700000000, 0), Scenario: "browse", Step: "get", VU: 7, Status: "200", LatencyMs: 12.5, BytesSent: 10, BytesRecv: 20, Worker: "local"}
	csvPath := filepath.Join(dir, "r.csv")
	w, err := OpenRaw(csvPath, 1)
	if err != nil {
		t.Fatal(err)
	}
	w.Write(rec)
	noLat := rec
	noLat.LatencyMs = -1
	noLat.ErrorClass = "timeout"
	w.Write(noLat)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, _ := os.Open(csvPath)
	rows, err := csv.NewReader(f).ReadAll()
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rows[0], ",") != "ts,scenario,step,vu,status,error_class,latency_ms,bytes_sent,bytes_recv,worker,"+
		"blocked_ms,dns_ms,connect_ms,tls_ms,sending_ms,waiting_ms,receiving_ms" {
		t.Fatalf("header %v", rows[0])
	}
	if len(rows) != 3 || rows[1][6] != "12.500" || rows[1][3] != "7" || rows[2][6] != "" || rows[2][5] != "timeout" {
		t.Fatalf("rows %v", rows)
	}

	jPath := filepath.Join(dir, "r.jsonl")
	w, err = OpenRaw(jPath, 0)
	if err != nil {
		t.Fatal(err)
	}
	w.Write(rec)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(jPath)
	var doc map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(raw), &doc); err != nil {
		t.Fatal(err)
	}
	// Phase columns are omitted when the adapter reported none.
	for _, k := range RawColumns[:rawFixed] {
		if _, ok := doc[k]; !ok {
			t.Fatalf("jsonl lacks %s: %s", k, raw)
		}
	}
	if _, err := OpenRaw(filepath.Join(dir, "r.txt"), 1); err == nil {
		t.Fatal(".txt accepted")
	}
	if _, err := OpenRaw(filepath.Join(dir, "r.csv"), 2); err == nil {
		t.Fatal("sample rate 2 accepted")
	}
}

// Write never blocks: with the writer stalled, extra rows are dropped and
// counted, and every row is either written or dropped.
func TestRawNeverBlocksAndCountsDrops(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenRaw(filepath.Join(dir, "r.jsonl"), 1)
	if err != nil {
		t.Fatal(err)
	}
	const n = RawBuffer * 3
	start := time.Now()
	for i := 0; i < n; i++ {
		w.Write(RawRecord{TS: time.Now(), Scenario: "s"})
	}
	if time.Since(start) > 30*time.Second {
		t.Fatal("Write blocked")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := w.Written() + w.Dropped(); got != n {
		t.Fatalf("written %d + dropped %d != %d", w.Written(), w.Dropped(), n)
	}
	f, _ := os.Open(filepath.Join(dir, "r.jsonl"))
	defer f.Close()
	lines := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		lines++
	}
	if uint64(lines) != w.Written() {
		t.Fatalf("lines %d, written %d", lines, w.Written())
	}
	w.Write(RawRecord{}) // after close: dropped, no panic
}

func TestRawSampleRate(t *testing.T) {
	w, err := OpenRaw(filepath.Join(t.TempDir(), "r.csv"), 0.1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10000; i++ {
		w.Write(RawRecord{})
	}
	_ = w.Close()
	if got := w.Written(); got < 500 || got > 1500 {
		t.Fatalf("10%% sample kept %d of 10000", got)
	}
}

func TestCPUSampler(t *testing.T) {
	s := NewCPUSampler()
	clock := time.Unix(0, 0)
	cpu := time.Duration(0)
	s.now = func() time.Time { return clock }
	s.cpu = func() (time.Duration, bool) { return cpu, true }
	s.cores = 4
	s.lastWall, s.lastCPU = clock, 0
	clock = clock.Add(time.Second)
	cpu = 2 * time.Second
	if u := s.Utilization(); math.Abs(u-0.5) > 1e-9 {
		t.Fatalf("utilization %g, want 0.5", u)
	}
	// Real sampler: burn a little CPU and see a positive reading on unix.
	real := NewCPUSampler()
	deadline := time.Now().Add(50 * time.Millisecond)
	x := 0
	for time.Now().Before(deadline) {
		x++
	}
	u := real.Utilization()
	if u < 0 || u > 1 {
		t.Fatalf("utilization %g out of range", u)
	}
	if runtime.GOOS == "linux" && u == 0 {
		t.Fatalf("no CPU measured after a busy loop (%d)", x)
	}
}

// The hot path is safe under concurrency (run with -race).
func TestRegistryConcurrent(t *testing.T) {
	r := NewRegistry("r", "w")
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				r.ObserveRequest(Request{Scenario: "s", Step: "x", Status: "200", LatencyNanos: int64(i)})
				r.AddInFlight(1)
				r.AddInFlight(-1)
				_ = r.Gather()
			}
		}()
	}
	wg.Wait()
	var buf bytes.Buffer
	_ = WriteText(&buf, r.Gather())
	fams := parse(t, buf.String())
	if v := fams[NameRequests].GetMetric()[0].GetCounter().GetValue(); v != 8000 {
		t.Fatalf("requests %g", v)
	}
	if c := fams[NameDuration].GetMetric()[0].GetHistogram().GetSampleCount(); c != 8000 {
		t.Fatalf("count %d", c)
	}
}
