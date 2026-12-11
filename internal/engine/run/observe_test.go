package run

import (
	"context"
	"encoding/csv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const observePlan = `name: observe
seed: 1
hardEnd: 2s
allowHosts: [127.0.0.1]
scenarios:
  - name: browse
    workload: constant:20/s
    overload: Drop
    slots: 1
    inFlight: 8
    steps:
      - name: get
        op: http
        kind: get
        url: SERVER/items
        timeout: 2s
      - name: post
        op: http
        kind: post
        url: SERVER/orders
        body: '{"n":1}'
        timeout: 2s
      - end: true
metrics:
  - {scenario: browse, step: get, measure: latency_nano}
`

type seen struct {
	mu          sync.Mutex
	traceparent []string
	requests    int
}

func observeServer(t *testing.T) (*httptest.Server, *seen) {
	t.Helper()
	s := &seen{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		s.mu.Lock()
		s.requests++
		s.traceparent = append(s.traceparent, r.Header.Get("traceparent"))
		s.mu.Unlock()
		_, _ = w.Write([]byte(strings.Repeat("x", 100)))
	}))
	t.Cleanup(srv.Close)
	return srv, s
}

func scrape(t *testing.T, addr string) map[string]*dto.MetricFamily {
	t.Helper()
	res, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("scrape after the run (linger): %v", err)
	}
	defer res.Body.Close()
	p := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := p.TextToMetricFamilies(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return fams
}

func sumCounter(f *dto.MetricFamily, match map[string]string) float64 {
	var n float64
	for _, m := range f.GetMetric() {
		ok := true
		for _, l := range m.GetLabel() {
			if v, want := match[l.GetName()]; want && v != l.GetValue() {
				ok = false
			}
		}
		if ok {
			n += m.GetCounter().GetValue()
		}
	}
	return n
}

// A real run feeds the contract metrics: requests by step and status,
// a latency histogram, journeys by outcome, bytes, and the endpoint keeps
// serving through --metrics-linger; with tracing on every request carries a
// traceparent; the raw output has one row per request.
func TestRunFeedsLiveMetricsTracingAndRawOutput(t *testing.T) {
	srv, s := observeServer(t)
	plan := compileYAML(t, strings.ReplaceAll(observePlan, "SERVER", srv.URL))
	dir := t.TempDir()
	rawPath := filepath.Join(dir, "requests.csv")
	reg := export.NewRegistry("", "")
	var status strings.Builder
	sum, err := Execute(context.Background(), Config{
		Plan:          plan,
		OutDir:        filepath.Join(dir, "evidence"),
		RunID:         "obs-run",
		Gates:         map[string]verdict.Gate{},
		MetricsListen: "127.0.0.1:0",
		Status:        &lockedWriter{w: &status},
		Observe: Observe{
			Registry:      reg,
			MetricsLinger: time.Hour,
			Tracing:       true,
			OutRequests:   rawPath,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	addr := regexp.MustCompile(`metrics: http://(\S+)/metrics`).FindStringSubmatch(status.String())
	if addr == nil {
		t.Fatalf("no metrics address in %q", status.String())
	}
	select {
	case <-sum.MetricsDone:
		t.Fatal("endpoint closed despite linger")
	default:
	}
	fams := scrape(t, addr[1])
	total := sum.Counters["ops.total"]
	if total == 0 {
		t.Fatal("no ops")
	}
	req := fams[export.NameRequests]
	if got := sumCounter(req, nil); got != float64(total) {
		t.Fatalf("requests_total %g, ops.total %d", got, total)
	}
	if got := sumCounter(req, map[string]string{"run": "obs-run", "worker": "local", "scenario": "browse", "step": "get", "status": "200"}); got == 0 {
		t.Fatalf("no browse/get/200 series: %v", req)
	}
	if got := sumCounter(req, map[string]string{"step": "post"}); got == 0 {
		t.Fatalf("a step without a metrics: entry not labelled by its name: %v", req)
	}
	if got := sumCounter(fams[export.NameJourneys], map[string]string{"outcome": "completed"}); got != float64(sum.Completed) {
		t.Fatalf("journeys completed %g, summary %d", got, sum.Completed)
	}
	var durCount uint64
	for _, m := range fams[export.NameDuration].GetMetric() {
		durCount += m.GetHistogram().GetSampleCount()
	}
	if durCount != total {
		t.Fatalf("duration count %d, ops %d", durCount, total)
	}
	if v := fams[export.NameBytesSent].GetMetric()[0].GetCounter().GetValue(); v <= 0 {
		t.Fatal("no bytes sent")
	}
	if v := fams[export.NameBytesReceived].GetMetric()[0].GetCounter().GetValue(); v < float64(100*total) {
		t.Fatalf("bytes received %g < %d bodies of 100", v, total)
	}
	if v := fams[export.NameInFlight].GetMetric()[0].GetGauge().GetValue(); v != 0 {
		t.Fatalf("in flight %g after the run", v)
	}
	if reg.InFlight() != 0 {
		t.Fatal("caller's registry not used")
	}

	s.mu.Lock()
	tps := append([]string(nil), s.traceparent...)
	s.mu.Unlock()
	re := regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$`)
	spans := map[string]bool{}
	for _, tp := range tps {
		if !re.MatchString(tp) {
			t.Fatalf("request without a valid traceparent: %q", tp)
		}
		spans[tp[36:52]] = true
	}
	if len(spans) != len(tps) {
		t.Fatalf("%d requests share %d span ids: each request needs its own span", len(tps), len(spans))
	}

	f, err := os.Open(rawPath)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(f).ReadAll()
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	if uint64(len(rows)-1) != total {
		t.Fatalf("raw rows %d, ops %d", len(rows)-1, total)
	}
	if rows[1][1] != "browse" || rows[1][9] != "local" || rows[1][6] == "" || rows[1][8] == "0" {
		t.Fatalf("raw row %v", rows[1])
	}
}

// Without tracing, no traceparent is sent.
func TestRunWithoutTracingSendsNoTraceparent(t *testing.T) {
	srv, s := observeServer(t)
	plan := compileYAML(t, strings.ReplaceAll(strings.Replace(observePlan, "hardEnd: 2s", "hardEnd: 500ms", 1), "SERVER", srv.URL))
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "ev"), Gates: map[string]verdict.Gate{},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-sum.MetricsDone:
	default:
		t.Fatal("MetricsDone not closed without an endpoint")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requests == 0 {
		t.Fatal("no requests")
	}
	for _, tp := range s.traceparent {
		if tp != "" {
			t.Fatalf("traceparent %q sent with tracing off", tp)
		}
	}
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
