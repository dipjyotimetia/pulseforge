package run

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	evidencecheck "github.com/dipjyotimetia/typhon/conformance/evidence"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/export"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

const phasePlan = `name: phases
seed: 1
hardEnd: 1s
allowHosts: [127.0.0.1]
scenarios:
  - name: browse
    workload: constant:30/s
    overload: Drop
    slots: 1
    inFlight: 8
    steps:
      - name: get
        op: http
        kind: get
        url: http://127.0.0.1:1/items
        timeout: 2s
      - end: true
  - name: pay
    workload: constant:20/s
    overload: Drop
    slots: 1
    inFlight: 8
    steps:
      - name: post
        op: http
        kind: post
        url: http://127.0.0.1:1/orders
        timeout: 2s
      - end: true
metrics:
  - {scenario: browse, step: get, measure: latency_nano}
  - {scenario: pay, step: post, measure: latency_nano}
`

// fakePhaseNanos is what phaseAdapter reports for every op: all canonical
// phases, zeros and a sub-microsecond value included.
var fakePhaseNanos = map[string]int64{
	"blocked": 0, "dns": 1_000_000, "connect": 2_000_000, "tls": 3_000_000,
	"sending": 100_000, "waiting": 5_000_000, "receiving": 500,
}

// phaseAdapter stands in for an out-of-process adapter: it reports phases
// and bytes only through the Outcome. Each op also carries one extra phase
// name out of 12, so the run sees more extras than its cap admits.
type phaseAdapter struct {
	n atomic.Int64
}

func (*phaseAdapter) Prepare(context.Context, map[string]string, map[string]string) error {
	return nil
}
func (*phaseAdapter) OpenSession(context.Context, string, map[string]string) error { return nil }
func (*phaseAdapter) CloseSession(context.Context, string) error                   { return nil }
func (*phaseAdapter) Teardown(context.Context) error                               { return nil }
func (*phaseAdapter) Credits() int                                                 { return 1 << 20 }

func (a *phaseAdapter) Execute(_ context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	n := a.n.Add(1)
	start := req.Clock.Mono()
	phases := make(map[string]int64, len(fakePhaseNanos)+1)
	maps.Copy(phases, fakePhaseNanos)
	phases[fmt.Sprintf("x%02d", n%12)] = 7_000
	end := req.Clock.Mono()
	return &adapterv0.Outcome{
		OpId: req.OpID, Status: adapterv0.Status_OK, NativeCode: 200,
		DispatchedMonoNano: start, FirstByteMonoNano: end, CompletedMonoNano: end,
		PhasesNano: phases, BytesSent: 100, BytesReceived: 1000,
	}, nil
}

func (a *phaseAdapter) Stream(ctx context.Context, _ planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	return a.Execute(ctx, req)
}

// A run whose adapter reports phases and bytes ends with phase histograms
// (run-wide and per step) and per-scenario byte counters in its evidence,
// which the bundle validator, the summary and the report all accept; the
// phase histogram and scenario-labelled bytes on /metrics; exemplars on an
// OpenMetrics scrape; and phase columns in the raw output.
func TestRunRecordsPhasesAndBytes(t *testing.T) {
	plan := compileYAML(t, phasePlan)
	dir := t.TempDir()
	rawPath := filepath.Join(dir, "requests.csv")
	var status strings.Builder
	sum, err := Execute(context.Background(), Config{
		Plan:          plan,
		OutDir:        filepath.Join(dir, "evidence"),
		RunID:         "phase-run",
		Gates:         map[string]verdict.Gate{},
		MetricsListen: "127.0.0.1:0",
		Status:        &lockedWriter{w: &status},
		Observe:       Observe{MetricsLinger: time.Hour, Tracing: true, OutRequests: rawPath},
		replacePorts:  func(p map[string]port.AdapterPort) { p["http"] = &phaseAdapter{} },
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(status.String(), "warning:") {
		t.Fatalf("run warned:\n%s", status.String())
	}
	// Per-step phase series are in the bundle, not in Summary.Histograms.
	b, err := LoadBundle(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	c, h := sum.Counters, b.Histograms
	for k, sh := range sum.Histograms {
		if !h[k].Equals(sh) {
			t.Errorf("%s: summary and bundle histograms differ", k)
		}
	}
	total := c["ops.total"]
	browse, pay := c["browse.get.latency_nano.total"], c["pay.post.latency_nano.total"]
	if total == 0 || browse == 0 || pay == 0 || browse+pay != total {
		t.Fatalf("ops total %d browse %d pay %d", total, browse, pay)
	}

	// Bytes: run-wide and per scenario, from the Outcome fields.
	for k, want := range map[string]uint64{
		"bytes.sent": 100 * total, "bytes.received": 1000 * total,
		"bytes.browse.sent": 100 * browse, "bytes.browse.received": 1000 * browse,
		"bytes.pay.sent": 100 * pay, "bytes.pay.received": 1000 * pay,
	} {
		if c[k] != want {
			t.Errorf("counter %s = %d, want %d", k, c[k], want)
		}
	}

	// Phases: every op in the run-wide series, each step's ops in its own.
	for _, p := range opmeta.Phases {
		if got := h[PhaseSeries(p)].TotalCount(); got != int64(total) {
			t.Errorf("%s count %d, want %d", PhaseSeries(p), got, total)
		}
		if got := h[PhaseStepSeries(p, "browse", "get")].TotalCount(); got != int64(browse) {
			t.Errorf("%s count %d, want %d", PhaseStepSeries(p, "browse", "get"), got, browse)
		}
		if got := h[PhaseStepSeries(p, "pay", "post")].TotalCount(); got != int64(pay) {
			t.Errorf("%s count %d, want %d", PhaseStepSeries(p, "pay", "post"), got, pay)
		}
	}
	if v := h["phase_nano:waiting:browse.get"].ValueAtQuantile(50); v < 4_990_000 || v > 5_010_000 {
		t.Errorf("waiting p50 %d, want ~5ms", v)
	}
	// Zero and sub-microsecond phases sit at the HDR floor of 1us.
	for _, p := range []string{"blocked", "receiving"} {
		if m := h[PhaseSeries(p)].Max(); m >= 1_100 { // 1us's HDR bucket reads back as 1023
			t.Errorf("%s max %d, want the 1us floor", p, m)
		}
	}
	// Distinct phase names stay within the cap: 7 canonical + 9 extras.
	names := map[string]bool{}
	for k := range h {
		if rest, ok := strings.CutPrefix(k, "phase_nano:"); ok && !strings.Contains(rest, ":") {
			names[rest] = true
		}
	}
	if total >= 12 && len(names) != opmeta.MaxPhaseNames {
		t.Errorf("%d distinct phase names %v, want %d", len(names), names, opmeta.MaxPhaseNames)
	}
	if len(names) > opmeta.MaxPhaseNames {
		t.Errorf("%d distinct phase names exceed the cap", len(names))
	}

	// The bundle holds the series, and every evidence reader accepts it.
	if _, err := os.Stat(filepath.Join(sum.BundleDir, "histograms", "phase_nano:dns:browse.get.pb")); err != nil {
		t.Fatal(err)
	}
	if err := evidencecheck.ValidateBundleDir(sum.BundleDir); err != nil {
		t.Fatalf("bundle validation: %v", err)
	}
	s, err := summary.FromEvidenceDir(sum.BundleDir)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if m, ok := s.Metrics["phase_nano:dns"]; !ok || m.Count != total {
		t.Fatalf("summary phase_nano:dns = %+v (present %v)", m, ok)
	}
	ev, err := report.Load(sum.BundleDir)
	if err != nil {
		t.Fatalf("report load: %v", err)
	}
	if err := report.WriteText(ev, io.Discard, report.TextOptions{}); err != nil {
		t.Fatalf("report text: %v", err)
	}

	// /metrics, classic text: the phase histogram and bytes by scenario.
	addr := regexp.MustCompile(`metrics: http://(\S+)/metrics`).FindStringSubmatch(status.String())
	if addr == nil {
		t.Fatalf("no metrics address in %q", status.String())
	}
	fams := scrape(t, addr[1])
	var dnsBrowse uint64
	phases := map[string]bool{}
	for _, m := range fams[export.NamePhase].GetMetric() {
		l := map[string]string{}
		for _, lp := range m.GetLabel() {
			l[lp.GetName()] = lp.GetValue()
		}
		phases[l["phase"]] = true
		if l["scenario"] == "browse" && l["step"] == "get" && l["phase"] == "dns" {
			dnsBrowse = m.GetHistogram().GetSampleCount()
		}
	}
	if dnsBrowse != browse {
		t.Errorf("metrics dns browse/get count %d, want %d", dnsBrowse, browse)
	}
	if len(phases) != len(names) {
		t.Errorf("metrics phases %v, evidence %v", phases, names)
	}
	if got := sumCounter(fams[export.NameBytesSent], map[string]string{"scenario": "pay"}); got != float64(100*pay) {
		t.Errorf("metrics bytes sent pay %g, want %d", got, 100*pay)
	}

	// /metrics, OpenMetrics: trace exemplars on the duration buckets.
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr[1]+"/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text;version=1.0.0;q=0.5,text/plain;version=0.0.4;q=0.2")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != export.OpenMetricsContentType {
		t.Fatalf("content type %q", ct)
	}
	om := string(body)
	if !strings.HasSuffix(om, "# EOF\n") || !regexp.MustCompile(`(?m)^typhon_request_duration_seconds_bucket\{[^}]*\} \d+ # \{trace_id="[0-9a-f]{32}"\} \S+ \S+$`).MatchString(om) {
		t.Fatalf("OpenMetrics scrape lacks exemplars or # EOF:\n%s", om)
	}

	// Raw output: the phase columns, in ms.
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
	col := map[string]int{}
	for i, name := range rows[0] {
		col[name] = i
	}
	want := map[string]string{"blocked_ms": "0.000", "dns_ms": "1.000", "connect_ms": "2.000", "tls_ms": "3.000",
		"sending_ms": "0.100", "waiting_ms": "5.000", "receiving_ms": "0.001", "bytes_sent": "100", "bytes_recv": "1000"}
	for name, v := range want {
		i, ok := col[name]
		if !ok {
			t.Fatalf("raw header lacks %s: %v", name, rows[0])
		}
		if rows[1][i] != v {
			t.Errorf("raw %s = %q, want %q", name, rows[1][i], v)
		}
	}
}
