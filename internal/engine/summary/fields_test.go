package summary_test

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/engine/report/reasons"
	"github.com/dipjyotimetia/pulseforge/internal/engine/summary"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// summary/v1 gains reasons, scenarios, checks and data without changing
// any existing field.
func TestSummaryAddedFields(t *testing.T) {
	dir := t.TempDir()
	counters := map[string]uint64{
		"ops.total": 1000, "ops.failed": 30, "ops.status.200": 970, "ops.status.500": 30,
		"journeys.shop.completed": 585, "journeys.shop.failed": 415, "journeys.browse.completed": 100, "journeys.browse.interrupted": 2,
		"journey.failed.op_failed": 415, "journey.failed.op_failed@pay": 400,
		"checks.status is 200.total": 100, "checks.status is 200.pass": 97,
		"bytes.sent": 20_000, "bytes.received": 1_000_000,
	}
	raw, _ := json.Marshal(counters)
	must(t, os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644))
	must(t, os.MkdirAll(filepath.Join(dir, "histograms"), 0o755))
	h := iev.NewLatencyHistogram()
	for i := int64(1); i <= 100; i++ {
		_ = h.RecordValue(i * 1_000_000)
	}
	msg, err := iev.ToProto("journey_nano:shop", h)
	must(t, err)
	b, _ := proto.Marshal(msg)
	must(t, os.WriteFile(filepath.Join(dir, "histograms", "journey_nano:shop.pb"), b, 0o644))
	must(t, os.WriteFile(filepath.Join(dir, "run.json"), []byte(`{"run_id":"r1","start_unix_nano":1000000000,"end_unix_nano":11000000000,"exit_code":1}`), 0o644))
	must(t, os.WriteFile(filepath.Join(dir, "validity.json"), []byte(`[]`), 0o644))
	must(t, os.WriteFile(filepath.Join(dir, "objectives.json"), []byte(`[{"metric_key":"shop.pay.latency_nano","statistic":"p95","observed":1e7,"limit":5e7,"comparison":"lte","passed":true}]`), 0o644))

	s, err := summary.FromEvidenceDir(dir)
	must(t, err)
	if s.Verdict != "FAIL" || len(s.Thresholds) != 1 || s.StatusCodes["500"] != 30 {
		t.Fatalf("existing fields: %+v", s)
	}
	if len(s.Reasons) != 2 || s.Reasons[0].Kind != reasons.KindJourneys || !strings.Contains(s.Reasons[0].Message, "most often op_failed at pay (400)") || s.Reasons[1].Kind != reasons.KindInterrupted {
		t.Errorf("reasons %+v", s.Reasons)
	}
	shop := s.Scenarios["shop"]
	if shop.Started != 1000 || shop.Failed != 415 || shop.FailureRate != 0.415 || shop.RatePerS != 100 || shop.Duration == nil || shop.Duration.P50Ms < 49.9 || shop.Duration.P50Ms > 50.1 {
		t.Errorf("shop %+v (duration %+v)", shop, shop.Duration)
	}
	if br := s.Scenarios["browse"]; br.Interrupted != 2 || br.Duration != nil {
		t.Errorf("browse %+v", br)
	}
	if len(s.Checks) != 1 || s.Checks[0].Name != "status is 200" || s.Checks[0].Failed != 3 || s.Checks[0].PassRate != 0.97 {
		t.Errorf("checks %+v", s.Checks)
	}
	if s.Data == nil || s.Data.BytesReceived != 1_000_000 || s.Data.ReceivedPerS != 100_000 {
		t.Errorf("data %+v", s.Data)
	}
	// Round trip through the file, and JUnit's verdict case says why.
	must(t, summary.Write(dir, s))
	back, err := summary.Read(filepath.Join(dir, summary.FileName))
	must(t, err)
	if len(back.Reasons) != 2 || back.Scenarios["shop"].Failed != 415 {
		t.Errorf("round trip %+v", back)
	}
	x, err := summary.JUnit(back)
	must(t, err)
	var doc struct {
		Suites []struct {
			Cases []struct {
				Name    string `xml:"name,attr"`
				Failure *struct {
					Message string `xml:"message,attr"`
				} `xml:"failure"`
			} `xml:"testcase"`
		} `xml:"testsuite"`
	}
	must(t, xml.Unmarshal(x, &doc))
	cases := doc.Suites[0].Cases
	v := cases[len(cases)-1]
	if v.Name != "verdict" || v.Failure == nil || !strings.Contains(v.Failure.Message, "415 journeys failed") {
		t.Errorf("verdict case %+v", v)
	}
}

// A passing run still writes "reasons": [] so readers need no null check.
func TestSummaryReasonsNeverNull(t *testing.T) {
	s := summary.Build(summary.Input{Run: "x"})
	raw, err := json.Marshal(s)
	must(t, err)
	if !strings.Contains(string(raw), `"reasons":[]`) || strings.Contains(string(raw), `"scenarios"`) || strings.Contains(string(raw), `"data"`) {
		t.Errorf("%s", raw)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// summary/v1 gains phases (run-wide and per step, in ms) and data per
// scenario, read from a merged directory whose histogram files are named
// apart from their series keys (the key inside the file is authoritative).
func TestSummaryPhasesAndScenarioBytes(t *testing.T) {
	dir := t.TempDir()
	counters := map[string]uint64{
		"ops.total": 20, "bytes.sent": 3_000, "bytes.received": 120_000,
		"bytes.shop.sent": 2_000, "bytes.shop.received": 100_000, "bytes.browse.sent": 1_000, "bytes.browse.received": 20_000,
		"journeys.web.v2.completed": 5, // a scenario name with a '.'
	}
	raw, _ := json.Marshal(counters)
	must(t, os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644))
	must(t, os.WriteFile(filepath.Join(dir, "run.json"), []byte(`{"run_id":"r2","start_unix_nano":1000000000,"end_unix_nano":11000000000,"exit_code":0}`), 0o644))
	must(t, os.WriteFile(filepath.Join(dir, "validity.json"), []byte(`[]`), 0o644))
	must(t, os.MkdirAll(filepath.Join(dir, "histograms"), 0o755))
	vals := func(v int64, n int) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = v
		}
		return out
	}
	hists := map[string][]int64{
		"shop.pay.latency_nano":                    vals(30e6, 10),
		"phase_nano:waiting":                       append(vals(18e6, 10), vals(2e6, 10)...),
		"phase_nano:connect":                       append(vals(0, 10), vals(3e6, 10)...),
		"phase_nano:dns":                           vals(800, 20), // under 1us: 0
		"phase_nano:waiting:shop.pay":              vals(18e6, 10),
		"phase_nano:connect:shop.pay":              vals(0, 10),
		"phase_nano:waiting:browse.GET /v1.2/home": vals(2e6, 10),
		"phase_nano:connect:browse.GET /v1.2/home": vals(3e6, 10),
		"phase_nano:waiting:web.v2.login":          vals(4e6, 5),
		"phase_nano:quic_handshake":                vals(1e6, 5),
	}
	i := 0
	for k, vs := range hists {
		h := iev.NewLatencyHistogram()
		for _, v := range vs {
			must(t, h.RecordValue(v))
		}
		msg, err := iev.ToProto(k, h)
		must(t, err)
		b, _ := proto.Marshal(msg)
		must(t, os.WriteFile(filepath.Join(dir, "histograms", fmt.Sprintf("s%02d.pb", i)), b, 0o644))
		i++
	}

	s, err := summary.FromEvidenceDir(dir)
	must(t, err)
	if _, ok := s.Metrics["shop.pay.latency_nano"]; !ok {
		t.Fatalf("metrics keyed by file name, not series key: %v", s.Metrics)
	}
	p := s.Phases
	if p == nil {
		t.Fatal("no phases")
	}
	if want := []string{"dns", "connect", "waiting", "quic_handshake"}; !slices.Equal(p.Names, want) {
		t.Errorf("names %v, want %v", p.Names, want)
	}
	if w := p.Run["waiting"]; w.Count != 20 || w.AvgMs < 9.99 || w.AvgMs > 10.01 || w.MedMs < 1.99 || w.MedMs > 2.01 || w.MaxMs < 17.9 || w.MaxMs > 18.1 {
		t.Errorf("run waiting %+v", w)
	}
	if d := p.Run["dns"]; d.Count != 20 || d.AvgMs != 0 || d.MaxMs != 0 {
		t.Errorf("dns under the 1us floor should be 0: %+v", d)
	}
	step := func(scenario, name string) map[string]summary.Phase {
		for _, st := range p.Steps {
			if st.Scenario == scenario && st.Step == name {
				return st.Phases
			}
		}
		t.Errorf("no step %s / %s in %+v", scenario, name, p.Steps)
		return nil
	}
	if len(p.Steps) != 3 {
		t.Errorf("steps %+v", p.Steps)
	}
	if c := step("shop", "pay")["connect"]; c.Count != 10 || c.P99Ms != 0 {
		t.Errorf("shop/pay connect %+v", c)
	}
	// Scenario names from the counters split the keys: "browse" from its
	// bytes, "web.v2" from its journeys.
	if c := step("browse", "GET /v1.2/home")["connect"]; c.P95Ms < 2.99 || c.P95Ms > 3.01 {
		t.Errorf("browse / GET /v1.2/home connect %+v", c)
	}
	if w := step("web.v2", "login")["waiting"]; w.Count != 5 {
		t.Errorf("web.v2 / login waiting %+v", w)
	}
	if s.Data == nil || s.Data.BytesReceived != 120_000 || len(s.Data.Scenarios) != 2 {
		t.Fatalf("data %+v", s.Data)
	}
	if sh := s.Data.Scenarios["shop"]; sh.BytesSent != 2_000 || sh.BytesReceived != 100_000 || sh.ReceivedPerS != 10_000 {
		t.Errorf("shop data %+v", sh)
	}

	// The new fields round-trip, and older fields keep their names.
	must(t, summary.Write(dir, s))
	raw, err = os.ReadFile(filepath.Join(dir, summary.FileName))
	must(t, err)
	for _, want := range []string{`"phases": {`, `"names": [`, `"avg_ms":`, `"med_ms":`, `"scenario": "shop",`, `"step": "pay",`, `"scenarios": {`, `"bytes_received": 100000`, `"schema_version": "summary/v1"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("summary.json lacks %s", want)
		}
	}
	back, err := summary.Read(filepath.Join(dir, summary.FileName))
	must(t, err)
	if back.Phases == nil || back.Phases.Run["waiting"] != p.Run["waiting"] || back.Data.Scenarios["browse"].BytesSent != 1_000 {
		t.Errorf("round trip %+v %+v", back.Phases, back.Data)
	}
}

// A run without phase or per-scenario byte keys writes neither field.
func TestSummaryNoPhases(t *testing.T) {
	s := summary.Build(summary.Input{Run: "x", Counters: map[string]uint64{"bytes.sent": 10, "bytes.received": 20}})
	raw, err := json.Marshal(s)
	must(t, err)
	if strings.Contains(string(raw), `"phases"`) || strings.Contains(string(raw), `"scenarios"`) || !strings.Contains(string(raw), `"data":{"bytes_sent":10`) {
		t.Errorf("%s", raw)
	}
}
