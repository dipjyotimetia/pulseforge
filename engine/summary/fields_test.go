package summary_test

import (
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/engine/report/reasons"
	"github.com/dipjyotimetia/pulseforge/engine/summary"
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
