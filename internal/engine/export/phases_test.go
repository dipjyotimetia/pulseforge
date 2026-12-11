package export

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

func TestPhaseHistogramAndScenarioBytes(t *testing.T) {
	r := NewRegistry("r1", "w1")
	r.Declare("browse", "idle")
	ph := opmeta.PhasesFrom(map[string]int64{"dns": 0, "connect": int64(2 * time.Millisecond), "handshake": int64(time.Millisecond)})
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "200", LatencyNanos: int64(5 * time.Millisecond), BytesSent: 7, BytesRecv: 9})
	r.ObservePhases("browse", "get", &ph)
	r.ObservePhases("browse", "get", &ph)
	r.ObservePhases("browse", "get", nil)
	r.ObservePhases("browse", "get", &opmeta.PhaseSet{})
	r.ObserveRequest(Request{Scenario: "pay", Step: "post", Status: "200", LatencyNanos: -1, BytesSent: 3})

	var buf bytes.Buffer
	if err := WriteText(&buf, r.Gather()); err != nil {
		t.Fatal(err)
	}
	fams := parse(t, buf.String())
	got := map[string]uint64{}
	for _, m := range fams[NamePhase].GetMetric() {
		l := labels(m)
		if l["scenario"] != "browse" || l["step"] != "get" || l["run"] != "r1" || l["worker"] != "w1" {
			t.Fatalf("phase labels %v", l)
		}
		got[l["phase"]] = m.GetHistogram().GetSampleCount()
	}
	want := map[string]uint64{"dns": 2, "connect": 2, "handshake": 2}
	if len(got) != len(want) {
		t.Fatalf("phase series %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("phase %s count %d, want %d", k, got[k], v)
		}
	}
	sent := map[string]float64{}
	for _, m := range fams[NameBytesSent].GetMetric() {
		sent[labels(m)["scenario"]] = m.GetCounter().GetValue()
	}
	if len(sent) != 3 || sent["browse"] != 7 || sent["pay"] != 3 || sent["idle"] != 0 {
		t.Fatalf("bytes sent by scenario %v", sent)
	}
	if s, rcv := r.Bytes(); s != 10 || rcv != 9 {
		t.Fatalf("Bytes() %d/%d", s, rcv)
	}
}

// Request.Phases records like ObservePhases.
func TestRequestPhasesField(t *testing.T) {
	r := NewRegistry("r1", "")
	ph := opmeta.PhasesFrom(map[string]int64{"tls": 3})
	r.ObserveRequest(Request{Scenario: "s", Step: "x", Status: "200", LatencyNanos: 1, Phases: &ph})
	var n int
	for _, f := range r.Gather() {
		if f.Name == NamePhase {
			for _, h := range f.Hists {
				if h.Count == 1 {
					n++
				}
			}
		}
	}
	if n != 1 {
		t.Fatalf("phase series with one sample: %d", n)
	}
}

func TestWantsOpenMetrics(t *testing.T) {
	for accept, want := range map[string]bool{
		"":                             false,
		"text/plain; version=0.0.4":    false,
		"*/*":                          false,
		"application/openmetrics-text": true,
		"application/openmetrics-text; version=1.0.0":         true,
		"application/openmetrics-text;q=0":                    false,
		"text/plain;q=0.9,application/openmetrics-text;q=0.5": false,
		// Prometheus 3 default scrape protocols, minus protobuf.
		"application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.5,application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.3,text/plain;version=0.0.4;q=0.2,*/*;q=0.1": true,
	} {
		if got := WantsOpenMetrics(accept); got != want {
			t.Errorf("WantsOpenMetrics(%q) = %v, want %v", accept, got, want)
		}
	}
}

var (
	omMeta     = regexp.MustCompile(`^# (TYPE|HELP|UNIT) ([a-zA-Z_:][a-zA-Z0-9_:]*) ?(.*)$`)
	omSample   = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})? (\S+)( # \{trace_id="[0-9a-f]{32}"\} (\S+) (\S+))?$`)
	omLabelSet = regexp.MustCompile(`^\{([a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*")(,[a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*")*\}$`)
)

// checkOpenMetrics checks the OpenMetrics text rules the exposition relies
// on: metadata before samples, one block per family, counter samples
// suffixed _total under an unsuffixed family name, histogram series named
// after their family, exemplars only on buckets, and a final # EOF.
func checkOpenMetrics(t *testing.T, body string) (exemplars int) {
	t.Helper()
	if !strings.HasSuffix(body, "\n# EOF\n") {
		t.Fatalf("no trailing # EOF:\n%s", body)
	}
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	types := map[string]string{}
	var cur string
	for i, line := range lines[:len(lines)-1] {
		if m := omMeta.FindStringSubmatch(line); m != nil {
			if m[1] == "TYPE" {
				if _, dup := types[m[2]]; dup {
					t.Fatalf("line %d: family %s declared twice", i+1, m[2])
				}
				if strings.HasSuffix(m[2], "_total") {
					t.Fatalf("line %d: family name %s keeps _total", i+1, m[2])
				}
				types[m[2]] = m[3]
				cur = m[2]
			} else if m[2] != cur {
				t.Fatalf("line %d: %s metadata outside its family", i+1, m[1])
			}
			continue
		}
		m := omSample.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("line %d is not a valid sample: %q", i+1, line)
		}
		if m[2] != "" && !omLabelSet.MatchString(m[2]) {
			t.Fatalf("line %d: bad label set %q", i+1, m[2])
		}
		if _, err := strconv.ParseFloat(m[3], 64); err != nil {
			t.Fatalf("line %d: bad value %q", i+1, m[3])
		}
		var suffixes []string
		switch types[cur] {
		case "counter":
			suffixes = []string{"_total"}
		case "histogram":
			suffixes = []string{"_bucket", "_count", "_sum"}
		default:
			suffixes = []string{""}
		}
		ok := false
		for _, s := range suffixes {
			ok = ok || m[1] == cur+s
		}
		if !ok {
			t.Fatalf("line %d: sample %s outside family %s (%s)", i+1, m[1], cur, types[cur])
		}
		if m[4] != "" {
			if m[1] != cur+"_bucket" {
				t.Fatalf("line %d: exemplar on a non-bucket sample", i+1)
			}
			exemplars++
		}
	}
	return exemplars
}

func TestOpenMetricsExpositionWithExemplars(t *testing.T) {
	r := fed()
	tid := [16]byte{0xab, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xcd}
	at := time.Unix(1765000000, 250_000_000)
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "200", LatencyNanos: int64(4200 * time.Microsecond), TraceID: tid})
	// A later op in the same bucket replaces the exemplar; time.Now is used,
	// so set one directly through the histogram for a fixed timestamp.
	h, _ := r.duration.Load(stepKey{"browse", "get"})
	h.(*Histogram).ObserveExemplar(int64(4500*time.Microsecond), tid, at)

	var buf bytes.Buffer
	if err := WriteOpenMetrics(&buf, r.Gather()); err != nil {
		t.Fatal(err)
	}
	body := buf.String()
	if n := checkOpenMetrics(t, body); n != 1 {
		t.Fatalf("%d exemplars, want 1:\n%s", n, body)
	}
	want := `pulseforge_request_duration_seconds_bucket{run="r1",scenario="browse",step="get",worker="local",le="0.005"} 3 # {trace_id="ab0102030405060708090a0b0c0d0ecd"} 0.0045 1765000000.250`
	if !strings.Contains(body, want+"\n") {
		t.Fatalf("exemplar line missing, want\n%s\nin\n%s", want, body)
	}
	for _, s := range []string{
		"# TYPE pulseforge_requests counter\n",
		"# TYPE pulseforge_request_phase_seconds histogram\n",
		`le="1.0"}`, `le="+Inf"}`,
		`pulseforge_data_sent_bytes_total{run="r1",scenario="browse",worker="local"} 200` + "\n",
	} {
		if !strings.Contains(body, s) {
			t.Errorf("missing %q", s)
		}
	}
	// The classic text format never carries exemplars and is unchanged.
	buf.Reset()
	if err := WriteText(&buf, r.Gather()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "trace_id") || strings.Contains(buf.String(), "# EOF") {
		t.Fatal("text format carries OpenMetrics-only content")
	}
	parse(t, buf.String())
}

func TestHandlerNegotiatesFormat(t *testing.T) {
	r := fed()
	r.ObserveRequest(Request{Scenario: "browse", Step: "get", Status: "200", LatencyNanos: 1e6, TraceID: [16]byte{1}})
	srv := httptest.NewServer(Handler(r))
	defer srv.Close()
	get := func(accept string) (string, string) {
		req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.Header.Get("Content-Type"), string(b)
	}
	ct, body := get("")
	if ct != ContentType || strings.Contains(body, "# EOF") {
		t.Fatalf("default: %s", ct)
	}
	parse(t, body)
	ct, body = get("application/openmetrics-text;version=1.0.0;q=0.5,text/plain;version=0.0.4;q=0.2")
	if ct != OpenMetricsContentType {
		t.Fatalf("openmetrics content type %q", ct)
	}
	if checkOpenMetrics(t, body) != 1 {
		t.Fatalf("want one exemplar:\n%s", body)
	}
}

func TestRawPhaseColumns(t *testing.T) {
	if RawColumns[rawFixed] != "blocked_ms" || RawColumns[len(RawColumns)-1] != "receiving_ms" || len(RawColumns) != rawFixed+opmeta.NumPhases {
		t.Fatalf("RawColumns %v", RawColumns)
	}
	dir := t.TempDir()
	ph := opmeta.PhasesFrom(map[string]int64{"dns": 1_234_567, "waiting": 0, "rtt": 5})
	rec := RawRecord{TS: time.Unix(1700000000, 0), Scenario: "s", Step: "x", Status: "200", LatencyMs: 2, Worker: "local", Phases: ph}
	none := rec
	none.Phases = opmeta.PhaseSet{}
	for _, name := range []string{"r.csv", "r.jsonl"} {
		w, err := OpenRaw(filepath.Join(dir, name), 1)
		if err != nil {
			t.Fatal(err)
		}
		w.Write(rec)
		w.Write(none)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	f, _ := os.Open(filepath.Join(dir, "r.csv"))
	rows, err := csv.NewReader(f).ReadAll()
	f.Close()
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows %v err %v", rows, err)
	}
	col := func(name string) int {
		for i, c := range rows[0] {
			if c == name {
				return i
			}
		}
		t.Fatalf("no column %s", name)
		return -1
	}
	if rows[1][col("dns_ms")] != "1.235" || rows[1][col("waiting_ms")] != "0.000" || rows[1][col("tls_ms")] != "" {
		t.Fatalf("phase cells %v", rows[1])
	}
	for _, p := range opmeta.Phases {
		if rows[2][col(p+"_ms")] != "" {
			t.Fatalf("row without phases has %s=%q", p, rows[2][col(p+"_ms")])
		}
	}
	jf, _ := os.Open(filepath.Join(dir, "r.jsonl"))
	defer jf.Close()
	sc := bufio.NewScanner(jf)
	var docs []map[string]any
	for sc.Scan() {
		var d map[string]any
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, d)
	}
	if len(docs) != 2 {
		t.Fatalf("jsonl rows %d", len(docs))
	}
	if docs[0]["dns_ms"] != 1.235 || docs[0]["waiting_ms"] != 0.0 {
		t.Fatalf("jsonl phases %v", docs[0])
	}
	if _, ok := docs[0]["tls_ms"]; ok {
		t.Fatalf("unreported tls present: %v", docs[0])
	}
	if _, ok := docs[0]["rtt_ms"]; ok {
		t.Fatalf("extra phase written: %v", docs[0])
	}
	for _, p := range opmeta.Phases {
		if _, ok := docs[1][p+"_ms"]; ok {
			t.Fatalf("row without phases has %s: %v", p, docs[1])
		}
	}
}

func BenchmarkObserveRequestAndPhases(b *testing.B) {
	r := NewRegistry("r", "")
	ph := opmeta.PhasesFrom(map[string]int64{"blocked": 1, "dns": 2, "connect": 3, "tls": 4, "sending": 5, "waiting": 6, "receiving": 7})
	q := Request{Scenario: "s", Step: "x", Status: "200", LatencyNanos: 1e6, BytesSent: 1, BytesRecv: 1}
	b.ReportAllocs()
	for b.Loop() {
		r.ObserveRequest(q)
		r.ObservePhases(q.Scenario, q.Step, &ph)
	}
}
