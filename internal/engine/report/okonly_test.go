package report

import (
	"bytes"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// A step with errors also shows its successful requests' percentiles,
// from the ok: series, next to the all-requests ones; a step where none
// succeeded says so.
func TestTextShowsSucceededOnlyLatency(t *testing.T) {
	const key = "s.get.latency_nano"
	ms := int64(time.Millisecond)
	ev := &Evidence{
		RunID:    "r",
		Counters: map[string]uint64{"ops.total": 4, "ops.failed": 2, key + ".total": 4, key + ".errors": 2},
		Histograms: map[string]*hdr.Histogram{
			key:                   hist(ms, ms, 100*ms, 100*ms),
			record.OKPrefix + key: hist(100*ms, 100*ms),
		},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	var line string
	for l := range strings.SplitSeq(buf.String(), "\n") {
		if strings.Contains(l, "succeeded only") {
			line = l
		}
	}
	if !strings.Contains(line, "100 ms") {
		t.Fatalf("no succeeded-only row with the successes' 100 ms:\n%s", buf.String())
	}

	ev.Counters[key+".errors"] = 4
	delete(ev.Histograms, record.OKPrefix+key)
	buf.Reset()
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "succeeded only: none") {
		t.Fatalf("all failed: no 'succeeded only: none' row:\n%s", buf.String())
	}
}

// Rates are over the send window when the evidence records one, not over
// the collection window that includes the graceful drain.
func TestTextRatesOverSendWindow(t *testing.T) {
	start := time.Unix(1000, 0)
	ev := &Evidence{
		RunID: "r", Start: start, End: start.Add(10 * time.Second),
		SendWindow: 8 * time.Second, Drain: 2 * time.Second,
		Counters:   map[string]uint64{"ops.total": 80},
		Histograms: map[string]*hdr.Histogram{},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "10/s mean") || !strings.Contains(out, "drain") {
		t.Fatalf("want 80 requests over the 8 s send window (10/s) and the drain shown:\n%s", out)
	}
}
