package report

import (
	"bytes"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Apdex counts a sample "satisfied at or under T" (Prometheus le is
// inclusive): samples at exactly T are satisfied, at exactly 4T tolerating.
func TestApdexSampleAtTIsSatisfied(t *testing.T) {
	T := 500 * time.Millisecond
	h := hist(int64(T), int64(T), int64(T), int64(T))
	if got := apdex(h, nil, T, 0, 4); got != 1 {
		t.Errorf("apdex of 4 samples at exactly T = %v, want 1 (all satisfied)", got)
	}
	// 2 s = 4T is still tolerating (score 0.5 each).
	h4 := hist(int64(4*T), int64(4*T))
	if got := apdex(h4, nil, T, 0, 2); got != 0.5 {
		t.Errorf("apdex of 2 samples at exactly 4T = %v, want 0.5 (tolerating)", got)
	}
}

// With no recorded window (Duration 0) the data line shows no rate, as
// request throughput does, instead of dividing by a tiny duration.
func TestTextDataRateWithoutDuration(t *testing.T) {
	ev := &Evidence{
		RunID:      "r",
		Counters:   map[string]uint64{"ops.total": 10, "bytes.received": 5000, "bytes.sent": 1000},
		Histograms: map[string]*hdr.Histogram{},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "/s in") && strings.Contains(line, "TB") {
			t.Errorf("data line with unknown duration shows an absurd rate: %q", strings.TrimSpace(line))
		}
	}
}

// With the success-only series, a fast failure is frustrated, not
// satisfied: two fast successes and two fast failures score 0.5.
func TestApdexWithSuccessSeriesCountsFastFailuresOnce(t *testing.T) {
	const T = 500 * time.Millisecond
	all := iev.NewLatencyHistogram()
	ok := iev.NewLatencyHistogram()
	for range 4 {
		_ = all.RecordValue(int64(time.Millisecond))
	}
	for range 2 {
		_ = ok.RecordValue(int64(time.Millisecond))
	}
	if got := apdex(all, ok, T, 2, 4); got != 0.5 {
		t.Fatalf("apdex = %v, want 0.5", got)
	}
	if got := apdex(all, nil, T, 2, 4); got != 0.5 {
		t.Fatalf("legacy apdex = %v, want 0.5", got)
	}
}
