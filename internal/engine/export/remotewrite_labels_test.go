package export

import (
	"testing"
	"time"
)

// The remote-write 1.0 spec says a sample's label set "MUST NOT contain any
// empty label names or values" (a scrape drops empty-valued labels, so
// Prometheus itself never sends one). A successful request's series has
// error_class="", which the writer must leave out rather than send empty.
func TestRemoteWriteSendsEmptyLabelValues(t *testing.T) {
	r := NewRegistry("run-1", "w1")
	r.ObserveRequest(Request{Scenario: "s", Step: "st", Status: "200", LatencyNanos: 1e6})
	series := decodeWriteRequest(t, EncodeWriteRequest(r.Gather(), time.Unix(1, 0)))
	var bad []string
	for _, s := range series {
		for k, v := range s.labels {
			if v == "" {
				bad = append(bad, s.labels["__name__"]+"{"+k+`=""}`)
			}
		}
	}
	if len(bad) > 0 {
		t.Fatalf("remote-write series carry empty label values: %v", bad)
	}
}
