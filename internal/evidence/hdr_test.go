package evidence_test

import (
	"testing"

	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func TestHDRRoundTrip(t *testing.T) {
	h := iev.NewLatencyHistogram()
	if err := h.RecordValue(42_000); err != nil {
		t.Fatal(err)
	}
	compressed, err := iev.Compress(h)
	if err != nil {
		t.Fatal(err)
	}
	back, err := iev.Decompress(compressed)
	if err != nil {
		t.Fatal(err)
	}
	if back.TotalCount() != 1 {
		t.Fatalf("count %d", back.TotalCount())
	}
}
