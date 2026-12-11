package cli

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/capacity"
)

// When every probe passes, --high was never probed: `capacity` must not
// print "knee  <x>/s passes; <high>/s fails", a failure that was never
// measured, but say that no probe failed up to --high.
func TestCapacityKneeClaimsUnprobedHighFails(t *testing.T) {
	var probed []float64
	res, err := capacity.Discover(context.Background(), 1, 100, 6, func(_ context.Context, rate float64) (bool, string) {
		probed = append(probed, rate)
		return true, ""
	})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	writeKnee(&out, res)
	for _, r := range probed {
		if r == 100 {
			return
		}
	}
	if strings.Contains(out.String(), "100.00/s fails") {
		t.Fatalf("no probe at 100/s failed (probed %v, all passed), but capacity prints: %s", probed, strings.TrimSpace(out.String()))
	}
	if !strings.Contains(out.String(), "no probe failed up to --high 100.00/s") {
		t.Fatalf("all probes passed (probed %v), but capacity does not say no failure was found up to --high: %s", probed, strings.TrimSpace(out.String()))
	}
}
