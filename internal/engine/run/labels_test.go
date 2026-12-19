package run

import (
	"strconv"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/interp"
)

// An out-of-process adapter can report any error class or native code.
// The engine keeps the first distinct ones and folds the rest into
// "other", so neither the evidence counters nor the Prometheus series
// grow without bound; the engine's own classes always pass.
func TestLabelBoundsCapSidecarValues(t *testing.T) {
	b := newLabelBounds()
	classes := map[string]bool{}
	for i := range 1000 {
		op := interp.OpSample{ErrorClass: "req-" + strconv.Itoa(i)}
		b.bound(&op)
		classes[op.ErrorClass] = true
	}
	if len(classes) != maxErrorClasses+1 || !classes[OtherErrorClass] {
		t.Fatalf("%d distinct classes, want %d plus %q", len(classes), maxErrorClasses, OtherErrorClass)
	}
	for _, c := range []string{"timeout", "transport", interp.CutOffClass, "http_status"} {
		op := interp.OpSample{ErrorClass: c}
		b.bound(&op)
		if op.ErrorClass != c {
			t.Fatalf("engine class %q became %q", c, op.ErrorClass)
		}
	}
	op := interp.OpSample{ErrorClass: "bad class\n" + strings.Repeat("x", 200)}
	if b.bound(&op); op.ErrorClass != OtherErrorClass {
		// The set is full; a fresh set shows the sanitized form.
		t.Fatalf("got %q", op.ErrorClass)
	}
	fresh := newLabelBounds()
	op = interp.OpSample{ErrorClass: "bad class\n" + strings.Repeat("x", 200)}
	fresh.bound(&op)
	if len(op.ErrorClass) != maxClassLen || strings.ContainsAny(op.ErrorClass, " \n") {
		t.Fatalf("not sanitized: %q", op.ErrorClass)
	}

	dropped := 0
	for i := range 1000 {
		op := interp.OpSample{NativeCode: int32(10_000 + i)}
		if b.bound(&op) {
			dropped++
			if op.NativeCode != 0 {
				t.Fatal("a dropped code must be cleared")
			}
		}
	}
	if dropped != 1000-maxNativeCodes {
		t.Fatalf("dropped %d codes, want %d", dropped, 1000-maxNativeCodes)
	}
	for _, code := range []int32{200, 503, 14} {
		op := interp.OpSample{NativeCode: code}
		if b.bound(&op) || op.NativeCode != code {
			t.Fatalf("HTTP or gRPC code %d dropped", code)
		}
	}
}
