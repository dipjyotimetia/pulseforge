package humanize

import "testing"

// A fraction below 1 never prints as 100%: 4 failed checks in 10,000
// must not read as all passed. Mirrors "<0.01%" at the bottom end.
func TestPctBelowOneIsNotHundred(t *testing.T) {
	for _, frac := range []float64{0.9996, 0.9999, 0.99999} {
		if got := Pct(frac); got == "100%" {
			t.Errorf("Pct(%v) = %q: a fraction below 1 must not print as 100%%", frac, got)
		}
	}
	for frac, want := range map[float64]string{0.9996: "99.96%", 0.9999: "99.99%", 0.99999: ">99.99%", 0.9994: "99.9%"} {
		if got := Pct(frac); got != want {
			t.Errorf("Pct(%v) = %q, want %q", frac, got, want)
		}
	}
	if got := Pct(1); got != "100%" {
		t.Errorf("Pct(1) = %q, want 100%%", got)
	}
}
