package run

import "testing"

// An operator's GOGC decides the pacing: no reserve is held then.
func TestGCFloorRespectsGOGC(t *testing.T) {
	t.Setenv("GOGC", "200")
	if n := testing.AllocsPerRun(10, func() { holdGCFloor()() }); n != 0 {
		t.Fatalf("held a reserve with GOGC set (%v allocs)", n)
	}
}
