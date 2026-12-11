package cel

import "testing"

func TestUnitFromBitsStaysBelowOne(t *testing.T) {
	for _, u := range []uint64{0, 1, 1 << 63, ^uint64(0) - 1024, ^uint64(0) - 1, ^uint64(0)} {
		if f := unitFromBits(u); f < 0 || f >= 1 {
			t.Fatalf("unitFromBits(%d) = %v", u, f)
		}
	}
}
