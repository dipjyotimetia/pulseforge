package evidence

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

// A packed histogram encodes to the same bytes as the dense one with the
// same samples, and reads the same percentiles: bundles written from
// either are indistinguishable.
func TestPackedEncodesLikeDense(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{0, 1, 7, 1000, 50_000} {
		d, p := NewLatencyHistogram(), NewPackedHistogram()
		for range n {
			var v int64
			switch rng.IntN(4) {
			case 0:
				v = rng.Int64N(2_000) // below the floor: clamped
			case 1:
				v = 1_000_000 + rng.Int64N(500_000_000)
			case 2:
				v = rng.Int64N(HighestTrackableNano * 2) // above: clamped
			default:
				v = int64(rng.ExpFloat64() * 5e6)
			}
			RecordClamped(p, v)
			if v < LowestTrackableNano {
				v = LowestTrackableNano
			} else if v > HighestTrackableNano {
				v = HighestTrackableNano
			}
			_ = d.RecordValue(v)
		}
		db, err := Compress(d)
		if err != nil {
			t.Fatal(err)
		}
		pb, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(db, pb) {
			t.Fatalf("n=%d: packed encoding differs from dense", n)
		}
		back := Dense(p)
		for _, q := range []float64{0, 50, 90, 99, 99.9, 100} {
			if a, b := d.ValueAtPercentile(q), back.ValueAtPercentile(q); a != b {
				t.Fatalf("n=%d p%v: dense %d, packed %d", n, q, a, b)
			}
		}
		if d.TotalCount() != p.TotalCount() || d.Max() != p.Max() || d.Min() != p.Min() {
			t.Fatalf("n=%d: totals or extrema differ", n)
		}
	}
}

// A payload decoded sparse reads the same statistics as decoded dense, so
// the report and summary.json may hold either.
func TestDecompressPackedReadsLikeDense(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{1, 5, 1000, 50_000} {
		d := NewLatencyHistogram()
		for range n {
			_ = d.RecordValue(LowestTrackableNano + int64(rng.ExpFloat64()*3e6))
		}
		raw, err := Compress(d)
		if err != nil {
			t.Fatal(err)
		}
		dd, err := Decompress(raw)
		if err != nil {
			t.Fatal(err)
		}
		p, err := DecompressPacked(raw)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []float64{0, 1, 50, 90, 95, 99, 99.9, 100} {
			if a, b := dd.ValueAtPercentile(q), p.ValueAtPercentile(q); a != b {
				t.Fatalf("n=%d p%v: dense %d, packed %d", n, q, a, b)
			}
		}
		if dd.TotalCount() != p.TotalCount() || dd.Max() != p.Max() || dd.Min() != p.Min() || dd.Mean() != p.Mean() {
			t.Fatalf("n=%d: count/min/max/mean differ: dense %d %d %d %v, packed %d %d %d %v", n,
				dd.TotalCount(), dd.Min(), dd.Max(), dd.Mean(), p.TotalCount(), p.Min(), p.Max(), p.Mean())
		}
	}
	if _, err := DecompressPacked([]byte("junk")); err == nil {
		t.Error("junk payload decoded")
	}
}
