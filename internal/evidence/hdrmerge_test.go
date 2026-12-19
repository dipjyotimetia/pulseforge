package evidence

import (
	"bytes"
	"math/rand/v2"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// The accumulator must encode exactly what a dense decode, merge and encode
// gives, for empty inputs, single values at both ends of the range and
// random spreads.
func TestAccumulatorMatchesDenseMerge(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	acc := NewAccumulator()
	for trial := range 200 {
		n := 1 + rng.IntN(6)
		var inputs [][]byte
		var dense *hdr.Histogram
		for i := range n {
			h := NewLatencyHistogram()
			switch (trial + i) % 5 {
			case 0: // empty
			case 1:
				_ = h.RecordValue(HighestTrackableNano)
				_ = h.RecordValue(LowestTrackableNano)
			default:
				for range rng.IntN(2000) {
					_ = h.RecordValues(LowestTrackableNano+rng.Int64N(int64(1)<<uint(10+rng.IntN(30))), 1+rng.Int64N(3))
				}
			}
			b, err := Compress(h)
			if err != nil {
				t.Fatal(err)
			}
			inputs = append(inputs, b)
			d, err := Decompress(b)
			if err != nil {
				t.Fatal(err)
			}
			if dense == nil {
				dense = d
			} else {
				dense.Merge(d)
			}
		}
		want, err := Compress(dense)
		if err != nil {
			t.Fatal(err)
		}
		acc.Reset()
		for _, b := range inputs {
			if err := acc.Add(b); err != nil {
				t.Fatal(err)
			}
		}
		got, err := acc.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("trial %d: accumulator bytes differ from the dense merge", trial)
		}
		if acc.Count() != dense.TotalCount() {
			t.Fatalf("trial %d: count %d, dense %d", trial, acc.Count(), dense.TotalCount())
		}
	}
}

// Inputs a dense decode refuses are refused, and leave the sum unchanged.
func TestAccumulatorRefusesWhatDecompressRefuses(t *testing.T) {
	good := NewLatencyHistogram()
	_ = good.RecordValue(5000)
	gb, _ := Compress(good)
	wide, _ := Compress(hdr.New(1, 1<<62, 5))
	acc := NewAccumulator()
	if err := acc.Add(gb); err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{
		"foreign geometry": wide,
		"not base64":       []byte("%%%"),
		"truncated":        gb[:len(gb)/2],
		"empty":            nil,
	} {
		if _, derr := Decompress(b); derr == nil {
			t.Fatalf("%s: Decompress accepted it", name)
		}
		if err := acc.Add(b); err == nil {
			t.Fatalf("%s: accumulator accepted what Decompress refuses", name)
		}
	}
	if acc.Count() != 1 {
		t.Fatalf("count %d after refused inputs, want 1", acc.Count())
	}
}

func FuzzAccumulatorAgreesWithDecompress(f *testing.F) {
	h := NewLatencyHistogram()
	_ = h.RecordValue(123456)
	b, _ := Compress(h)
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, derr := Decompress(data)
		acc := NewAccumulator()
		aerr := acc.Add(data)
		if (derr == nil) != (aerr == nil) {
			t.Fatalf("Decompress err %v, accumulator err %v", derr, aerr)
		}
	})
}
