package evidence

import (
	"math"
	"runtime"
	"strings"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// FuzzDecompress decodes arbitrary uploaded histogram bytes. Anything that
// decodes must have the default geometry.
func FuzzDecompress(f *testing.F) {
	h := NewLatencyHistogram()
	for _, v := range []int64{1_000, 5_000_000, 3_600_000_000_000} {
		_ = h.RecordValue(v)
	}
	seed, err := Compress(h)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("HISTFAAAAB54nJNpmSzMwMDAyAABzFCaEUoxMjIyMjMzMzMzA1kAAEcABJo="))
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := Decompress(data)
		if err != nil {
			return
		}
		if got.LowestTrackableValue() != LowestTrackableNano || got.HighestTrackableValue() != HighestTrackableNano {
			t.Fatalf("decoded geometry %d..%d", got.LowestTrackableValue(), got.HighestTrackableValue())
		}
	})
}

// An uploaded histogram declaring a wide geometry (1..MaxInt64 at 5
// significant digits) is refused from its header, before hdr.Decode
// allocates its counts array (about 47 MB from a few hundred bytes).
func TestDecompressRefusesGeometryBeforeAllocating(t *testing.T) {
	wide := hdr.New(1, math.MaxInt64, 5)
	data, err := wide.Encode(hdr.V2CompressedEncodingCookieBase)
	if err != nil {
		t.Fatal(err)
	}
	wide = nil
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = Decompress(data)
	runtime.ReadMemStats(&after)
	if err == nil || !strings.Contains(err.Error(), "differs from the default") {
		t.Fatalf("wide geometry: err %v, want a geometry refusal", err)
	}
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("upload %d bytes, allocated %d bytes before refusing it", len(data), alloc)
	if alloc > 4<<20 {
		t.Fatalf("a %d-byte histogram with a refused geometry cost %d MB of allocation before the geometry check", len(data), alloc>>20)
	}
}
