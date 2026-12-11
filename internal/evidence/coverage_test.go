package evidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

func TestFileDigest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	d, n, err := FileDigest(path)
	if err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	want := sha256.Sum256([]byte("abc"))
	if !bytes.Equal(d, want[:]) {
		t.Fatalf("digest %x", d)
	}
	if _, _, err := FileDigest(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing file accepted")
	}
	if _, _, err := FileDigest(t.TempDir()); err == nil {
		t.Fatal("a directory has no digest")
	}
}

func TestBundleDigestIsOrderIndependent(t *testing.T) {
	a, b := sha256.Sum256([]byte("a")), sha256.Sum256([]byte("b"))
	m1 := map[string][]byte{"x/a": a[:], "y/b": b[:]}
	m2 := map[string][]byte{"y/b": b[:], "x/a": a[:]}
	if !bytes.Equal(BundleDigest(m1), BundleDigest(m2)) {
		t.Fatal("map order changed the digest")
	}
	// Path order, not value order: swapping which path holds which digest
	// changes the result.
	if bytes.Equal(BundleDigest(m1), BundleDigest(map[string][]byte{"x/a": b[:], "y/b": a[:]})) {
		t.Fatal("digest ignores which member holds which content")
	}
	h := sha256.New()
	h.Write(a[:])
	h.Write(b[:])
	if !bytes.Equal(BundleDigest(m1), h.Sum(nil)) {
		t.Fatal("not the hash of member digests in path order")
	}
	empty := sha256.Sum256(nil)
	if !bytes.Equal(BundleDigest(nil), empty[:]) {
		t.Fatal("empty bundle")
	}
}

func TestHexDigestRoundTrip(t *testing.T) {
	d := sha256.Sum256([]byte("x"))
	s := HexDigest(d[:])
	if s != hex.EncodeToString(d[:]) {
		t.Fatal(s)
	}
	back, err := ParseHexDigest(s)
	if err != nil || !bytes.Equal(back, d[:]) {
		t.Fatalf("%x %v", back, err)
	}
	if _, err := ParseHexDigest("zz"); err == nil {
		t.Fatal("bad hex accepted")
	}
	if _, err := ParseHexDigest("abcd"); err == nil {
		t.Fatal("short digest accepted")
	}
}

func TestDefaultConfigMatchesConstants(t *testing.T) {
	c := DefaultConfig()
	if c.GetLowestTrackableNano() != LowestTrackableNano || c.GetHighestTrackableNano() != HighestTrackableNano || c.GetSignificantFigures() != SignificantFigures {
		t.Fatalf("%+v", c)
	}
}

func TestCompressRoundTripAndGeometry(t *testing.T) {
	h := NewLatencyHistogram()
	for _, v := range []int64{1_000, 2_000_000, 50_000_000} {
		if err := h.RecordValue(v); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := Compress(h)
	if err != nil {
		t.Fatal(err)
	}
	back, err := Decompress(raw)
	if err != nil {
		t.Fatal(err)
	}
	if back.TotalCount() != 3 || back.Max() != h.Max() {
		t.Fatalf("count %d max %d", back.TotalCount(), back.Max())
	}
	if _, err := Compress(nil); err == nil {
		t.Fatal("nil histogram compressed")
	}
	if _, err := Decompress([]byte("not hdr")); err == nil {
		t.Fatal("garbage decoded")
	}
	other := hdr.New(1, 1_000_000, 2)
	_ = other.RecordValue(5)
	raw, err = other.Encode(hdr.V2CompressedEncodingCookieBase)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decompress(raw); err == nil {
		t.Fatal("foreign geometry accepted")
	}
}

func TestToProto(t *testing.T) {
	h := NewLatencyHistogram()
	_ = h.RecordValue(42_000)
	p, err := ToProto("s.step.latency_nano", h)
	if err != nil {
		t.Fatal(err)
	}
	if p.GetSeriesKey() != "s.step.latency_nano" || p.GetConfig().GetSignificantFigures() != SignificantFigures {
		t.Fatalf("%+v", p)
	}
	back, err := Decompress(p.GetHdrCompressed())
	if err != nil || back.TotalCount() != 1 {
		t.Fatalf("%v", err)
	}
	if _, err := ToProto("x", nil); err == nil {
		t.Fatal("nil histogram wrapped")
	}
}

func TestPercentile(t *testing.T) {
	if Percentile(nil, 50) != 0 || Percentile(NewLatencyHistogram(), 99) != 0 {
		t.Fatal("empty histogram must read 0")
	}
	h := NewLatencyHistogram()
	for i := int64(1); i <= 100; i++ {
		_ = h.RecordValue(i * 1_000_000)
	}
	if p := Percentile(h, 50); !h.ValuesAreEquivalent(p, 50_000_000) {
		t.Fatalf("p50 %d", p)
	}
	if p := Percentile(h, 100); p < 99_000_000 {
		t.Fatalf("p100 %d", p)
	}
}
