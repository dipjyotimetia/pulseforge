package evidence

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

func TestDecompressRefusesForeignGeometry(t *testing.T) {
	ok := NewLatencyHistogram()
	_ = ok.RecordValue(5000)
	b, err := Compress(ok)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decompress(b); err != nil {
		t.Fatalf("default geometry refused: %v", err)
	}
	wide := hdr.New(1, 1<<62, 5)
	b, err = Compress(wide)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decompress(b); err == nil {
		t.Fatal("a histogram with a foreign geometry was accepted")
	}
}
