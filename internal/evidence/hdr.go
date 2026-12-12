package evidence

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
)

// ADR-012 default histogram configuration.
const (
	LowestTrackableNano  int64 = 1_000
	HighestTrackableNano int64 = 3_600_000_000_000
	SignificantFigures   int32 = 3
)

// DefaultConfig returns the standard PulseForge histogram config proto.
func DefaultConfig() *evidencev0.HistogramConfig {
	return &evidencev0.HistogramConfig{
		LowestTrackableNano:  LowestTrackableNano,
		HighestTrackableNano: HighestTrackableNano,
		SignificantFigures:   SignificantFigures,
	}
}

// NewLatencyHistogram constructs an empty HDR histogram with PulseForge defaults.
func NewLatencyHistogram() *hdr.Histogram {
	return hdr.New(LowestTrackableNano, HighestTrackableNano, int(SignificantFigures))
}

// Compress serializes histogram data as HDR V2 compressed bytes.
func Compress(h *hdr.Histogram) ([]byte, error) {
	if h == nil {
		return nil, fmt.Errorf("nil histogram")
	}
	return h.Encode(hdr.V2CompressedEncodingCookieBase)
}

// Decompress loads HDR V2 compressed bytes.
func Decompress(data []byte) (*hdr.Histogram, error) {
	// hdr.Decode allocates the counts array the header declares, so refuse
	// a foreign geometry from the header alone before decoding.
	if lo, hi, sig, ok := peekGeometry(data); ok && !defaultGeometry(lo, hi, sig) {
		return nil, geometryError(lo, hi, sig)
	}
	h, err := hdr.Decode(data)
	if err != nil {
		return nil, err
	}
	// Every PulseForge writer uses the default geometry. Merging needs it
	// to match, and refusing anything else keeps an uploaded histogram from
	// carrying an arbitrarily large bucket array into the controller.
	if !defaultGeometry(h.LowestTrackableValue(), h.HighestTrackableValue(), h.SignificantFigures()) {
		return nil, geometryError(h.LowestTrackableValue(), h.HighestTrackableValue(), h.SignificantFigures())
	}
	return h, nil
}

func defaultGeometry(lo, hi, sig int64) bool {
	return lo == LowestTrackableNano && hi == HighestTrackableNano && sig == int64(SignificantFigures)
}

func geometryError(lo, hi, sig int64) error {
	return fmt.Errorf("evidence: histogram geometry %d..%d/%d differs from the default %d..%d/%d",
		lo, hi, sig, LowestTrackableNano, HighestTrackableNano, SignificantFigures)
}

// peekGeometry reads the geometry from a V2 compressed histogram's header:
// base64, an 8-byte outer header (cookie, compressed length), then a zlib
// stream whose first 40 bytes are cookie, payload length, normalizing
// offset, significant figures (int32 each), lowest and highest (int64),
// all big-endian. Only those 40 bytes are inflated. ok is false when the
// header cannot be read; hdr.Decode then reports the error.
func peekGeometry(data []byte) (lo, hi, sig int64, ok bool) {
	raw, err := base64.StdEncoding.DecodeString(string(data))
	if err != nil || len(raw) < 8 {
		return 0, 0, 0, false
	}
	n := int32(binary.BigEndian.Uint32(raw[4:8]))
	if n < 0 || int64(n) > int64(len(raw)-8) {
		return 0, 0, 0, false
	}
	z, err := zlib.NewReader(bytes.NewReader(raw[8 : 8+int(n)]))
	if err != nil {
		return 0, 0, 0, false
	}
	defer z.Close()
	var head [40]byte
	if _, err := io.ReadFull(z, head[:]); err != nil {
		return 0, 0, 0, false
	}
	sig = int64(int32(binary.BigEndian.Uint32(head[12:16])))
	lo = int64(binary.BigEndian.Uint64(head[16:24]))
	hi = int64(binary.BigEndian.Uint64(head[24:32]))
	return lo, hi, sig, true
}

// ToProto wraps compressed bytes in evidence.v0.Histogram.
func ToProto(seriesKey string, h *hdr.Histogram) (*evidencev0.Histogram, error) {
	compressed, err := Compress(h)
	if err != nil {
		return nil, err
	}
	return &evidencev0.Histogram{
		Config:        DefaultConfig(),
		HdrCompressed: compressed,
		SeriesKey:     seriesKey,
	}, nil
}
