package evidence

import (
	"fmt"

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
	h, err := hdr.Decode(data)
	if err != nil {
		return nil, err
	}
	// Every PulseForge writer uses the default geometry. Merging needs it
	// to match, and refusing anything else keeps an uploaded histogram from
	// carrying an arbitrarily large bucket array into the controller.
	if h.LowestTrackableValue() != LowestTrackableNano || h.HighestTrackableValue() != HighestTrackableNano || h.SignificantFigures() != int64(SignificantFigures) {
		return nil, fmt.Errorf("evidence: histogram geometry %d..%d/%d differs from the default %d..%d/%d",
			h.LowestTrackableValue(), h.HighestTrackableValue(), h.SignificantFigures(),
			LowestTrackableNano, HighestTrackableNano, SignificantFigures)
	}
	return h, nil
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
