package evidence

import (
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
)

// NewPackedHistogram constructs an empty sparse HDR histogram with Typhon
// defaults. It has the dense histogram's geometry and V2 encoding (the
// bytes are identical), but its memory grows with the buckets it uses, a
// few kilobytes for a typical latency series instead of ~196 KB.
func NewPackedHistogram() *hdr.PackedHistogram {
	return hdr.NewPacked(LowestTrackableNano, HighestTrackableNano, int(SignificantFigures))
}

// RecordClamped records nanos into p, clamped to the evidence range so the
// sample is kept, as the recorders do.
func RecordClamped(p *hdr.PackedHistogram, nanos int64) {
	if nanos < LowestTrackableNano {
		nanos = LowestTrackableNano
	} else if nanos > HighestTrackableNano {
		nanos = HighestTrackableNano
	}
	_ = p.RecordValue(nanos)
}

// Dense is p as a dense histogram, for code that reads *hdr.Histogram.
func Dense(p *hdr.PackedHistogram) *hdr.Histogram {
	h := NewLatencyHistogram()
	if p != nil {
		p.MergeInto(h)
	}
	return h
}

// PackedToProto encodes p as evidence.v0.Histogram, byte for byte what
// ToProto gives for its dense equivalent.
func PackedToProto(seriesKey string, p *hdr.PackedHistogram) (*evidencev0.Histogram, error) {
	b, err := p.Encode()
	if err != nil {
		return nil, err
	}
	return &evidencev0.Histogram{Config: DefaultConfig(), HdrCompressed: b, SeriesKey: seriesKey}, nil
}
