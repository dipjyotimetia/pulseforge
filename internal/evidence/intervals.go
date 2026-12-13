package evidence

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

// Interval is one time-series snapshot: counters and latency over [Start, End).
type Interval struct {
	Start, End time.Time
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
}

// ReadIntervals reads an evidence directory's intervals/*.pb snapshots,
// oldest first. A directory without intervals returns nil.
func ReadIntervals(dir string) ([]Interval, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Interval
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".pb") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var snap evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(raw, &snap); err != nil {
			return nil, fmt.Errorf("intervals/%s: %w", e.Name(), err)
		}
		iv := Interval{
			Start:      time.Unix(0, snap.GetStartUnixNano()),
			End:        time.Unix(0, snap.GetEndUnixNano()),
			Counters:   map[string]uint64{},
			Histograms: map[string]*hdr.Histogram{},
		}
		maps.Copy(iv.Counters, snap.GetCounters().GetValues())
		for _, hm := range snap.GetHistograms() {
			h, err := Decompress(hm.GetHdrCompressed())
			if err != nil {
				return nil, fmt.Errorf("intervals/%s: %w", e.Name(), err)
			}
			iv.Histograms[hm.GetSeriesKey()] = h
		}
		out = append(out, iv)
	}
	slices.SortStableFunc(out, func(a, b Interval) int { return a.Start.Compare(b.Start) })
	return out, nil
}
