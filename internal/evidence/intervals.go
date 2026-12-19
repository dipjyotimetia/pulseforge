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
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

// Interval is one time-series snapshot: counters and latency over [Start, End).
// Its histograms are sparse: a long run has hundreds of intervals of
// hundreds of series each, and dense histograms (~196 KB apiece) would take
// gigabytes to hold them.
type Interval struct {
	Start, End time.Time
	Counters   map[string]uint64
	Histograms map[string]*hdr.PackedHistogram
}

// ReadIntervals reads an evidence directory's intervals/*.pb snapshots,
// oldest first, decoding the histograms whose series keep accepts (all of
// them when keep is nil). A directory without intervals returns nil.
func ReadIntervals(dir string, keep func(series string) bool) ([]Interval, error) {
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
			Counters:   make(map[string]uint64, len(snap.GetCounters().GetValues())),
			Histograms: map[string]*hdr.PackedHistogram{},
		}
		maps.Copy(iv.Counters, snap.GetCounters().GetValues())
		for _, hm := range snap.GetHistograms() {
			if keep != nil && !keep(hm.GetSeriesKey()) {
				continue
			}
			h, err := DecompressPacked(hm.GetHdrCompressed())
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
