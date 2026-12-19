package controller

import (
	"archive/zip"
	"cmp"
	"fmt"
	"math"
	"math/bits"
	"os"
	"slices"
	"strings"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// IntervalPart is one worker's interval time series and the offset that
// maps its wall clock onto the controller's (controller minus worker).
// The series is either in memory (Snapshots) or indexed in the worker's
// uploaded bundle on disk, read a window of buckets at a time when the
// fleet merges, so a long run's intervals never sit in memory whole.
type IntervalPart struct {
	Snapshots []*evidencev0.IntervalSnapshot
	Offset    time.Duration
	// Worker, when set, records the worker's own request and failure
	// counts per bucket (see MergedIntervals.PerWorker).
	Worker string
	// bundle and refs are the on-disk form: the bundle zip and its
	// intervals' member index and time bounds.
	bundle string
	refs   []intervalRef
}

// intervalRef is one interval snapshot of a bundle on disk: its zip member
// (the index in the archive's directory, checked by name when read), its
// time bounds on the worker's clock and its uncompressed size.
type intervalRef struct {
	member     int
	name       string
	start, end int64
	size       int64
}

// perWorkerCounters are the counters recorded per worker per bucket.
var perWorkerCounters = []string{"ops.total", "ops.failed"}

// maxChartWorkers is the largest fleet whose per-worker request counts go
// into every merged bucket as worker:<id>:ops.total, which the HTML report
// charts. Beyond it a chart line per worker is unreadable and the keys
// would outnumber the fleet's own (1,000 per bucket at 500 workers); the
// per-worker series are then only in worker_intervals.json.
const maxChartWorkers = 32

// intervalWindowBytes bounds the interval bytes held at once while
// merging from bundles on disk: buckets are merged a window at a time.
var intervalWindowBytes int64 = 256 << 20

// WorkerCounterKey is the merged interval key of one worker's counter.
func WorkerCounterKey(worker, counter string) string {
	return "worker:" + worker + ":" + counter
}

// WorkerIntervals is each worker's own counters per merged bucket, in the
// same buckets as the merged series (worker_intervals.json).
type WorkerIntervals struct {
	// StartUnixNano is each bucket's start.
	StartUnixNano []int64 `json:"start_unix_nano"`
	// Workers maps worker id, then counter (ops.total, ops.failed), to the
	// worker's count in each bucket.
	Workers map[string]map[string][]uint64 `json:"workers"`
}

// ivItem is one snapshot placed on the controller's clock and in buckets.
type ivItem struct {
	part, n    int
	start, end int64
	// b0..b1 are the buckets the snapshot overlaps; hb is the one its
	// histograms go to.
	b0, b1, hb int
	size       int64
}

// ivGrid is the merged time grid: bucket idx covers
// [origin+idx*width, origin+(idx+1)*width), bucket 0 also everything before.
type ivGrid struct {
	origin, width int64
	maxIdx        int
	maxEnd        int64
}

func (g ivGrid) lo(idx int) int64 {
	if idx == 0 {
		return math.MinInt64
	}
	return g.origin + int64(idx)*g.width
}

func (g ivGrid) hi(idx int) int64 { return g.origin + int64(idx+1)*g.width }

func (g ivGrid) bucketOf(t int64) int {
	if t <= g.origin {
		return 0
	}
	return int((t - g.origin) / g.width)
}

// MergeIntervals merges per-worker interval snapshots into one fleet time
// series in the single-run format. See mergeIntervalStream.
func MergeIntervals(parts []IntervalPart, origin int64) ([]*evidencev0.IntervalSnapshot, error) {
	var out []*evidencev0.IntervalSnapshot
	chart := chartWorkers(parts)
	_, err := mergeIntervalStream(parts, origin, func(idx int, snap *evidencev0.IntervalSnapshot, pw map[string][2]uint64) error {
		if chart {
			addChartKeys(snap, pw)
		}
		out = append(out, snap)
		return nil
	})
	return out, err
}

// mergeIntervalStream merges per-worker interval snapshots into one fleet
// time series and hands each bucket to emit in order, with each worker's
// ops.total and ops.failed in it.
//
// Workers cut their intervals on their own clocks, so each snapshot is
// first moved onto the controller clock (by the worker's measured offset).
// Buckets are as wide as the typical worker interval and start at origin
// (unix nanoseconds), or at the earliest snapshot when that is zero or a
// snapshot starts well before it. A worker's snapshot rarely lines up with
// a bucket, so:
//
//   - Counters are split across the buckets the snapshot overlaps, in
//     proportion to the overlap, rounded so that the parts sum to the
//     snapshot's count exactly. The merged series still sums to the merged
//     run totals, and a flat rate stays flat however the workers' interval
//     edges fall (placing a whole snapshot by its midpoint read a flat
//     200/s as 100, 202, 298).
//   - Sampled gauges (in_flight, vus, active.*) are levels, not counts:
//     each worker contributes its latest reading in the bucket (the
//     snapshot ending last within it, else the one spanning it), and the
//     workers' readings are summed.
//   - High-water marks (in_flight_peak, vus_peak) take each worker's
//     largest over the snapshots overlapping the bucket, summed across
//     workers: an upper bound on the fleet's peak in that bucket.
//   - Histograms cannot be split: each snapshot's go whole to the bucket
//     it overlaps most (the earlier one on a tie). A bucket's latency
//     counts may therefore differ from its request counters by up to one
//     worker interval's worth at the edges; the run totals agree exactly.
//
// Buckets are merged a window at a time, at most intervalWindowBytes of
// snapshot bytes loaded at once, and the buckets of a window in parallel.
// It returns the number of buckets.
func mergeIntervalStream(parts []IntervalPart, origin int64, emit func(idx int, snap *evidencev0.IntervalSnapshot, perWorker map[string][2]uint64) error) (int, error) {
	var items []ivItem
	var widths []int64
	add := func(p, n int, st, en, size int64) {
		en = max(en, st)
		items = append(items, ivItem{part: p, n: n, start: st, end: en, size: size})
		if en > st {
			widths = append(widths, en-st)
		}
	}
	for pi, p := range parts {
		off := int64(p.Offset)
		for n, s := range p.Snapshots {
			if s == nil {
				continue
			}
			add(pi, n, s.GetStartUnixNano()+off, s.GetEndUnixNano()+off, int64(proto.Size(s)))
		}
		for n, r := range p.refs {
			add(pi, n, r.start+off, r.end+off, r.size)
		}
	}
	if len(items) == 0 {
		return 0, nil
	}
	width := int64(10 * time.Second)
	if len(widths) > 0 {
		slices.Sort(widths)
		// The upper median: each worker's last interval is partial.
		width = widths[len(widths)/2]
	}
	width = max(width, int64(time.Millisecond))
	earliest := items[0].start
	for _, it := range items {
		earliest = min(earliest, it.start)
	}
	// Snapshots from well before the given origin (a worker that started
	// before the shared start, or no origin at all) move the origin back,
	// so no data piles into the first bucket.
	if origin == 0 || earliest < origin-width/2 {
		origin = earliest
	}
	g := ivGrid{origin: origin, width: width}
	for i := range items {
		it := &items[i]
		it.b0 = g.bucketOf(it.start)
		it.b1 = it.b0
		if it.end > it.start {
			it.b1 = max(it.b0, g.bucketOf(it.end-1))
		}
		if it.b1 > maxBundleIntervals {
			return 0, fmt.Errorf("controller: interval at %d is too far past the run start", it.start)
		}
		it.hb = it.b0
		best := int64(-1)
		for b := it.b0; b <= it.b1; b++ {
			if ov := min(it.end, g.hi(b)) - max(it.start, g.lo(b)); ov > best {
				best, it.hb = ov, b
			}
		}
		g.maxIdx = max(g.maxIdx, it.b1)
		g.maxEnd = max(g.maxEnd, it.end)
	}
	slices.SortStableFunc(items, func(a, b ivItem) int { return cmp.Compare(a.b0, b.b0) })

	// Windows of buckets, each holding at most intervalWindowBytes of
	// snapshots (and at least one bucket).
	startBytes := make([]int64, g.maxIdx+1)
	for _, it := range items {
		startBytes[it.b0] += it.size
	}
	first := 0 // first item that may overlap the window
	for w0 := 0; w0 <= g.maxIdx; {
		w1, acc := w0, startBytes[w0]
		for w1+1 <= g.maxIdx && acc+startBytes[w1+1] <= intervalWindowBytes {
			w1++
			acc += startBytes[w1]
		}
		for first < len(items) && items[first].b1 < w0 && items[first].b0 < w0 {
			// Items are sorted by b0, not b1, so only skip a prefix that
			// ends before the window; later stragglers are filtered below.
			first++
		}
		var win []int
		for i := first; i < len(items) && items[i].b0 <= w1; i++ {
			if items[i].b1 >= w0 {
				win = append(win, i)
			}
		}
		snaps, err := loadWindow(parts, items, win)
		if err != nil {
			return 0, err
		}
		perBucket := make([][]int, w1-w0+1)
		for _, i := range win {
			it := items[i]
			for b := max(it.b0, w0); b <= min(it.b1, w1); b++ {
				perBucket[b-w0] = append(perBucket[b-w0], i)
			}
		}
		out := make([]*evidencev0.IntervalSnapshot, len(perBucket))
		workers := make([]map[string][2]uint64, len(perBucket))
		err = forEachParallel(len(perBucket), func(k int) error {
			snap, pw, err := mergeBucket(g, w0+k, parts, items, perBucket[k], snaps)
			out[k], workers[k] = snap, pw
			return err
		})
		if err != nil {
			return 0, err
		}
		for k := range out {
			if err := emit(w0+k, out[k], workers[k]); err != nil {
				return 0, err
			}
		}
		w0 = w1 + 1
	}
	return g.maxIdx + 1, nil
}

// loadWindow returns the snapshots of the items in win: in-memory ones as
// they are, bundle ones read from each worker's zip once per window.
func loadWindow(parts []IntervalPart, items []ivItem, win []int) (map[int]*evidencev0.IntervalSnapshot, error) {
	out := make(map[int]*evidencev0.IntervalSnapshot, len(win))
	byPart := map[int][]int{}
	for _, i := range win {
		it := items[i]
		if parts[it.part].refs == nil {
			out[i] = parts[it.part].Snapshots[it.n]
			continue
		}
		byPart[it.part] = append(byPart[it.part], i)
	}
	pis := make([]int, 0, len(byPart))
	for p := range byPart {
		pis = append(pis, p)
	}
	slices.Sort(pis)
	for _, p := range pis {
		if err := readRefs(parts[p], items, byPart[p], out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// readRefs reads the snapshots of one worker's bundle that the window needs.
func readRefs(p IntervalPart, items []ivItem, idx []int, out map[int]*evidencev0.IntervalSnapshot) error {
	f, err := os.Open(p.bundle)
	if err != nil {
		return fmt.Errorf("controller: worker %s intervals: %w", p.Worker, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	zr, err := zip.NewReader(f, st.Size())
	if err != nil {
		return fmt.Errorf("controller: worker %s intervals: %w", p.Worker, err)
	}
	for _, i := range idx {
		r := p.refs[items[i].n]
		if r.member >= len(zr.File) || zr.File[r.member].Name != r.name {
			return fmt.Errorf("controller: worker %s bundle changed on disk: %s is missing", p.Worker, r.name)
		}
		buf, err := readZipEntry(zr.File[r.member])
		if err != nil {
			return err
		}
		var snap evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(buf, &snap); err != nil {
			return fmt.Errorf("controller: worker %s %s: %w", p.Worker, r.name, err)
		}
		out[i] = &snap
	}
	return nil
}

// splitCount is v's share up to cum of a span of length total, rounded
// to the nearest count: it never decreases with cum and is exactly 0 and
// v at the ends, so the shares of consecutive overlaps (differences of
// it) sum to v exactly. Rounding down instead put every remainder in the
// last bucket a snapshot overlaps.
func splitCount(v uint64, cum, total int64) uint64 {
	if cum >= total {
		return v
	}
	if cum <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(v, uint64(cum))
	var carry uint64
	lo, carry = bits.Add64(lo, uint64(total)/2, 0)
	hi += carry
	// (v*cum + total/2) / total <= v for cum < total, so hi < total.
	q, _ := bits.Div64(hi, lo, uint64(total))
	return q
}

// share is the part of a snapshot's count v that falls in bucket b.
func (g ivGrid) share(it ivItem, b int, v uint64) uint64 {
	if it.b0 == it.b1 {
		return v
	}
	total := it.end - it.start
	upto := func(b int) int64 {
		if b < it.b0 {
			return 0
		}
		if b >= it.b1 {
			return total
		}
		return min(it.end, g.hi(b)) - it.start
	}
	return splitCount(v, upto(b), total) - splitCount(v, upto(b-1), total)
}

// mergeBucket merges the snapshots overlapping bucket idx.
func mergeBucket(g ivGrid, idx int, parts []IntervalPart, items []ivItem, its []int, snaps map[int]*evidencev0.IntervalSnapshot) (*evidencev0.IntervalSnapshot, map[string][2]uint64, error) {
	counters := map[string]uint64{}
	hists := map[string][][]byte{}
	perWorker := map[string][2]uint64{}
	// Per part: the snapshot whose gauge reading stands for the bucket,
	// and the part's peaks.
	gaugeOf := map[int]int{}
	peaks := map[int]map[string]uint64{}
	lo, hi := g.lo(idx), g.hi(idx)
	for _, i := range its {
		it := items[i]
		s := snaps[i]
		values := s.GetCounters().GetValues()
		for k, v := range values {
			switch {
			case iev.IsSampledGauge(k):
			case iev.IsPeakGauge(k):
				if peaks[it.part] == nil {
					peaks[it.part] = map[string]uint64{}
				}
				peaks[it.part][k] = max(peaks[it.part][k], v)
			default:
				if sh := g.share(it, idx, v); sh > 0 {
					counters[k] += sh
				}
			}
		}
		if w := parts[it.part].Worker; w != "" {
			pw := perWorker[w]
			for j, k := range perWorkerCounters {
				pw[j] += g.share(it, idx, values[k])
			}
			perWorker[w] = pw
		}
		if it.hb == idx {
			for _, hm := range s.GetHistograms() {
				hists[hm.GetSeriesKey()] = append(hists[hm.GetSeriesKey()], hm.GetHdrCompressed())
			}
		}
		// The latest reading in the bucket: a snapshot ending in it beats
		// one spanning past it, and a later end beats an earlier one.
		if j, ok := gaugeOf[it.part]; !ok || betterGauge(it, items[j], lo, hi) {
			gaugeOf[it.part] = i
		}
	}
	for _, i := range gaugeOf {
		for k, v := range snaps[i].GetCounters().GetValues() {
			if iev.IsSampledGauge(k) {
				counters[k] += v
			}
		}
	}
	for _, pk := range peaks {
		for k, v := range pk {
			if iev.IsWorkerMax(k) {
				counters[k] = max(counters[k], v)
			} else {
				counters[k] += v
			}
		}
	}
	start := g.origin + int64(idx)*g.width
	end := start + g.width
	if idx == g.maxIdx && g.maxEnd > start && g.maxEnd < end {
		end = g.maxEnd
	}
	snap := &evidencev0.IntervalSnapshot{
		StartUnixNano: start,
		EndUnixNano:   end,
		Counters:      &evidencev0.Counters{Values: counters},
	}
	hs, err := mergeSeries(hists)
	if err != nil {
		return nil, nil, err
	}
	snap.Histograms = hs
	return snap, perWorker, nil
}

// betterGauge reports whether a's end-of-interval gauge reading stands for
// the bucket [lo, hi) better than b's.
func betterGauge(a, b ivItem, lo, hi int64) bool {
	aIn := a.end > lo && a.end <= hi
	bIn := b.end > lo && b.end <= hi
	switch {
	case aIn != bIn:
		return aIn
	case aIn:
		return a.end > b.end
	default:
		// Neither ends in the bucket: the reading nearest after it.
		return a.end < b.end
	}
}

// chartWorkers says whether merged buckets carry worker:<id>:ops.total.
func chartWorkers(parts []IntervalPart) bool {
	n := 0
	for _, p := range parts {
		if p.Worker != "" {
			n++
		}
	}
	return n > 0 && n <= maxChartWorkers
}

// addChartKeys adds worker:<id>:ops.total to a merged bucket for each
// worker with requests in it.
func addChartKeys(snap *evidencev0.IntervalSnapshot, perWorker map[string][2]uint64) {
	c := snap.GetCounters().GetValues()
	for w, v := range perWorker {
		if v[0] > 0 {
			c[WorkerCounterKey(w, "ops.total")] = v[0]
		}
	}
}

// isIntervalMember says whether a zip member is an interval snapshot.
func isIntervalMember(name string) bool {
	rest, ok := strings.CutPrefix(name, "intervals/")
	return ok && strings.HasSuffix(rest, ".pb") && !strings.Contains(rest, "/")
}
