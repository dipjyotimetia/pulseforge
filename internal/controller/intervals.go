package controller

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// maxBundleIntervals caps the interval snapshots read from one bundle.
const maxBundleIntervals = 100_000

// IntervalPart is one worker's interval time series and the offset that
// maps its wall clock onto the controller's (controller minus worker).
type IntervalPart struct {
	Snapshots []*evidencev0.IntervalSnapshot
	Offset    time.Duration
	// Worker, when set, adds the worker's own request and failure counts
	// to each bucket as worker:<id>:ops.total and worker:<id>:ops.failed,
	// so a fleet report can chart each worker over time.
	Worker string
}

// perWorkerCounters are the counters copied per worker into merged buckets.
var perWorkerCounters = []string{"ops.total", "ops.failed"}

// WorkerCounterKey is the merged interval key of one worker's counter.
func WorkerCounterKey(worker, counter string) string {
	return "worker:" + worker + ":" + counter
}

// MergeIntervals merges per-worker interval snapshots into one fleet time
// series in the single-run format. Workers cut their intervals on their
// own clocks, so each snapshot is first moved onto the controller clock
// (by the worker's measured offset) and then placed in the time bucket that
// holds its midpoint. Buckets are as wide as the typical worker interval
// and start at origin (unix nanoseconds), or at the earliest snapshot when
// that is zero or a snapshot starts well before it.
// Counters in a bucket are summed and histograms merged, so the merged
// series sums to the merged run totals just as each worker's does.
func MergeIntervals(parts []IntervalPart, origin int64) ([]*evidencev0.IntervalSnapshot, error) {
	type shifted struct {
		start, end int64
		snap       *evidencev0.IntervalSnapshot
		worker     string
	}
	var all []shifted
	var widths []int64
	for _, p := range parts {
		for _, s := range p.Snapshots {
			if s == nil {
				continue
			}
			st := s.GetStartUnixNano() + int64(p.Offset)
			en := max(s.GetEndUnixNano()+int64(p.Offset), st)
			all = append(all, shifted{st, en, s, p.Worker})
			if en > st {
				widths = append(widths, en-st)
			}
		}
	}
	if len(all) == 0 {
		return nil, nil
	}
	width := int64(10 * time.Second)
	if len(widths) > 0 {
		slices.Sort(widths)
		// The upper median: each worker's last interval is partial.
		width = widths[len(widths)/2]
	}
	if width < int64(time.Millisecond) {
		width = int64(time.Millisecond)
	}
	earliest := all[0].start
	for _, s := range all {
		earliest = min(earliest, s.start)
	}
	// Snapshots from well before the given origin (a worker that started
	// before the shared start, or no origin at all) move the origin back,
	// so no data piles into the first bucket.
	if origin == 0 || earliest < origin-width/2 {
		origin = earliest
	}
	// Place every snapshot first, then build one bucket at a time. A
	// decoded histogram is ~200 KB, so holding every bucket's decoded
	// histograms at once took buckets x series x 200 KB: gigabytes for an
	// hour-long run, hundreds for a day. Only one bucket is decoded now.
	idxs := make([]int, len(all))
	maxIdx := 0
	for i, s := range all {
		mid := s.start + (s.end-s.start)/2
		idx := 0
		if mid > origin {
			idx = int((mid - origin) / width)
		}
		if idx > maxBundleIntervals {
			return nil, fmt.Errorf("controller: interval at %d is too far past the run start", s.start)
		}
		idxs[i] = idx
		maxIdx = max(maxIdx, idx)
	}
	order := make([]int, len(all))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(idxs[a], idxs[b]) })

	// Buckets merge independently, so they run in parallel, bounded by
	// GOMAXPROCS. groups[idx] lists the snapshots of bucket idx.
	groups := make([][]int, maxIdx+1)
	for _, i := range order {
		groups[idxs[i]] = append(groups[idxs[i]], i)
	}
	out := make([]*evidencev0.IntervalSnapshot, maxIdx+1)
	err := forEachParallel(len(groups), func(idx int) error {
		counters := map[string]uint64{}
		hists := map[string][][]byte{}
		var maxEnd int64
		for _, i := range groups[idx] {
			s := all[i]
			maxEnd = max(maxEnd, s.end)
			values := s.snap.GetCounters().GetValues()
			for k, v := range values {
				counters[k] += v
			}
			if s.worker != "" {
				for _, k := range perWorkerCounters {
					if v := values[k]; v > 0 {
						counters[WorkerCounterKey(s.worker, k)] += v
					}
				}
			}
			for _, hm := range s.snap.GetHistograms() {
				hists[hm.GetSeriesKey()] = append(hists[hm.GetSeriesKey()], hm.GetHdrCompressed())
			}
		}
		start := origin + int64(idx)*width
		end := start + width
		if idx == maxIdx && maxEnd > start && maxEnd < end {
			end = maxEnd
		}
		snap := &evidencev0.IntervalSnapshot{
			StartUnixNano: start,
			EndUnixNano:   end,
			Counters:      &evidencev0.Counters{Values: counters},
		}
		hs, err := mergeSeries(hists)
		if err != nil {
			return err
		}
		snap.Histograms = hs
		out[idx] = snap
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// accumulators are reused HDR accumulators, one per merging goroutine.
var accumulators = sync.Pool{New: func() any { return iev.NewAccumulator() }}

// mergeSeries merges each series' encoded histograms and returns them in
// series order. The histograms are merged from their encoded bytes into
// one reused counts array (iev.Accumulator): the work is the populated
// buckets, never a dense 24,576-slot histogram decoded per input, and the
// bytes are the ones a dense decode, merge and encode give.
func mergeSeries(hists map[string][][]byte) ([]*evidencev0.Histogram, error) {
	keys := make([]string, 0, len(hists))
	for k := range hists {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	acc := accumulators.Get().(*iev.Accumulator)
	defer accumulators.Put(acc)
	out := make([]*evidencev0.Histogram, 0, len(keys))
	for _, k := range keys {
		acc.Reset()
		for _, raw := range hists[k] {
			if err := acc.Add(raw); err != nil {
				return nil, fmt.Errorf("controller: interval histogram %q: %w", k, err)
			}
		}
		msg, err := acc.Proto(k)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, nil
}

// forEachParallel calls fn for 0..n-1 on up to GOMAXPROCS goroutines and
// returns the first error. Once one call fails no new call starts.
func forEachParallel(n int, fn func(i int) error) error {
	workers := min(runtime.GOMAXPROCS(0), n)
	if workers <= 1 {
		for i := range n {
			if err := fn(i); err != nil {
				return err
			}
		}
		return nil
	}
	var (
		next    atomic.Int64
		failed  atomic.Bool
		errOnce sync.Once
		first   error
		wg      sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !failed.Load() {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					errOnce.Do(func() { first = err })
					failed.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}

// writeMergedBundle writes the merged directory's single-run-format
// files: intervals/NNN.pb (the fleet time series), counters.pb,
// validity.json, objectives.json and run.json.
func writeMergedBundle(dir string, in *finishInput, counters map[string]uint64, report verdict.Report) error {
	parts := make([]IntervalPart, len(in.ids))
	for i, id := range in.ids {
		parts[i] = IntervalPart{Snapshots: in.bundles[i].intervals, Worker: id, Offset: in.offsets[i]}
	}
	ivs, err := MergeIntervals(parts, in.window[0])
	if err != nil {
		return err
	}
	ivDir := filepath.Join(dir, "intervals")
	if err := os.RemoveAll(ivDir); err != nil {
		return err
	}
	if err := os.MkdirAll(ivDir, 0o755); err != nil {
		return err
	}
	opts := proto.MarshalOptions{Deterministic: true}
	for i, snap := range ivs {
		b, err := opts.Marshal(snap)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(ivDir, fmt.Sprintf("%03d.pb", i)), b, 0o644); err != nil {
			return err
		}
	}
	b, err := opts.Marshal(&evidencev0.Counters{Values: counters})
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "counters.pb"), b, 0o644); err != nil {
		return err
	}
	validity, objectives := report.Validity, report.Objectives
	if validity == nil {
		validity = []evidencev0.ValidityRecord{}
	}
	if objectives == nil {
		objectives = []evidencev0.ObjectiveRecord{}
	}
	for name, v := range map[string]any{"validity.json": validity, "objectives.json": objectives} {
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
			return err
		}
	}
	info := map[string]any{
		"run_id":     in.runID,
		"exit_code":  report.ExitCode,
		"worker_ids": in.ids,
	}
	if in.engineVersion != "" {
		info["typhon_version"] = in.engineVersion
	}
	if in.window[0] > 0 {
		info["start_unix_nano"] = in.window[0]
		info["end_unix_nano"] = in.window[1]
	}
	raw, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "run.json"), raw, 0o644)
}

// workerSummary is one worker's line in fleet.json's per_worker.
type workerSummary struct {
	Uploaded bool   `json:"uploaded"`
	Evicted  bool   `json:"evicted"`
	Requests uint64 `json:"requests"`
	Errors   uint64 `json:"errors"`
	// P99Nano is the p99 of the worker's per-step latency series merged.
	P99Nano int64 `json:"p99_nano"`
}

// perWorkerLocked summarizes every known worker: uploaded or not, failed
// over or not, and its requests, errors and p99 when it uploaded.
func (m *Manager) perWorkerLocked() map[string]workerSummary {
	out := map[string]workerSummary{}
	for id, w := range m.workers {
		out[id] = workerSummary{Evicted: w.evicted}
	}
	for id, b := range m.bundles {
		s := out[id]
		s.Uploaded = true
		s.Requests = b.counters["ops.total"]
		s.Errors = b.counters["ops.failed"]
		s.P99Nano = b.p99Nano
		out[id] = s
	}
	return out
}
