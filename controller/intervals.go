package controller

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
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
			en := s.GetEndUnixNano() + int64(p.Offset)
			if en < st {
				en = st
			}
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
		sort.Slice(widths, func(i, j int) bool { return widths[i] < widths[j] })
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
	type bucket struct {
		counters map[string]uint64
		hists    map[string]*hdr.Histogram
		maxEnd   int64
	}
	var buckets []*bucket
	for _, s := range all {
		mid := s.start + (s.end-s.start)/2
		idx := 0
		if mid > origin {
			idx = int((mid - origin) / width)
		}
		if idx > maxBundleIntervals {
			return nil, fmt.Errorf("controller: interval at %d is too far past the run start", s.start)
		}
		for len(buckets) <= idx {
			buckets = append(buckets, &bucket{counters: map[string]uint64{}, hists: map[string]*hdr.Histogram{}})
		}
		b := buckets[idx]
		b.maxEnd = max(b.maxEnd, s.end)
		values := s.snap.GetCounters().GetValues()
		for k, v := range values {
			b.counters[k] += v
		}
		if s.worker != "" {
			for _, k := range perWorkerCounters {
				if v := values[k]; v > 0 {
					b.counters[WorkerCounterKey(s.worker, k)] += v
				}
			}
		}
		for _, hm := range s.snap.GetHistograms() {
			h, err := iev.Decompress(hm.GetHdrCompressed())
			if err != nil {
				return nil, fmt.Errorf("controller: interval histogram %q: %w", hm.GetSeriesKey(), err)
			}
			key := hm.GetSeriesKey()
			if dst, ok := b.hists[key]; ok {
				dst.Merge(h)
			} else {
				b.hists[key] = h
			}
		}
	}
	out := make([]*evidencev0.IntervalSnapshot, 0, len(buckets))
	for i, b := range buckets {
		start := origin + int64(i)*width
		end := start + width
		if i == len(buckets)-1 && b.maxEnd > start && b.maxEnd < end {
			end = b.maxEnd
		}
		keys := make([]string, 0, len(b.hists))
		for k := range b.hists {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		snap := &evidencev0.IntervalSnapshot{
			StartUnixNano: start,
			EndUnixNano:   end,
			Counters:      &evidencev0.Counters{Values: b.counters},
		}
		for _, k := range keys {
			msg, err := iev.ToProto(k, b.hists[k])
			if err != nil {
				return nil, err
			}
			snap.Histograms = append(snap.Histograms, msg)
		}
		out = append(out, snap)
	}
	return out, nil
}

// mergedWindowLocked is the fleet's collection window in unix nanoseconds:
// the shared start and the start plus the merged span. Zeros when the run
// never started.
func (m *Manager) mergedWindowLocked() [2]int64 {
	if m.startAt.IsZero() {
		return [2]int64{}
	}
	start := m.startAt.UnixNano()
	return [2]int64{start, start + int64(m.mergedSpan)}
}

// writeMergedBundleLocked writes the merged directory's single-run-format
// files: intervals/NNN.pb (the fleet time series), counters.pb,
// validity.json, objectives.json and run.json. The caller holds m.mu.
func (m *Manager) writeMergedBundleLocked(dir string, ids []string, counters map[string]uint64, report verdict.Report, span [2]int64) error {
	parts := make([]IntervalPart, 0, len(ids))
	for _, id := range ids {
		p := IntervalPart{Snapshots: m.bundles[id].intervals, Worker: id}
		if w := m.workers[id]; w != nil && w.clockMeasured {
			p.Offset = w.clockOffset
		}
		parts = append(parts, p)
	}
	ivs, err := MergeIntervals(parts, span[0])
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
		"run_id":     m.runID,
		"exit_code":  report.ExitCode,
		"worker_ids": ids,
	}
	if EngineVersion != "" {
		info["pulseforge_version"] = EngineVersion
	}
	if span[0] > 0 {
		info["start_unix_nano"] = span[0]
		info["end_unix_nano"] = span[1]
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
		var all *hdr.Histogram
		for k, h := range b.histograms {
			if h == nil || !strings.HasSuffix(k, ".latency_nano") || strings.Contains(k, "@") {
				continue
			}
			if all == nil {
				all = iev.NewLatencyHistogram()
			}
			all.Merge(h)
		}
		if all != nil && all.TotalCount() > 0 {
			s.P99Nano = all.ValueAtPercentile(99)
		}
		out[id] = s
	}
	return out
}
