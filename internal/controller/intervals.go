package controller

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// maxBundleIntervals caps the interval snapshots read from one bundle.
const maxBundleIntervals = 100_000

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
// files: intervals/NNN.pb (the fleet time series), worker_intervals.json
// (each worker's own counts per bucket), counters.pb,
// validity.json, objectives.json and run.json.
func writeMergedBundle(dir string, in *finishInput, counters map[string]uint64, report verdict.Report) error {
	parts := make([]IntervalPart, len(in.ids))
	for i, id := range in.ids {
		b := in.bundles[i]
		parts[i] = IntervalPart{Worker: id, Offset: in.offsets[i], bundle: b.bundle, refs: b.intervals}
		if b.bundle == "" {
			parts[i].refs = nil
		}
	}
	ivDir := filepath.Join(dir, "intervals")
	if err := os.RemoveAll(ivDir); err != nil {
		return err
	}
	if err := os.MkdirAll(ivDir, 0o755); err != nil {
		return err
	}
	opts := proto.MarshalOptions{Deterministic: true}
	chart := chartWorkers(parts)
	wiv := WorkerIntervals{Workers: map[string]map[string][]uint64{}}
	for _, id := range in.ids {
		wiv.Workers[id] = map[string][]uint64{}
	}
	// Each bucket is written as it is merged: the merged series is never
	// held whole, nor are the workers' series it is merged from.
	n, err := mergeIntervalStream(parts, in.window[0], func(idx int, snap *evidencev0.IntervalSnapshot, pw map[string][2]uint64) error {
		wiv.StartUnixNano = append(wiv.StartUnixNano, snap.GetStartUnixNano())
		for _, id := range in.ids {
			for j, k := range perWorkerCounters {
				wiv.Workers[id][k] = append(wiv.Workers[id][k], pw[id][j])
			}
		}
		if chart {
			addChartKeys(snap, pw)
		}
		b, err := opts.Marshal(snap)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(ivDir, fmt.Sprintf("%03d.pb", idx)), b, 0o644)
	})
	if err != nil {
		return err
	}
	if n > 0 {
		raw, err := json.Marshal(wiv)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "worker_intervals.json"), raw, 0o644); err != nil {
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
		"run_name":   in.runName,
		"exit_code":  report.ExitCode,
		"worker_ids": in.ids,
	}
	if in.engineVersion != "" {
		info["typhon_version"] = in.engineVersion
	}
	if in.window[0] > 0 {
		info["start_unix_nano"] = in.window[0]
		info["end_unix_nano"] = in.window[1]
		send, drain := fleetSendWindow(in)
		info["send_start_unix_nano"] = in.window[0]
		info["send_end_unix_nano"] = in.window[0] + send
		info["send_window_nano"] = send
		info["drain_nano"] = drain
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

// fleetSendWindow is the fleet's send window, from the shared start to the
// hard end, or to the last worker's natural finish (its send end on the
// controller clock) when every worker finished before it; and the longest
// drain any worker had after its send end. Rates are read over the send
// window, as a standalone run's are.
func fleetSendWindow(in *finishInput) (send, drain int64) {
	start, end := in.window[0], in.window[1]
	last := int64(0)
	all := len(in.bundles) > 0
	for i, b := range in.bundles {
		drain = max(drain, b.drainNano)
		if b.sendEndUnixNano == 0 {
			all = false
			continue
		}
		last = max(last, b.sendEndUnixNano+int64(in.offsets[i]))
	}
	if all && last > start && last < end {
		end = last
	}
	return max(end-start, 0), drain
}
