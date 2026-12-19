package controller

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	runsummary "github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// storedEvidence is one accepted worker upload, kept for the finish merge.
type storedEvidence struct {
	counters map[string]uint64
	files    []FileDigest
	// histograms holds each run-total series as the worker sent it (HDR
	// V2 compressed), checked at upload. Decoded, one is ~200 KB, so a
	// fleet of workers each keeping a few hundred decoded series held
	// gigabytes until the finish; they are decoded one at a time when
	// the fleet merges.
	histograms map[string][]byte
	// p99Nano is the worker's p99 over its op latency series, taken at
	// upload for the per-worker status.
	p99Nano  int64
	journeys *evidencev0.JourneyOutcomes
	// failedValidity holds the worker's own failed validity signals.
	failedValidity []string
	// intervals indexes the worker's time series (intervals/NNN.pb) in
	// its bundle on disk, at bundle. The snapshots themselves stay on
	// disk until the fleet merges, a window of buckets at a time: held in
	// memory from upload to finish they took ~500 bytes per histogram,
	// 72 GB for 500 workers x 1,440 intervals x 100 series.
	intervals []intervalRef
	bundle    string
	// sendEndUnixNano and drainNano are the worker's run.json
	// send_end_unix_nano and drain_nano, zero when it has none.
	sendEndUnixNano int64
	drainNano       int64
}

// validityLine is one record of a worker's validity.json.
type validityLine struct {
	Signal string `json:"signal"`
	Passed bool   `json:"passed"`
}

// maxBundleEntryBytes caps one decompressed zip member so a small upload
// cannot expand into an unbounded allocation on the controller.
const maxBundleEntryBytes = 256 << 20

// maxBundleTotalBytes caps the decompressed bytes read from one bundle, and
// maxBundleHistograms the histogram members, so many members that are each
// under maxBundleEntryBytes cannot add up to an unbounded allocation.
const (
	maxBundleTotalBytes = 1 << 30
	maxBundleHistograms = 4096
)

// bundleLimits bound what the controller reads from one uploaded bundle.
type bundleLimits struct {
	// totalBytes caps the decompressed bytes read; series the run-total
	// histogram members.
	totalBytes uint64
	series     int
}

// DefaultMaxBundleBytes and DefaultMaxBundleSeries are the default caps on
// one bundle's decompressed size and run-total histogram series.
const (
	DefaultMaxBundleBytes  = maxBundleTotalBytes
	DefaultMaxBundleSeries = maxBundleHistograms
)

func (l bundleLimits) orDefault() bundleLimits {
	if l.totalBytes == 0 {
		l.totalBytes = maxBundleTotalBytes
	}
	if l.series <= 0 {
		l.series = maxBundleHistograms
	}
	return l
}

// inspectBundle is inspectBundleLimits with the default limits.
func inspectBundle(body []byte) (storedEvidence, error) {
	return inspectBundleLimits(body, bundleLimits{})
}

// inspectBundleLimits reads counters, latency histograms, and the plan
// digest from a worker zip, and indexes its intervals. A payload that is
// not a zip has no counters and no files.
func inspectBundleLimits(body []byte, lim bundleLimits) (storedEvidence, error) {
	return inspectBundleAt(bytes.NewReader(body), int64(len(body)), lim)
}

// inspectBundleAt is inspectBundleLimits over a bundle of size bytes read
// through r: a stored file as well as bytes in memory.
func inspectBundleAt(r io.ReaderAt, size int64, lim bundleLimits) (storedEvidence, error) {
	lim = lim.orDefault()
	out := storedEvidence{counters: map[string]uint64{}, histograms: map[string][]byte{}}
	// latency sums the worker's op latency series for its p99; check
	// validates every other histogram.
	latency := accumulators.Get().(*iev.Accumulator)
	check := accumulators.Get().(*iev.Accumulator)
	latency.Reset()
	defer accumulators.Put(latency)
	defer accumulators.Put(check)
	var magic [2]byte
	if size < 4 {
		return storedEvidence{}, errors.New("bundle is not a zip archive")
	}
	if _, err := r.ReadAt(magic[:], 0); err != nil || magic[0] != 'P' || magic[1] != 'K' {
		return storedEvidence{}, errors.New("bundle is not a zip archive")
	}
	zr, err := zip.NewReader(r, size)
	if err != nil {
		return storedEvidence{}, fmt.Errorf("zip: %w", err)
	}
	// counters.pb is what the fleet verdict is computed from. A bundle
	// without it cannot be judged, so it never fills a slot.
	hasCounters := false
	for _, f := range zr.File {
		if f.Name == "counters.pb" {
			hasCounters = true
		}
	}
	if !hasCounters {
		return storedEvidence{}, errors.New("bundle has no counters.pb")
	}
	var total uint64
	for member, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		base := filepath.Base(f.Name)
		isCounters := f.Name == "counters.pb"
		isPlan := base == "plan.pb"
		isHist := strings.HasPrefix(f.Name, "histograms/") && strings.HasSuffix(base, ".pb") && !strings.Contains(strings.TrimPrefix(f.Name, "histograms/"), "/")
		isJourneys := f.Name == "journeys.pb"
		isValidity := f.Name == "validity.json"
		isRun := f.Name == "run.json"
		isInterval := isIntervalMember(f.Name)
		if !isCounters && !isPlan && !isHist && !isJourneys && !isValidity && !isInterval && !isRun {
			continue
		}
		if isInterval && len(out.intervals) >= maxBundleIntervals {
			return storedEvidence{}, fmt.Errorf("bundle has more than %d intervals", maxBundleIntervals)
		}
		if isHist && len(out.histograms) >= lim.series {
			return storedEvidence{}, fmt.Errorf("bundle has more than %d histograms (controller --max-bundle-series)", lim.series)
		}
		buf, err := readZipEntry(f)
		if err != nil {
			return storedEvidence{}, err
		}
		total += uint64(len(buf))
		if total > lim.totalBytes {
			return storedEvidence{}, fmt.Errorf("bundle decompresses to more than %d bytes (controller --max-bundle-mib)", lim.totalBytes)
		}
		switch {
		case isCounters:
			var msg evidencev0.Counters
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("counters.pb: %w", err)
			}
			if msg.GetValues() != nil {
				out.counters = msg.GetValues()
			}
		case isJourneys:
			var msg evidencev0.JourneyOutcomes
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("journeys.pb: %w", err)
			}
			out.journeys = &msg
		case isValidity:
			var lines []validityLine
			if err := json.Unmarshal(buf, &lines); err != nil {
				return storedEvidence{}, fmt.Errorf("validity.json: %w", err)
			}
			for _, l := range lines {
				if !l.Passed && l.Signal != "" {
					out.failedValidity = append(out.failedValidity, l.Signal)
				}
			}
		case isRun:
			var info struct {
				SendEnd int64 `json:"send_end_unix_nano"`
				Drain   int64 `json:"drain_nano"`
			}
			// run.json is the worker's own record; a bundle without the
			// fields (an older worker) leaves them zero.
			if err := json.Unmarshal(buf, &info); err == nil {
				out.sendEndUnixNano, out.drainNano = max(info.SendEnd, 0), max(info.Drain, 0)
			}
		case isInterval:
			var msg evidencev0.IntervalSnapshot
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
			}
			for _, hm := range msg.GetHistograms() {
				if !validSeries(hm.GetSeriesKey()) {
					return storedEvidence{}, fmt.Errorf("%s: invalid histogram series %q", f.Name, hm.GetSeriesKey())
				}
			}
			out.intervals = append(out.intervals, intervalRef{
				member: member, name: f.Name,
				start: msg.GetStartUnixNano(), end: msg.GetEndUnixNano(),
				size: int64(len(buf)),
			})
		case isPlan:
			sum := sha256.Sum256(buf)
			out.files = append(out.files, FileDigest{Path: "plan.pb", Digest: hex.EncodeToString(sum[:])})
		case isHist:
			var msg evidencev0.Histogram
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
			}
			series := msg.GetSeriesKey()
			if series == "" {
				series = strings.TrimSuffix(base, ".pb")
			}
			if !validSeries(series) {
				return storedEvidence{}, fmt.Errorf("invalid histogram series %q", series)
			}
			// Check the histogram without decoding it densely: the
			// accumulator refuses exactly what a decode refuses.
			if strings.HasSuffix(series, ".latency_nano") && !strings.Contains(series, "@") {
				if err := latency.Add(msg.GetHdrCompressed()); err != nil {
					return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
				}
			} else {
				check.Reset()
				if err := check.Add(msg.GetHdrCompressed()); err != nil {
					return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
				}
			}
			out.histograms[series] = msg.GetHdrCompressed()
		}
	}
	if latency.Count() > 0 {
		b, err := latency.Encode()
		if err != nil {
			return storedEvidence{}, err
		}
		h, err := iev.Decompress(b)
		if err != nil {
			return storedEvidence{}, err
		}
		out.p99Nano = h.ValueAtPercentile(99)
	}
	return out, nil
}

// mergeStoredHistograms merges each worker's run-total series by series
// key. Each series is merged from the encoded bytes (iev.Accumulator) and
// decoded once, so a fleet costs one dense histogram per series, not one
// per worker and series. Series merge in parallel.
func mergeStoredHistograms(parts ...map[string][]byte) (map[string]*hdr.Histogram, error) {
	bySeries := map[string][][]byte{}
	for _, part := range parts {
		for k, raw := range part {
			bySeries[k] = append(bySeries[k], raw)
		}
	}
	keys := make([]string, 0, len(bySeries))
	for k := range bySeries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	hists := make([]*hdr.Histogram, len(keys))
	err := forEachParallel(len(keys), func(i int) error {
		acc := accumulators.Get().(*iev.Accumulator)
		defer accumulators.Put(acc)
		acc.Reset()
		for _, raw := range bySeries[keys[i]] {
			if err := acc.Add(raw); err != nil {
				return fmt.Errorf("controller: histogram %q: %w", keys[i], err)
			}
		}
		b, err := acc.Encode()
		if err != nil {
			return err
		}
		h, err := iev.Decompress(b)
		if err != nil {
			return fmt.Errorf("controller: histogram %q: %w", keys[i], err)
		}
		hists[i] = h
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]*hdr.Histogram, len(keys))
	for i, k := range keys {
		out[k] = hists[i]
	}
	return out, nil
}

// validSeries matches the bundle writer's rule: a series key is one path element.
func validSeries(s string) bool {
	if s == "" || s == "." || s == ".." || len(s) > 255 {
		return false
	}
	return !strings.ContainsAny(s, "/\\\x00")
}

func readZipEntry(f *zip.File) ([]byte, error) {
	if f.UncompressedSize64 > maxBundleEntryBytes {
		return nil, fmt.Errorf("%s: entry too large", f.Name)
	}
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	buf, err := io.ReadAll(io.LimitReader(rc, maxBundleEntryBytes+1))
	if err != nil {
		return nil, err
	}
	if len(buf) > maxBundleEntryBytes {
		return nil, fmt.Errorf("%s: entry too large", f.Name)
	}
	return buf, nil
}

// MergeHistograms merges HDR histograms that share a series key. Inputs are
// not modified. Merging the raw distributions is the only correct way to get
// fleet-wide percentiles: averaging or summing per-worker percentiles is not.
func MergeHistograms(parts ...map[string]*hdr.Histogram) map[string]*hdr.Histogram {
	out := make(map[string]*hdr.Histogram)
	for _, part := range parts {
		for k, h := range part {
			if h == nil {
				continue
			}
			if dst, ok := out[k]; ok {
				dst.Merge(h)
				continue
			}
			out[k] = h.Clone()
		}
	}
	return out
}

// SeriesSummary is a merged latency series in nanoseconds.
type SeriesSummary struct {
	Count uint64 `json:"count"`
	Min   int64  `json:"min_nano"`
	P50   int64  `json:"p50_nano"`
	P90   int64  `json:"p90_nano"`
	P95   int64  `json:"p95_nano"`
	P99   int64  `json:"p99_nano"`
	P999  int64  `json:"p999_nano"`
	Max   int64  `json:"max_nano"`
}

func summarize(h *hdr.Histogram) SeriesSummary {
	if h == nil || h.TotalCount() == 0 {
		return SeriesSummary{}
	}
	return SeriesSummary{
		Count: uint64(h.TotalCount()),
		Min:   h.Min(),
		P50:   iev.Percentile(h, 50),
		P90:   iev.Percentile(h, 90),
		P95:   iev.Percentile(h, 95),
		P99:   iev.Percentile(h, 99),
		P999:  iev.Percentile(h, 99.9),
		Max:   h.Max(),
	}
}

// finishInput is everything one Finish merges and writes, copied under
// m.mu so that the merge and the disk writes run without it.
type finishInput struct {
	plan        *planv0.Plan
	gates       map[string]verdict.Gate
	allowPause  bool
	wasPaused   bool
	workerLost  bool
	interrupted bool
	maxSkew     time.Duration
	hardEnd     time.Duration
	// runID is the evidence id (merged run_id); runName the run id on the
	// wire, the plan name.
	runID         string
	runName       string
	engineVersion string
	// dir is the merged evidence directory; empty writes nothing.
	dir string
	// ids are the uploading workers, sorted; bundles and offsets follow
	// them. An offset is zero for a worker whose clock was not measured.
	ids     []string
	bundles []storedEvidence
	offsets []time.Duration
	clocks  map[string]WorkerClock
	// worstClock is the largest clock uncertainty among ids, unmeasured
	// how many of them never measured one.
	worstClock time.Duration
	unmeasured int
	slots      int
	missing    int
	failovers  int
	perWorker  map[string]workerSummary
	// span is the collection window's length, window its unix nanosecond
	// bounds (zeros when the run never started).
	span   time.Duration
	window [2]int64
	// loss lists the slots' lost windows and the tolerance.
	loss *lossInput
	// quorum is set when the run started with fewer workers than planned.
	quorum *quorumRecord
	// outages are the controller outages a resumed execution survived;
	// outageBound is how long autonomous workers wait out one.
	outages     []resumeRecord
	outageBound time.Duration
	// strict is set for a strict execution: Finish then publishes
	// final.json after the merged files.
	strict *strictInput
}

// mergedRun is a merged fleet result. It becomes visible on the Manager
// only once it is on disk.
type mergedRun struct {
	counters map[string]uint64
	hists    map[string]*hdr.Histogram
	journeys *evidencev0.JourneyOutcomes
	report   verdict.Report
	// loss is the lost-load section of fleet.json; nil when no worker
	// was lost and no tolerance was set.
	loss *lossReport
}

// finishInputLocked copies what a Finish at now merges. With an expected
// worker count every slot must have an upload from its current holder
// unless partial is set. The caller holds m.mu.
func (m *Manager) finishInputLocked(partial bool, now time.Time) (*finishInput, error) {
	missing := 0
	for _, sl := range m.slots {
		if !sl.uploaded {
			missing++
		}
	}
	if missing > 0 && !partial {
		return nil, fmt.Errorf("controller: evidence missing: %d of %d worker slots have no upload", missing, len(m.slots))
	}
	ids := make([]string, 0, len(m.bundles))
	for id := range m.bundles {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	in := &finishInput{
		plan:          m.plan,
		gates:         m.gates,
		allowPause:    m.allowPause,
		wasPaused:     m.wasPaused,
		workerLost:    m.workerLost,
		interrupted:   m.interrupted,
		maxSkew:       m.maxSkew,
		hardEnd:       m.hardEnd,
		runID:         m.evidenceID,
		runName:       m.runID,
		engineVersion: m.engineVersion,
		ids:           ids,
		bundles:       make([]storedEvidence, len(ids)),
		offsets:       make([]time.Duration, len(ids)),
		slots:         len(m.slots),
		missing:       missing,
		failovers:     m.failovers,
		perWorker:     m.perWorkerLocked(),
		span:          m.mergedSpan,
		strict:        m.strictInputLocked(partial),
		loss:          m.lossInputLocked(),
	}
	if m.rebound {
		in.quorum = &quorumRecord{Planned: m.planned, Started: m.expected, Min: m.minWorkers}
	}
	if len(m.outages) > 0 {
		in.outages = slices.Clone(m.outages)
		in.outageBound = m.hardEnd + m.grace + defaultAutonomousUploadWindow
	}
	if m.dir != "" && m.evidenceID != "" {
		in.dir = filepath.Join(m.dir, m.evidenceID, "merged")
	}
	for i, id := range ids {
		in.bundles[i] = m.bundles[id]
		if w := m.workers[id]; w != nil && w.clockMeasured {
			in.offsets[i] = w.clockOffset
		}
	}
	in.clocks, in.worstClock, in.unmeasured = m.clockReportLocked(ids)
	if !m.startAt.IsZero() {
		end := now
		if hard := m.startAt.Add(m.hardEnd); end.After(hard) {
			end = hard
		}
		if end.After(m.startAt) {
			in.span = end.Sub(m.startAt)
		}
		start := m.startAt.UnixNano()
		in.window = [2]int64{start, start + int64(in.span)}
	}
	return in, nil
}

// mergeFleet sums the uploaded counters, merges latency histograms,
// rejects conflicting plan bytes, and judges the fleet verdict.
func mergeFleet(in *finishInput) (*mergedRun, error) {
	parts := make([]map[string]uint64, 0, len(in.ids))
	fileParts := make([][]FileDigest, 0, len(in.ids))
	histParts := make([]map[string][]byte, 0, len(in.ids))
	journeys := &evidencev0.JourneyOutcomes{}
	workerFailed := map[string]int{}
	for _, b := range in.bundles {
		parts = append(parts, b.counters)
		fileParts = append(fileParts, b.files)
		histParts = append(histParts, b.histograms)
		if j := b.journeys; j != nil {
			journeys.JourneysStarted += j.GetJourneysStarted()
			journeys.JourneysCompleted += j.GetJourneysCompleted()
			journeys.JourneysFailed += j.GetJourneysFailed()
			journeys.JourneysInterrupted += j.GetJourneysInterrupted()
		}
		for _, sig := range b.failedValidity {
			workerFailed[sig]++
		}
	}
	if _, err := MergeFiles(fileParts...); err != nil {
		return nil, err
	}
	merged := MergeCounters(parts...)
	hists, err := mergeStoredHistograms(histParts...)
	if err != nil {
		return nil, err
	}
	tol := fleetTolerance{}
	if in.loss != nil && in.loss.maxShare > 0 {
		tol = fleetTolerance{lostWorkers: true, lateExcluded: in.loss.lateExcluded}
	}
	report := fleetVerdictGates(in.plan, in.gates, merged, hists, journeys, workerFailed, in.missing, in.failovers, tol)
	loss := lossValidity(&report, in.plan, in.hardEnd, in.loss)
	outageValidity(&report, in.outages, in.outageBound)
	if q := in.quorum; q != nil {
		// A quorum start re-sharded the whole plan over fewer workers:
		// the load is the plan's, sent by fewer generators. Say so.
		report.Validity = append(report.Validity, evidencev0.ValidityRecord{
			Signal: "workers_started", Observed: float64(q.Started), Limit: float64(q.Min), Comparison: "gte", Passed: q.Started >= q.Min,
		})
	}
	if err := workerHealthValidity(&report, in.gates, in.ids, in.bundles); err != nil {
		return nil, err
	}
	noLoadValidity(&report, in.plan, in.hardEnd, merged)
	pausedValidity(&report, merged, in.wasPaused, in.allowPause)
	if in.interrupted {
		if !hasSignal(report.Validity, "run_interrupted") {
			report.Validity = append(report.Validity, evidencev0.ValidityRecord{
				Signal: "run_interrupted", Observed: 1, Limit: 0, Comparison: "eq", Passed: false,
			})
		}
		markInvalid(&report)
	}
	if in.workerLost {
		// A strict run stopped when a worker that was sending load was
		// lost: the fleet sent less than the plan, whatever the rest shows.
		report.Validity = append(report.Validity, evidencev0.ValidityRecord{
			Signal: "worker_lost", Observed: 1, Limit: 0, Comparison: "eq", Passed: false,
		})
		markInvalid(&report)
	}
	clockSkewValidity(&report, in.maxSkew, in.worstClock, in.unmeasured)
	return &mergedRun{counters: merged, hists: hists, journeys: journeys, report: report, loss: loss}, nil
}

// markInvalid makes a report invalid: exit 2, and neither an objective
// nor a journey failure is what decides it.
func markInvalid(report *verdict.Report) {
	report.Invalid = true
	report.ExitCode = 2
	report.ObjectiveFail = false
	report.JourneyFail = false
}

// generatorHealthGates are the default gates that judge the load
// generator itself rather than the target: each worker must pass them on
// its own. Merged, one saturated worker's lag, missed arrivals, queue
// wait or backpressure is diluted by the healthy rest (one worker of 50
// missing 5% of its arrivals is 0.1% of the fleet's), yet its share of
// the load was not sent as planned.
var generatorHealthGates = []string{
	"missed_arrival_rate",
	"p99_scheduler_lag",
	"p99_queue_wait",
	"in_flight_ceiling_hit",
	"adapter_backpressure_time_fraction",
	verdict.GeneratorResourceFaults,
}

// workerSignal names one worker's failed gate in the fleet's validity
// records: worker:<id>:<signal>.
func workerSignal(worker, signal string) string {
	return "worker:" + worker + ":" + signal
}

// workerHealthValidity judges each worker against the fleet's
// generator-health gates (the operator's --gate values, or the defaults;
// a gate turned off is skipped) over the worker's own counters and
// histograms, and adds a failed record worker:<id>:<signal> for each
// worker and gate that fails, which makes the fleet invalid. The merged
// gates are judged as well, as before.
//
// The fleet's limits are statistics over the whole load, and one worker
// holds a small sample of it: 500 identical healthy workers that each hand
// 0.5% of their arrivals over late would see several of them over a 1%
// tail by chance. So the rate and p99 gates (workerOutlierGates) fail a
// worker only when it is clearly worse than the limit allows: a binomial
// test of its count over the limit against the allowed share, at
// workerOutlierAlpha split over every worker and gate judged (see
// workerOutlier). Resource faults, in-flight ceiling hits and backpressure
// time are not sampled: any worker over its limit fails, as before.
func workerHealthValidity(report *verdict.Report, gates map[string]verdict.Gate, ids []string, bundles []storedEvidence) error {
	if gates == nil {
		gates = verdict.DefaultGates()
	}
	sub := map[string]verdict.Gate{}
	tests := 0
	for _, sig := range generatorHealthGates {
		if g, ok := gates[sig]; ok {
			sub[sig] = g
			if workerOutlierGates[sig] {
				tests++
			}
		}
	}
	if len(sub) == 0 {
		return nil
	}
	alpha := workerOutlierAlpha / float64(max(1, tests*len(bundles)))
	var failed []evidencev0.ValidityRecord
	for i, b := range bundles {
		hists := map[string]*hdr.Histogram{}
		for _, series := range []string{"scheduler_lag_nano", verdict.QueueWaitSeries} {
			raw, ok := b.histograms[series]
			if !ok {
				continue
			}
			h, err := iev.Decompress(raw)
			if err != nil {
				return fmt.Errorf("controller: worker %s histogram %q: %w", ids[i], series, err)
			}
			hists[series] = h
		}
		r := verdict.Evaluate(verdict.Input{Counters: b.counters, Histograms: hists, Gates: sub})
		for j := range r.Validity {
			rec := &r.Validity[j]
			if rec.Passed {
				continue
			}
			if workerOutlierGates[rec.Signal] && !workerOutlier(rec.Signal, sub[rec.Signal], b.counters, hists, alpha) {
				continue
			}
			failed = append(failed, evidencev0.ValidityRecord{
				Signal:     workerSignal(ids[i], rec.Signal),
				Observed:   rec.Observed,
				Limit:      rec.Limit,
				Comparison: rec.Comparison,
			})
		}
	}
	if len(failed) == 0 {
		return nil
	}
	report.Validity = append(report.Validity, failed...)
	markInvalid(report)
	return nil
}

// noLoadValidity raises no_load_offered on the merged counters: the plan
// designs load (arrivals over the window, or closed-loop users) but the
// fleet scheduled no arrival and started no iteration or journey. A
// worker does not raise it itself, since its share can be empty.
func noLoadValidity(report *verdict.Report, plan *planv0.Plan, hardEnd time.Duration, c map[string]uint64) {
	if plan == nil || c["scheduled"]+c["vu_iterations"]+c["started"] > 0 {
		return
	}
	if !planIntendsLoad(plan, hardEnd) || hasSignal(report.Validity, "no_load_offered") {
		return
	}
	report.Validity = append(report.Validity, evidencev0.ValidityRecord{
		Signal: "no_load_offered", Observed: 1, Limit: 0, Comparison: "eq", Passed: false,
	})
	markInvalid(report)
}

// planIntendsLoad reports whether the plan designs any load over a window
// of hardEnd: an expected arrival, or a closed-loop scenario.
func planIntendsLoad(plan *planv0.Plan, hardEnd time.Duration) bool {
	if hardEnd > 0 {
		if total, _, err := scheduler.ExpectedArrivals(plan, hardEnd, nil); err == nil && total > 0 {
			return true
		}
	}
	for _, sc := range plan.GetScenarios() {
		if _, vu, err := scheduler.ParseVUs(sc.GetWorkloadModel()); err == nil && vu {
			return true
		}
	}
	return false
}

// clockSkewValidity makes the report invalid when maxSkew is set and some
// worker's clock uncertainty exceeds it or was never measured.
func clockSkewValidity(report *verdict.Report, maxSkew, worst time.Duration, unmeasured int) {
	if maxSkew <= 0 {
		return
	}
	observed := float64(worst) / float64(time.Millisecond)
	passed := unmeasured == 0 && worst <= maxSkew
	if unmeasured > 0 {
		observed = -1
	}
	report.Validity = append(report.Validity, evidencev0.ValidityRecord{
		Signal:     "clock_skew_uncertainty_ms",
		Observed:   observed,
		Limit:      float64(maxSkew) / float64(time.Millisecond),
		Comparison: "lte",
		Passed:     passed,
	})
	if !passed {
		markInvalid(report)
	}
}

// writeMerged writes the merged evidence directory, when in has one.
func writeMerged(in *finishInput, run *mergedRun) error {
	if in.dir == "" {
		return nil
	}
	dir := in.dir
	if err := os.MkdirAll(filepath.Join(dir, "histograms"), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(run.counters)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644); err != nil {
		return err
	}
	if err := writeMergedHistograms(dir, run.hists); err != nil {
		return err
	}
	// The time series, counters.pb, the verdict records and run.json in
	// the single-run layout, so report, compare and the HTML report read a
	// merged directory like any bundle.
	if err := writeMergedBundle(dir, in, run.counters, run.report); err != nil {
		return err
	}
	journeys := run.journeys
	raw, err = json.MarshalIndent(map[string]any{
		"workers":              in.ids,
		"slots":                in.slots,
		"missing_slots":        in.missing,
		"failovers":            in.failovers,
		"journeys_started":     journeys.GetJourneysStarted(),
		"journeys_completed":   journeys.GetJourneysCompleted(),
		"journeys_failed":      journeys.GetJourneysFailed(),
		"journeys_interrupted": journeys.GetJourneysInterrupted(),
		"clock":                in.clocks,
		"run_id":               in.runID,
		"run_name":             in.runName,
		"start_unix_nano":      in.window[0],
		"end_unix_nano":        in.window[1],
		"per_worker":           in.perWorker,
		"lost":                 run.loss,
		"quorum":               in.quorum,
		"controller_outages":   in.outages,
	}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "fleet.json"), raw, 0o644); err != nil {
		return err
	}
	// summary.json uses the same summary/v1 schema as a single run, so CI
	// parsers read fleet and single-run results the same way.
	sum, err := runsummary.FromEvidenceDir(dir)
	if err != nil {
		return err
	}
	sum.ExitCode = run.report.ExitCode
	sum.Verdict = runsummary.VerdictWord(run.report.ExitCode)
	return runsummary.Write(dir, sum)
}

// writeMergedHistograms writes each merged series under dir/histograms and
// their summaries to dir/latency.json.
func writeMergedHistograms(dir string, hists map[string]*hdr.Histogram) error {
	series := make([]string, 0, len(hists))
	for k := range hists {
		series = append(series, k)
	}
	slices.Sort(series)
	summary := make(map[string]SeriesSummary, len(hists))
	for _, k := range series {
		if !validSeries(k) {
			return fmt.Errorf("controller: invalid histogram series %q", k)
		}
		msg, err := iev.ToProto(k, hists[k])
		if err != nil {
			return err
		}
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "histograms", k+".pb"), b, 0o644); err != nil {
			return err
		}
		summary[k] = summarize(hists[k])
	}
	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "latency.json"), raw, 0o644)
}

// fleetVerdict judges the merged run the same way a standalone run is judged:
// validity gates and plan thresholds over the merged counters and histograms,
// then a failed journey is an objective failure. On top of that, evidence
// the fleet cannot vouch for makes the run invalid: a worker's own failed
// validity signal (an overload abort, say), a slot with no upload, or a slot
// whose first holder died, since that holder's share of the load hit the
// target but was never measured.
func fleetVerdict(plan *planv0.Plan, counters map[string]uint64, hists map[string]*hdr.Histogram, journeys *evidencev0.JourneyOutcomes, workerFailed map[string]int, missing, failovers int) verdict.Report {
	return fleetVerdictGates(plan, nil, counters, hists, journeys, workerFailed, missing, failovers, fleetTolerance{})
}

// fleetVerdictGates is fleetVerdict with the operator's validity gates
// (--gate); nil uses verdict.DefaultGates.
// fleetTolerance is what the operator chose to tolerate in the fleet
// verdict.
type fleetTolerance struct {
	// lostWorkers: missing slots and failovers are judged by
	// lost_load_share (see lossValidity), not as gates of their own.
	lostWorkers bool
	// lateExcluded is late-start time already counted in a lost window.
	lateExcluded uint64
}

func fleetVerdictGates(plan *planv0.Plan, gates map[string]verdict.Gate, counters map[string]uint64, hists map[string]*hdr.Histogram, journeys *evidencev0.JourneyOutcomes, workerFailed map[string]int, missing, failovers int, tol fleetTolerance) verdict.Report {
	if gates == nil {
		gates = verdict.DefaultGates()
	}
	report := verdict.Evaluate(verdict.Input{
		Plan:       plan,
		Counters:   counters,
		Histograms: hists,
		Gates:      gates,
	})
	fail := func(signal string, observed float64) {
		report.Validity = append(report.Validity, evidencev0.ValidityRecord{
			Signal:     signal,
			Observed:   observed,
			Limit:      0,
			Comparison: "lte",
			Passed:     false,
		})
		report.Invalid = true
	}
	sigs := make([]string, 0, len(workerFailed))
	// Workers evaluate the default gates locally. The fleet either
	// re-evaluates each default over merged data or explicitly disables it.
	// Only independent failures such as overload_abort must carry through.
	defaults := verdict.DefaultGates()
	for sig := range workerFailed {
		if _, isDefault := defaults[sig]; isDefault {
			continue
		}
		if _, recomputed := gates[sig]; !recomputed {
			sigs = append(sigs, sig)
		}
	}
	slices.Sort(sigs)
	for _, sig := range sigs {
		fail(sig, float64(workerFailed[sig]))
	}
	if missing > 0 && !tol.lostWorkers {
		fail("missing_worker_evidence", float64(missing))
	}
	if failovers > 0 && !tol.lostWorkers {
		fail("worker_failover", float64(failovers))
	}
	// A worker that started more than a second after the shared start (a
	// slot first filled after Start, or a start frame that arrived late)
	// skipped the arrivals it missed, so the fleet ran less load than the
	// plan asked for.
	if late := counters["late_join_skipped_nano"] - min(tol.lateExcluded, counters["late_join_skipped_nano"]); late > 0 {
		fail("late_worker_start_seconds", float64(late)/1e9)
	}
	switch {
	case report.Invalid:
		report.ExitCode = 2
	case report.ExitCode == 0 && slo.UncoveredFailures(plan, counters, journeys.GetJourneysFailed()) > 0:
		// Failed journeys fail the run, but no objective did: read as
		// journey_fail, as a standalone run reports it.
		report.ExitCode = 1
		report.JourneyFail = true
	}
	return report
}

// MergedLatency summarizes the latency histograms merged by the last
// successful Finish, keyed by series.
func (m *Manager) MergedLatency() map[string]SeriesSummary {
	m.mu.Lock()
	defer m.unlock()
	out := make(map[string]SeriesSummary, len(m.mergedHists))
	for k, h := range m.mergedHists {
		out[k] = summarize(h)
	}
	return out
}

// WorkerClock is one worker's clock measurement as fleet.json records it:
// the controller's wall clock minus the worker's, and the round trip that
// bounds it (the true offset is within RTT/2 of OffsetNano).
type WorkerClock struct {
	Measured   bool  `json:"measured"`
	OffsetNano int64 `json:"offset_nano"`
	RTTNano    int64 `json:"rtt_nano"`
}

// clockReportLocked collects the clock measurements of the workers whose
// evidence was merged, the largest remaining uncertainty (RTT/2) among
// them, and how many never reported one.
func (m *Manager) clockReportLocked(ids []string) (map[string]WorkerClock, time.Duration, int) {
	out := make(map[string]WorkerClock, len(ids))
	var worst time.Duration
	unmeasured := 0
	for _, id := range ids {
		w := m.workers[id]
		if w == nil || !w.clockMeasured {
			out[id] = WorkerClock{}
			unmeasured++
			continue
		}
		out[id] = WorkerClock{Measured: true, OffsetNano: int64(w.clockOffset), RTTNano: int64(w.clockRTT)}
		if u := w.clockRTT / 2; u > worst {
			worst = u
		}
	}
	return out, worst, unmeasured
}

// pausedValidity judges load skipped while the run was paused. A pause
// spends run time without load, so the target saw less than the plan asked
// for: paused_arrival_rate (paused over paused plus scheduled) must be 0
// unless allow is set (controller --allow-pause), when it is recorded and
// passes. Fail closed: a paused run is invalid by default, even when no
// arrival was counted as paused. Closed-loop users skip iterations, not
// arrivals, and count the time as vu_paused_nano; wasPaused is the
// controller's own record that it paused the run.
func pausedValidity(report *verdict.Report, counters map[string]uint64, wasPaused, allow bool) {
	paused := counters["paused"]
	var observed float64
	if total := paused + counters["scheduled"]; total > 0 {
		observed = float64(paused) / float64(total)
	}
	if observed == 0 && (wasPaused || counters["vu_paused_nano"] > 0) {
		// No arrival to measure the share by: report the pause itself.
		observed = 1
	}
	limit, passed := 0.0, observed == 0
	if allow {
		limit, passed = 1, true
	}
	report.Validity = append(report.Validity, evidencev0.ValidityRecord{
		Signal:     "paused_arrival_rate",
		Observed:   observed,
		Limit:      limit,
		Comparison: "lte",
		Passed:     passed,
	})
	if !passed {
		markInvalid(report)
	}
}

func hasSignal(recs []evidencev0.ValidityRecord, sig string) bool {
	for i := range recs {
		if recs[i].Signal == sig {
			return true
		}
	}
	return false
}
