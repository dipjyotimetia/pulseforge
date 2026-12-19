// Package report turns an evidence directory into a human report: a single
// self-contained HTML file with inline SVG charts, readable without
// JavaScript or network access. It reads a single-run evidence bundle or a
// controller's merged fleet directory.
package report

import (
	"cmp"
	"encoding/json"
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
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/report/phases"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// Evidence is everything a report reads from an evidence directory.
type Evidence struct {
	// Dir is the directory the evidence was read from (the merged
	// directory for a fleet run).
	Dir string
	// Fleet is true for a controller's merged directory.
	Fleet bool
	RunID string
	// Start and End bound the collection window. Either may be zero when
	// the directory does not record it.
	Start, End time.Time
	Report     verdict.Report
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	// Phases are the phase_nano:* series, kept sparse: a run of many steps
	// has seven or more of them per step, too many to hold dense. Load
	// puts them here, not in Histograms; evidence built in memory may
	// leave this empty and keep them in Histograms.
	Phases map[string]*hdr.PackedHistogram
	// Intervals is the run's time series, oldest first. Load decodes only
	// the histograms the report draws over time (IntervalSeries).
	Intervals []Interval
	Plan      *planv0.Plan
	Journeys  *evidencev0.JourneyOutcomes
	// Workers is the fleet's per-worker breakdown; empty for a single run.
	Workers   []Worker
	Failovers int
	// Version is the typhon version that recorded the run, when
	// run.json or environment.json carries one.
	Version string
	// HardEnd is the planned hard end; zero when unknown.
	HardEnd time.Time
	// SendWindow is run.json's send window (start to the hard end or the
	// natural finish), zero when unknown; Drain is the graceful drain
	// after it.
	SendWindow, Drain time.Duration
	// RunJourneys are run.json's journey totals (absent in older
	// bundles and merged directories).
	RunJourneys *JourneyTotals
}

// JourneyTotals counts journeys by outcome.
type JourneyTotals struct {
	Started, Completed, Failed, Interrupted uint64
}

// Interval is one time-series snapshot: counters and latency over [Start, End).
type Interval = iev.Interval

// Worker is one fleet worker as fleet.json records it.
type Worker struct {
	ID            string
	Uploaded      bool
	Evicted       bool
	HasStats      bool
	Requests      uint64
	Errors        uint64
	P99           time.Duration
	ClockMeasured bool
	ClockOffset   time.Duration
	ClockRTT      time.Duration
}

// RateWindow is what rates are computed over: the send window when the
// evidence records it, else the collection window.
func (e *Evidence) RateWindow() time.Duration {
	if e.SendWindow > 0 {
		return e.SendWindow
	}
	return e.Duration()
}

// Duration is the collection window, or zero when unknown.
func (e *Evidence) Duration() time.Duration {
	if e.Start.IsZero() || !e.End.After(e.Start) {
		return 0
	}
	return e.End.Sub(e.Start)
}

// ResolveDir maps a path to the directory holding evidence: a fleet run
// directory (one that has merged/) resolves to its merged directory.
func ResolveDir(dir string) string {
	merged := filepath.Join(dir, "merged")
	if st, err := os.Stat(merged); err == nil && st.IsDir() {
		if _, err := os.Stat(filepath.Join(dir, "counters.pb")); err != nil {
			return merged
		}
	}
	return dir
}

// isFleetDir reports whether dir is a controller's merged directory.
func isFleetDir(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "fleet.json"))
	return err == nil
}

// Load reads a single-run evidence bundle or a fleet's merged directory
// (or the fleet run directory above it).
func Load(dir string) (*Evidence, error) {
	dir = ResolveDir(dir)
	st, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("report: %s is not a directory", dir)
	}
	ev := &Evidence{
		Dir:        dir,
		Fleet:      isFleetDir(dir),
		Counters:   map[string]uint64{},
		Histograms: map[string]*hdr.Histogram{},
	}
	if err := loadCounters(dir, ev.Counters); err != nil {
		return nil, err
	}
	hists, phaseHists, err := loadHistogramDir(filepath.Join(dir, "histograms"))
	if err != nil {
		return nil, err
	}
	ev.Histograms, ev.Phases = hists, phaseHists
	if ev.Report, err = LoadVerdict(dir); err != nil {
		return nil, err
	}
	if ev.Intervals, err = iev.ReadIntervals(filepath.Join(dir, "intervals"), IntervalSeries(ev.Report.Objectives)); err != nil {
		return nil, err
	}
	loadRunInfo(dir, ev)
	if raw, err := os.ReadFile(filepath.Join(dir, "plan.pb")); err == nil {
		var p planv0.Plan
		if proto.Unmarshal(raw, &p) == nil {
			ev.Plan = &p
		}
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "journeys.pb")); err == nil {
		var j evidencev0.JourneyOutcomes
		if proto.Unmarshal(raw, &j) == nil {
			ev.Journeys = &j
		}
	}
	if ev.Fleet {
		if err := loadFleet(dir, ev); err != nil {
			return nil, err
		}
	}
	if ev.Start.IsZero() && len(ev.Intervals) > 0 {
		ev.Start = ev.Intervals[0].Start
		ev.End = ev.Intervals[len(ev.Intervals)-1].End
	}
	return ev, nil
}

// loadCounters reads counters.pb, or a merged directory's counters.json.
func loadCounters(dir string, into map[string]uint64) error {
	raw, err := os.ReadFile(filepath.Join(dir, "counters.pb"))
	if err == nil {
		var c evidencev0.Counters
		if err := proto.Unmarshal(raw, &c); err != nil {
			return fmt.Errorf("counters.pb: %w", err)
		}
		maps.Copy(into, c.GetValues())
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	raw, err = os.ReadFile(filepath.Join(dir, "counters.json"))
	if err != nil {
		return fmt.Errorf("report: %s holds no counters.pb or counters.json: not an evidence directory", dir)
	}
	if err := json.Unmarshal(raw, &into); err != nil {
		return fmt.Errorf("counters.json: %w", err)
	}
	return nil
}

// loadHistogramDir reads a histograms directory: phase series sparse,
// every other series dense.
func loadHistogramDir(dir string) (map[string]*hdr.Histogram, map[string]*hdr.PackedHistogram, error) {
	out := map[string]*hdr.Histogram{}
	phaseOut := map[string]*hdr.PackedHistogram{}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return out, phaseOut, nil
	}
	if err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".pb")
		if !ok || e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, nil, err
		}
		var msg evidencev0.Histogram
		if err := proto.Unmarshal(raw, &msg); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		if k := msg.GetSeriesKey(); k != "" {
			name = k
		}
		if strings.HasPrefix(name, phases.Prefix) {
			p, err := iev.DecompressPacked(msg.GetHdrCompressed())
			if err != nil {
				return nil, nil, fmt.Errorf("%s: %w", e.Name(), err)
			}
			phaseOut[name] = p
			continue
		}
		h, err := iev.Decompress(msg.GetHdrCompressed())
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		out[name] = h
	}
	return out, phaseOut, nil
}

// IntervalSeries is the interval histograms a report reads: the step,
// scheduler lag and queue wait series it draws over time and the SLO
// series whose burn it charts. Phase, success-only and journey series are
// never drawn over time, and on a run of many steps they are most of the
// intervals' bytes.
func IntervalSeries(objectives []evidencev0.ObjectiveRecord) func(string) bool {
	isSLO := slo.IntervalSeries(objectives)
	return func(k string) bool {
		if isSLO(k) {
			return true
		}
		return !strings.HasPrefix(k, phases.Prefix) && !strings.HasPrefix(k, record.OKPrefix) && !strings.HasPrefix(k, journeyHist)
	}
}

func loadRunInfo(dir string, ev *Evidence) {
	if raw, err := os.ReadFile(filepath.Join(dir, "environment.json")); err == nil {
		var env struct {
			Version  string `json:"typhon_version"`
			Version2 string `json:"version"`
		}
		if json.Unmarshal(raw, &env) == nil {
			ev.Version = cmp.Or(env.Version, env.Version2)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "run.json"))
	if err != nil {
		return
	}
	var info struct {
		RunID       string  `json:"run_id"`
		Start       int64   `json:"start_unix_nano"`
		End         int64   `json:"end_unix_nano"`
		HardEnd     int64   `json:"hard_end_unix_nano"`
		SendWindow  int64   `json:"send_window_nano"`
		Drain       int64   `json:"drain_nano"`
		Version     string  `json:"typhon_version"`
		Version2    string  `json:"version"`
		Started     *uint64 `json:"journeys_started"`
		Completed   *uint64 `json:"journeys_completed"`
		Failed      *uint64 `json:"journeys_failed"`
		Interrupted *uint64 `json:"journeys_interrupted"`
	}
	if json.Unmarshal(raw, &info) != nil {
		return
	}
	ev.RunID = info.RunID
	ev.Version = cmp.Or(info.Version, info.Version2, ev.Version)
	if info.HardEnd > 0 {
		ev.HardEnd = time.Unix(0, info.HardEnd)
	}
	if info.SendWindow > 0 {
		ev.SendWindow, ev.Drain = time.Duration(info.SendWindow), time.Duration(max(info.Drain, 0))
	}
	if info.Started != nil {
		val := func(p *uint64) uint64 {
			if p == nil {
				return 0
			}
			return *p
		}
		ev.RunJourneys = &JourneyTotals{Started: *info.Started, Completed: val(info.Completed), Failed: val(info.Failed), Interrupted: val(info.Interrupted)}
	}
	if info.Start > 0 {
		ev.Start = time.Unix(0, info.Start)
	}
	if info.End > 0 {
		ev.End = time.Unix(0, info.End)
	}
}

// fleetDoc is the part of a merged fleet.json a report reads.
type fleetDoc struct {
	RunID     string   `json:"run_id"`
	Workers   []string `json:"workers"`
	Failovers int      `json:"failovers"`
	Started   *uint64  `json:"journeys_started"`
	Completed uint64   `json:"journeys_completed"`
	Failed    uint64   `json:"journeys_failed"`
	Interrupt uint64   `json:"journeys_interrupted"`
	Start     int64    `json:"start_unix_nano"`
	End       int64    `json:"end_unix_nano"`
	Clock     map[string]struct {
		Measured   bool  `json:"measured"`
		OffsetNano int64 `json:"offset_nano"`
		RTTNano    int64 `json:"rtt_nano"`
	} `json:"clock"`
	PerWorker map[string]struct {
		Uploaded bool   `json:"uploaded"`
		Evicted  bool   `json:"evicted"`
		Requests uint64 `json:"requests"`
		Errors   uint64 `json:"errors"`
		P99Nano  int64  `json:"p99_nano"`
	} `json:"per_worker"`
}

func loadFleet(dir string, ev *Evidence) error {
	raw, err := os.ReadFile(filepath.Join(dir, "fleet.json"))
	if err != nil {
		return err
	}
	var doc fleetDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("fleet.json: %w", err)
	}
	ev.Failovers = doc.Failovers
	if doc.Started != nil && ev.RunJourneys == nil {
		ev.RunJourneys = &JourneyTotals{Started: *doc.Started, Completed: doc.Completed, Failed: doc.Failed, Interrupted: doc.Interrupt}
	}
	if ev.RunID == "" {
		ev.RunID = doc.RunID
	}
	if ev.RunID == "" {
		// <dir>/<run>/merged
		ev.RunID = filepath.Base(filepath.Dir(filepath.Clean(dir)))
	}
	if ev.Start.IsZero() && doc.Start > 0 {
		ev.Start = time.Unix(0, doc.Start)
	}
	if ev.End.IsZero() && doc.End > 0 {
		ev.End = time.Unix(0, doc.End)
	}
	seen := map[string]bool{}
	ids := append([]string(nil), doc.Workers...)
	for id := range doc.PerWorker {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		w := Worker{ID: id}
		if c, ok := doc.Clock[id]; ok {
			w.ClockMeasured = c.Measured
			w.ClockOffset = time.Duration(c.OffsetNano)
			w.ClockRTT = time.Duration(c.RTTNano)
		}
		if p, ok := doc.PerWorker[id]; ok {
			w.HasStats = true
			w.Uploaded = p.Uploaded
			w.Evicted = p.Evicted
			w.Requests = p.Requests
			w.Errors = p.Errors
			w.P99 = time.Duration(p.P99Nano)
		} else {
			// Listed in workers: its evidence was merged.
			w.Uploaded = true
		}
		ev.Workers = append(ev.Workers, w)
	}
	return nil
}

// LoadVerdict reads the verdict of a single-run bundle (validity.json,
// objectives.json and run.json) or of a merged fleet directory, which may
// hold only summary.json.
func LoadVerdict(dir string) (verdict.Report, error) {
	return summary.LoadVerdict(ResolveDir(dir))
}
