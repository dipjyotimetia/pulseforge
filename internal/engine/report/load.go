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
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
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
	// Intervals is the run's time series, oldest first.
	Intervals []Interval
	Plan      *planv0.Plan
	Journeys  *evidencev0.JourneyOutcomes
	// Workers is the fleet's per-worker breakdown; empty for a single run.
	Workers   []Worker
	Failovers int
	// Version is the pulseforge version that recorded the run, when
	// run.json or environment.json carries one.
	Version string
	// HardEnd is the planned hard end; zero when unknown.
	HardEnd time.Time
	// RunJourneys are run.json's journey totals (absent in older
	// bundles and merged directories).
	RunJourneys *JourneyTotals
}

// JourneyTotals counts journeys by outcome.
type JourneyTotals struct {
	Started, Completed, Failed, Interrupted uint64
}

// Interval is one time-series snapshot: counters and latency over [Start, End).
type Interval struct {
	Start, End time.Time
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
}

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
	hists, err := loadHistogramDir(filepath.Join(dir, "histograms"))
	if err != nil {
		return nil, err
	}
	ev.Histograms = hists
	if ev.Intervals, err = loadIntervals(filepath.Join(dir, "intervals")); err != nil {
		return nil, err
	}
	if ev.Report, err = LoadVerdict(dir); err != nil {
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
		for k, v := range c.GetValues() {
			into[k] = v
		}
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

func loadHistogramDir(dir string) (map[string]*hdr.Histogram, error) {
	out := map[string]*hdr.Histogram{}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".pb")
		if !ok || e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var msg evidencev0.Histogram
		if err := proto.Unmarshal(raw, &msg); err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		h, err := iev.Decompress(msg.GetHdrCompressed())
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		if k := msg.GetSeriesKey(); k != "" {
			name = k
		}
		out[name] = h
	}
	return out, nil
}

func loadIntervals(dir string) ([]Interval, error) {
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
		for k, v := range snap.GetCounters().GetValues() {
			iv.Counters[k] = v
		}
		for _, hm := range snap.GetHistograms() {
			h, err := iev.Decompress(hm.GetHdrCompressed())
			if err != nil {
				return nil, fmt.Errorf("intervals/%s: %w", e.Name(), err)
			}
			iv.Histograms[hm.GetSeriesKey()] = h
		}
		out = append(out, iv)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Start.Before(out[j].Start) })
	return out, nil
}

func loadRunInfo(dir string, ev *Evidence) {
	if raw, err := os.ReadFile(filepath.Join(dir, "environment.json")); err == nil {
		var env struct {
			Version  string `json:"pulseforge_version"`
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
		Version     string  `json:"pulseforge_version"`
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
	sort.Strings(ids)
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
	dir = ResolveDir(dir)
	var rep verdict.Report
	v, verr := os.ReadFile(filepath.Join(dir, "validity.json"))
	o, oerr := os.ReadFile(filepath.Join(dir, "objectives.json"))
	switch {
	case verr == nil && oerr == nil:
		if err := json.Unmarshal(v, &rep.Validity); err != nil {
			return rep, fmt.Errorf("validity.json: %w", err)
		}
		if err := json.Unmarshal(o, &rep.Objectives); err != nil {
			return rep, fmt.Errorf("objectives.json: %w", err)
		}
	default:
		raw, err := os.ReadFile(filepath.Join(dir, "summary.json"))
		if err != nil {
			if verr != nil {
				return rep, verr
			}
			return rep, oerr
		}
		var doc struct {
			ExitCode   *int                         `json:"exit_code"`
			Validity   []evidencev0.ValidityRecord  `json:"validity"`
			Objectives []evidencev0.ObjectiveRecord `json:"objectives"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return rep, fmt.Errorf("summary.json: %w", err)
		}
		rep.Validity, rep.Objectives = doc.Validity, doc.Objectives
		if doc.ExitCode != nil {
			rep.ExitCode = *doc.ExitCode
		}
	}
	for i := range rep.Validity {
		if !rep.Validity[i].GetPassed() {
			rep.Invalid = true
		}
	}
	for i := range rep.Objectives {
		if !rep.Objectives[i].GetPassed() {
			rep.ObjectiveFail = true
		}
	}
	code := 0
	switch {
	case rep.Invalid:
		code = 2
	case rep.ObjectiveFail:
		code = 1
	}
	// The recorded exit code also covers what the records do not show:
	// failed journeys (1) and tool errors (3).
	if raw, err := os.ReadFile(filepath.Join(dir, "run.json")); err == nil {
		var info struct {
			ExitCode *int `json:"exit_code"`
		}
		if json.Unmarshal(raw, &info) == nil && info.ExitCode != nil && *info.ExitCode > code {
			code = *info.ExitCode
		}
	}
	if rep.ExitCode > code {
		code = rep.ExitCode
	}
	rep.ExitCode = code
	if code == 1 {
		rep.ObjectiveFail = true
	}
	return rep, nil
}
