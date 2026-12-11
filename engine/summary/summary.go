// Package summary builds and writes summary.json, the machine-readable
// digest of a run (schema "summary/v1"), and its JUnit rendering.
//
// FromEvidenceDir reads either layout:
//
//   - a single-run evidence bundle: run.json, counters.pb, histograms/*.pb,
//     validity.json, objectives.json;
//   - a merged fleet directory: counters.json, histograms/*.pb (or
//     latency.json), fleet.json, and the verdict from validity.json /
//     objectives.json when present, else from an existing summary.json
//     (evidence/v0 or summary/v1).
package summary

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

// SchemaVersion is the summary.json schema.
const SchemaVersion = "summary/v1"

// FileName is the summary's name inside an evidence directory.
const FileName = "summary.json"

// Summary is summary.json.
type Summary struct {
	SchemaVersion string                  `json:"schema_version"`
	Run           string                  `json:"run"`
	Verdict       string                  `json:"verdict"`
	ExitCode      int                     `json:"exit_code"`
	StartedAt     string                  `json:"started_at"`
	DurationS     float64                 `json:"duration_s"`
	Metrics       map[string]Metric       `json:"metrics"`
	Counters      map[string]uint64       `json:"counters"`
	StatusCodes   map[string]uint64       `json:"status_codes"`
	ErrorClasses  map[string]uint64       `json:"error_classes"`
	Thresholds    []verdict.ObjectiveJSON `json:"thresholds"`
	Validity      []verdict.ValidityJSON  `json:"validity"`
}

// Metric is one latency series' digest. Times are milliseconds.
type Metric struct {
	Count    uint64  `json:"count"`
	Errors   uint64  `json:"errors"`
	RatePerS float64 `json:"rate_per_s"`
	MinMs    float64 `json:"min_ms"`
	MeanMs   float64 `json:"mean_ms"`
	P50Ms    float64 `json:"p50_ms"`
	P90Ms    float64 `json:"p90_ms"`
	P95Ms    float64 `json:"p95_ms"`
	P99Ms    float64 `json:"p99_ms"`
	P999Ms   float64 `json:"p999_ms"`
	MaxMs    float64 `json:"max_ms"`
}

// VerdictWord names an exit code.
func VerdictWord(exit int) string {
	switch exit {
	case 0:
		return "PASS"
	case 1:
		return "FAIL"
	case 2:
		return "INVALID"
	}
	return "ERROR"
}

// Input is what Build needs; FromEvidenceDir fills it from disk.
type Input struct {
	Run        string
	ExitCode   int
	StartedAt  time.Time
	Duration   time.Duration
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	// Precomputed digests for series without a histogram (latency.json).
	Digests    map[string]Metric
	Objectives []evidencev0.ObjectiveRecord
	Validity   []evidencev0.ValidityRecord
}

// Build computes a summary from in-memory run results.
func Build(in Input) *Summary {
	s := &Summary{
		SchemaVersion: SchemaVersion,
		Run:           in.Run,
		ExitCode:      in.ExitCode,
		Verdict:       VerdictWord(in.ExitCode),
		DurationS:     round(in.Duration.Seconds(), 3),
		Metrics:       map[string]Metric{},
		Counters:      map[string]uint64{},
		StatusCodes:   map[string]uint64{},
		ErrorClasses:  map[string]uint64{},
		Thresholds:    verdict.ObjectiveRecords(in.Objectives),
		Validity:      verdict.ValidityRecords(in.Validity),
	}
	if !in.StartedAt.IsZero() {
		s.StartedAt = in.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	for k, v := range in.Counters {
		s.Counters[k] = v
		if code, ok := strings.CutPrefix(k, "ops.status."); ok && code != "" {
			s.StatusCodes[code] = v
		}
		if class, ok := strings.CutPrefix(k, "ops.failed."); ok && class != "" {
			s.ErrorClasses[class] = v
		}
	}
	secs := in.Duration.Seconds()
	for k, m := range in.Digests {
		s.Metrics[k] = m
	}
	for k, h := range in.Histograms {
		if h == nil {
			continue
		}
		s.Metrics[k] = digest(h)
	}
	for k, m := range s.Metrics {
		// The op count of a plan metric includes ops without a latency
		// sample (errors before a response); fall back to the samples.
		if n, ok := in.Counters[k+".total"]; ok && n > m.Count {
			m.Count = n
		}
		m.Errors = in.Counters[k+".errors"]
		if secs > 0 {
			m.RatePerS = round(float64(m.Count)/secs, 3)
		}
		s.Metrics[k] = m
	}
	return s
}

func digest(h *hdr.Histogram) Metric {
	if h.TotalCount() == 0 {
		return Metric{}
	}
	ms := func(ns int64) float64 { return round(float64(ns)/1e6, 3) }
	return Metric{
		Count:  uint64(h.TotalCount()),
		MinMs:  ms(h.Min()),
		MeanMs: round(h.Mean()/1e6, 3),
		P50Ms:  ms(h.ValueAtPercentile(50)),
		P90Ms:  ms(h.ValueAtPercentile(90)),
		P95Ms:  ms(h.ValueAtPercentile(95)),
		P99Ms:  ms(h.ValueAtPercentile(99)),
		P999Ms: ms(h.ValueAtPercentile(99.9)),
		MaxMs:  ms(h.Max()),
	}
}

func round(v float64, places int) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}

// Write writes s as dir/summary.json.
func Write(dir string, s *Summary) error {
	if s == nil {
		return errors.New("summary: nil summary")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, FileName), buf.Bytes(), 0o644)
}

// Read parses a summary/v1 file.
func Read(path string) (*Summary, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Summary
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if s.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("%s: schema %q, want %q", path, s.SchemaVersion, SchemaVersion)
	}
	return &s, nil
}

// FromEvidenceDir builds the summary of a single-run bundle or a merged
// fleet directory.
func FromEvidenceDir(dir string) (*Summary, error) {
	in := Input{Counters: map[string]uint64{}, Histograms: map[string]*hdr.Histogram{}}
	exitKnown := false

	// Run identity and window.
	if raw, err := os.ReadFile(filepath.Join(dir, "run.json")); err == nil {
		var info struct {
			RunID    string `json:"run_id"`
			Start    int64  `json:"start_unix_nano"`
			End      int64  `json:"end_unix_nano"`
			ExitCode *int   `json:"exit_code"`
		}
		if err := json.Unmarshal(raw, &info); err != nil {
			return nil, fmt.Errorf("run.json: %w", err)
		}
		in.Run = info.RunID
		if info.Start > 0 {
			in.StartedAt = time.Unix(0, info.Start)
		}
		if info.End > info.Start && info.Start > 0 {
			in.Duration = time.Duration(info.End - info.Start)
		}
		if info.ExitCode != nil {
			in.ExitCode, exitKnown = *info.ExitCode, true
		}
	}

	// Counters: counters.pb (bundle) or counters.json (merged).
	if raw, err := os.ReadFile(filepath.Join(dir, "counters.pb")); err == nil {
		var c evidencev0.Counters
		if err := proto.Unmarshal(raw, &c); err != nil {
			return nil, fmt.Errorf("counters.pb: %w", err)
		}
		for k, v := range c.GetValues() {
			in.Counters[k] = v
		}
	} else if raw, err := os.ReadFile(filepath.Join(dir, "counters.json")); err == nil {
		if err := json.Unmarshal(raw, &in.Counters); err != nil {
			return nil, fmt.Errorf("counters.json: %w", err)
		}
	} else {
		return nil, fmt.Errorf("summary: %s has neither counters.pb nor counters.json", dir)
	}

	// Histograms.
	entries, err := os.ReadDir(filepath.Join(dir, "histograms"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".pb")
		if !ok || e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, "histograms", e.Name()))
		if err != nil {
			return nil, err
		}
		var msg evidencev0.Histogram
		if err := proto.Unmarshal(raw, &msg); err != nil {
			return nil, fmt.Errorf("histograms/%s: %w", e.Name(), err)
		}
		h, err := iev.Decompress(msg.GetHdrCompressed())
		if err != nil {
			return nil, fmt.Errorf("histograms/%s: %w", e.Name(), err)
		}
		in.Histograms[name] = h
	}
	if len(in.Histograms) == 0 {
		if d, err := latencyJSON(filepath.Join(dir, "latency.json")); err != nil {
			return nil, err
		} else {
			in.Digests = d
		}
	}

	// Merged layout: the run id is the directory above merged/, and the
	// fleet window comes from fleet.json when it carries one.
	if in.Run == "" {
		if filepath.Base(dir) == "merged" {
			in.Run = filepath.Base(filepath.Dir(dir))
		} else {
			in.Run = filepath.Base(dir)
		}
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "fleet.json")); err == nil && in.Duration == 0 {
		var fl struct {
			Start int64 `json:"start_unix_nano"`
			End   int64 `json:"end_unix_nano"`
		}
		if json.Unmarshal(raw, &fl) == nil && fl.End > fl.Start && fl.Start > 0 {
			in.StartedAt = time.Unix(0, fl.Start)
			in.Duration = time.Duration(fl.End - fl.Start)
		}
	}

	// Verdict records.
	haveRecords := false
	if raw, err := os.ReadFile(filepath.Join(dir, "validity.json")); err == nil {
		if err := json.Unmarshal(raw, &in.Validity); err != nil {
			return nil, fmt.Errorf("validity.json: %w", err)
		}
		haveRecords = true
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "objectives.json")); err == nil {
		if err := json.Unmarshal(raw, &in.Objectives); err != nil {
			return nil, fmt.Errorf("objectives.json: %w", err)
		}
		haveRecords = true
	}
	if raw, err := os.ReadFile(filepath.Join(dir, FileName)); err == nil {
		prev, perr := parsePrevious(raw)
		if perr != nil {
			return nil, perr
		}
		if !haveRecords {
			in.Validity, in.Objectives = prev.validity, prev.objectives
		}
		if !exitKnown && prev.exitKnown {
			in.ExitCode, exitKnown = prev.exit, true
		}
		if prev.summary != nil {
			if in.StartedAt.IsZero() && prev.summary.StartedAt != "" {
				if t, err := time.Parse(time.RFC3339Nano, prev.summary.StartedAt); err == nil {
					in.StartedAt = t
				}
			}
			if in.Duration == 0 && prev.summary.DurationS > 0 {
				in.Duration = time.Duration(prev.summary.DurationS * float64(time.Second))
			}
		}
	}
	if !exitKnown {
		// Fail closed: without a recorded exit code, derive it from the
		// records, and with no records at all the run cannot vouch for
		// itself.
		in.ExitCode = exitFromRecords(in.Validity, in.Objectives, haveRecords)
	} else if rec := exitFromRecords(in.Validity, in.Objectives, true); rec > in.ExitCode {
		in.ExitCode = rec
	}
	return Build(in), nil
}

func exitFromRecords(val []evidencev0.ValidityRecord, obj []evidencev0.ObjectiveRecord, have bool) int {
	if !have {
		return 2
	}
	for i := range val {
		if !val[i].GetPassed() {
			return 2
		}
	}
	for i := range obj {
		if !obj[i].GetPassed() {
			return 1
		}
	}
	return 0
}

type previous struct {
	exit       int
	exitKnown  bool
	validity   []evidencev0.ValidityRecord
	objectives []evidencev0.ObjectiveRecord
	summary    *Summary
}

// parsePrevious reads an existing summary.json: the evidence/v0 verdict
// document the controller writes for merged runs, or an earlier summary/v1.
func parsePrevious(raw []byte) (previous, error) {
	var head struct {
		SchemaVersion string `json:"schema_version"`
		ExitCode      *int   `json:"exit_code"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return previous{}, fmt.Errorf("summary.json: %w", err)
	}
	p := previous{}
	if head.ExitCode != nil {
		p.exit, p.exitKnown = *head.ExitCode, true
	}
	switch head.SchemaVersion {
	case SchemaVersion:
		var s Summary
		if err := json.Unmarshal(raw, &s); err != nil {
			return previous{}, fmt.Errorf("summary.json: %w", err)
		}
		p.summary = &s
		for _, v := range s.Validity {
			p.validity = append(p.validity, evidencev0.ValidityRecord{Signal: v.Signal, Observed: v.Observed, Limit: v.Limit, Comparison: v.Comparison, Passed: v.Passed})
		}
		for _, o := range s.Thresholds {
			p.objectives = append(p.objectives, evidencev0.ObjectiveRecord{ThresholdId: o.ThresholdID, MetricKey: o.MetricKey, Statistic: o.Statistic, Observed: o.Observed, Limit: o.Limit, Comparison: o.Comparison, Passed: o.Passed})
		}
	default:
		var doc struct {
			Validity   []evidencev0.ValidityRecord  `json:"validity"`
			Objectives []evidencev0.ObjectiveRecord `json:"objectives"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return previous{}, fmt.Errorf("summary.json: %w", err)
		}
		p.validity, p.objectives = doc.Validity, doc.Objectives
	}
	return p, nil
}

// latencyJSON reads the controller's merged latency.json digests.
func latencyJSON(path string) (map[string]Metric, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var doc map[string]struct {
		Count uint64 `json:"count"`
		Min   int64  `json:"min_nano"`
		Mean  int64  `json:"mean_nano"`
		P50   int64  `json:"p50_nano"`
		P90   int64  `json:"p90_nano"`
		P95   int64  `json:"p95_nano"`
		P99   int64  `json:"p99_nano"`
		P999  int64  `json:"p999_nano"`
		Max   int64  `json:"max_nano"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("latency.json: %w", err)
	}
	ms := func(ns int64) float64 { return round(float64(ns)/1e6, 3) }
	out := make(map[string]Metric, len(doc))
	keys := make([]string, 0, len(doc))
	for k := range doc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		d := doc[k]
		out[k] = Metric{Count: d.Count, MinMs: ms(d.Min), MeanMs: ms(d.Mean), P50Ms: ms(d.P50), P90Ms: ms(d.P90), P95Ms: ms(d.P95), P99Ms: ms(d.P99), P999Ms: ms(d.P999), MaxMs: ms(d.Max)}
	}
	return out, nil
}
