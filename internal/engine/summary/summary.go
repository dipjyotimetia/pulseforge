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
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"iter"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/report/phases"
	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// SchemaVersion is the summary.json schema.
const SchemaVersion = "summary/v1"

// FileName is the summary's name inside an evidence directory.
const FileName = "summary.json"

// Summary is summary.json.
type Summary struct {
	SchemaVersion string `json:"schema_version"`
	Run           string `json:"run"`
	Verdict       string `json:"verdict"`
	ExitCode      int    `json:"exit_code"`
	StartedAt     string `json:"started_at"`
	// DurationS is the collection window: start to the last interval,
	// which can include the graceful drain after the hard end. Rates use
	// SendWindowS when it is set.
	DurationS    float64                 `json:"duration_s"`
	Metrics      map[string]Metric       `json:"metrics"`
	Counters     map[string]uint64       `json:"counters"`
	StatusCodes  map[string]uint64       `json:"status_codes"`
	ErrorClasses map[string]uint64       `json:"error_classes"`
	Thresholds   []verdict.ObjectiveJSON `json:"thresholds"`
	Validity     []verdict.ValidityJSON  `json:"validity"`

	// Fields added within summary/v1; readers of older files see them
	// empty.

	// SendWindowS is the send window in seconds: the run's start to its
	// hard end, or to its natural finish before it. Every rate_per_s and
	// per_s figure is over it. Absent for bundles that do not record it
	// (rates then use duration_s).
	SendWindowS float64 `json:"send_window_s,omitempty"`
	// DrainS is how long journeys in flight at the hard end ran on after
	// it (the graceful stop actually used).
	DrainS float64 `json:"drain_s,omitempty"`

	// Reasons explains the verdict, most severe first: each failed
	// validity signal and objective, failed journeys with the top failing
	// step, interrupted journeys and failovers (warnings).
	Reasons []reasons.Reason `json:"reasons"`
	// Scenarios are per-scenario journey outcomes and journey duration.
	Scenarios map[string]Scenario `json:"scenarios,omitempty"`
	// Checks are soft checks by name.
	Checks []Check `json:"checks,omitempty"`
	// Data is bytes sent and received, when the adapters report them.
	Data *Data `json:"data,omitempty"`
	// Phases is where request time went (blocked, dns, connect, tls,
	// sending, waiting, receiving, and protocol extras), run-wide and per
	// step, when the adapters report phases.
	Phases *Phases `json:"phases,omitempty"`
	// SLOs are the plan's service level objectives: each SLI, whether the
	// objective was met, the error budget it left and how much of it the
	// run consumed, the burn rate over time and the multi-window burn
	// alerts.
	SLOs []slo.Result `json:"slos,omitempty"`
}

// Phases are request timing phases. Times are milliseconds; a value under
// the histograms' 1us resolution is 0.
type Phases struct {
	// Names lists the phases recorded, canonical first (blocked, dns,
	// connect, tls, sending, waiting, receiving), then extras by name.
	Names []string `json:"names"`
	// Run is each phase over every request of the run.
	Run map[string]Phase `json:"run"`
	// Steps are each op step's phases, by scenario and step.
	Steps []StepPhases `json:"steps,omitempty"`
}

// StepPhases are one op step's phases.
type StepPhases struct {
	Scenario string           `json:"scenario"`
	Step     string           `json:"step"`
	Phases   map[string]Phase `json:"phases"`
}

// Phase is one phase's distribution. AvgMs is over every request, zeros
// included (a reused connection's connect is 0), as k6 averages.
type Phase struct {
	Count uint64  `json:"count"`
	AvgMs float64 `json:"avg_ms"`
	MinMs float64 `json:"min_ms"`
	MedMs float64 `json:"med_ms"`
	P90Ms float64 `json:"p90_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

// Scenario is one scenario's journeys. Duration runs from a journey's
// intended start to its end, for completed and failed journeys.
type Scenario struct {
	Started     uint64  `json:"started"`
	Completed   uint64  `json:"completed"`
	Failed      uint64  `json:"failed"`
	Interrupted uint64  `json:"interrupted"`
	FailureRate float64 `json:"failure_rate"`
	RatePerS    float64 `json:"rate_per_s"`
	Duration    *Metric `json:"duration,omitempty"`
}

// Check is one soft check's pass count.
type Check struct {
	Name     string  `json:"name"`
	Total    uint64  `json:"total"`
	Passed   uint64  `json:"passed"`
	Failed   uint64  `json:"failed"`
	PassRate float64 `json:"pass_rate"`
}

// Data is the run's transfer volume.
type Data struct {
	BytesSent     uint64  `json:"bytes_sent"`
	BytesReceived uint64  `json:"bytes_received"`
	SentPerS      float64 `json:"sent_per_s"`
	ReceivedPerS  float64 `json:"received_per_s"`
	// Scenarios is the volume per scenario, from the
	// bytes.<scenario>.sent and .received counters.
	Scenarios map[string]ScenarioData `json:"scenarios,omitempty"`
}

// ScenarioData is one scenario's transfer volume.
type ScenarioData struct {
	BytesSent     uint64  `json:"bytes_sent"`
	BytesReceived uint64  `json:"bytes_received"`
	SentPerS      float64 `json:"sent_per_s"`
	ReceivedPerS  float64 `json:"received_per_s"`
}

// Metric is one latency series' digest. Times are milliseconds.
type Metric struct {
	// NoSamples distinguishes operations without latency evidence from zero latency.
	NoSamples bool    `json:"no_samples,omitempty"`
	Count     uint64  `json:"count"`
	Errors    uint64  `json:"errors"`
	RatePerS  float64 `json:"rate_per_s"`
	MinMs     float64 `json:"min_ms"`
	MeanMs    float64 `json:"mean_ms"`
	P50Ms     float64 `json:"p50_ms"`
	P90Ms     float64 `json:"p90_ms"`
	P95Ms     float64 `json:"p95_ms"`
	P99Ms     float64 `json:"p99_ms"`
	P999Ms    float64 `json:"p999_ms"`
	MaxMs     float64 `json:"max_ms"`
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
	Run       string
	ExitCode  int
	StartedAt time.Time
	Duration  time.Duration
	// SendWindow is the window rates are over (run.json
	// send_window_nano); zero falls back to Duration. Drain is the
	// graceful drain after it.
	SendWindow, Drain time.Duration
	Counters          map[string]uint64
	Histograms        map[string]*hdr.Histogram
	// Precomputed digests for series without a histogram (latency.json).
	Digests    map[string]Metric
	Objectives []evidencev0.ObjectiveRecord
	Validity   []evidencev0.ValidityRecord
	// Journeys are run totals when known (run.json); otherwise they come
	// from the journeys.<scenario>.* counters.
	JourneysStarted, JourneysFailed, JourneysInterrupted uint64
	// Failovers and MissingWorkers describe a fleet run.
	Failovers      int
	MissingWorkers []string
	// Intervals are the run's time series, for SLO burn rates over time.
	Intervals []iev.Interval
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
	if in.SendWindow > 0 {
		secs = in.SendWindow.Seconds()
		s.SendWindowS = round(secs, 3)
		s.DrainS = round(in.Drain.Seconds(), 3)
	}
	maps.Copy(s.Metrics, in.Digests)
	for k, h := range in.Histograms {
		if h == nil || strings.HasPrefix(k, record.OKPrefix) {
			continue
		}
		s.Metrics[k] = digest(h)
	}
	// Requests that failed before producing timing samples still count.
	for key := range CounterMetrics(in.Counters) {
		if m := s.Metrics[key]; m.Count == 0 {
			m.NoSamples = true
			s.Metrics[key] = m
		}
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
	s.Reasons = reasons.Compute(reasons.Input{
		ExitCode: in.ExitCode, Validity: in.Validity, Objectives: in.Objectives, Counters: in.Counters,
		JourneysStarted: in.JourneysStarted, JourneysFailed: in.JourneysFailed, JourneysInterrupted: in.JourneysInterrupted,
		Failovers: in.Failovers, MissingWorkers: in.MissingWorkers,
	})
	if s.Reasons == nil {
		s.Reasons = []reasons.Reason{}
	}
	s.Scenarios = scenarios(in.Counters, in.Histograms, secs)
	s.Checks = checks(in.Counters)
	s.Data = data(in.Counters, secs)
	s.Phases = phaseDigest(in.Histograms, scenarioNames(s))
	s.SLOs = slo.Evaluate(in.Objectives, slo.Source{Counters: in.Counters, Histograms: in.Histograms}, in.Intervals)
	return s
}

// CounterMetrics yields plan measures even if no operation produced a sample.
func CounterMetrics(counters map[string]uint64) iter.Seq[string] {
	return func(yield func(string) bool) {
		for k, n := range counters {
			key, ok := strings.CutSuffix(k, ".total")
			if !ok || n == 0 || strings.HasPrefix(key, "checks.") || (strings.HasPrefix(key, "window.") && strings.Contains(key, ".checks.")) {
				continue
			}
			base, _, _ := strings.Cut(key, "@")
			if strings.Count(base, ".") >= 2 && strings.HasSuffix(base, "_nano") && !yield(key) {
				return
			}
		}
	}
}

// scenarioNames are the scenarios the counters name exactly
// (journeys.<scenario>.*, bytes.<scenario>.*), to split phase step keys.
func scenarioNames(s *Summary) []string {
	var out []string
	for n := range s.Scenarios {
		out = append(out, n)
	}
	if s.Data != nil {
		for n := range s.Data.Scenarios {
			if _, dup := s.Scenarios[n]; !dup {
				out = append(out, n)
			}
		}
	}
	slices.Sort(out)
	return out
}

// data reads bytes.sent and bytes.received, and bytes.<scenario>.sent and
// .received per scenario.
func data(c map[string]uint64, secs float64) *Data {
	per := func(n uint64) float64 {
		if secs > 0 {
			return round(float64(n)/secs, 1)
		}
		return 0
	}
	scen := map[string]ScenarioData{}
	var total uint64
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, "bytes.")
		if !ok {
			continue
		}
		total += v
		if name, ok := strings.CutSuffix(rest, ".sent"); ok && name != "" {
			sd := scen[name]
			sd.BytesSent, sd.SentPerS = v, per(v)
			scen[name] = sd
		} else if name, ok := strings.CutSuffix(rest, ".received"); ok && name != "" {
			sd := scen[name]
			sd.BytesReceived, sd.ReceivedPerS = v, per(v)
			scen[name] = sd
		}
	}
	if total == 0 {
		return nil
	}
	sent, recv := c["bytes.sent"], c["bytes.received"]
	d := &Data{BytesSent: sent, BytesReceived: recv, SentPerS: per(sent), ReceivedPerS: per(recv)}
	if len(scen) > 0 {
		d.Scenarios = scen
	}
	return d
}

// phaseDigest reads the phase_nano:<phase> and
// phase_nano:<phase>:<scenario>.<step> histograms.
func phaseDigest(hists map[string]*hdr.Histogram, scenarios []string) *Phases {
	b := phases.Collect(hists, phases.Names{Scenarios: scenarios})
	if b.Empty() {
		return nil
	}
	conv := func(stats []phases.Stat) map[string]Phase {
		out := make(map[string]Phase, len(stats))
		ms := func(ns int64) float64 { return round(float64(ns)/1e6, 3) }
		for _, st := range stats {
			out[st.Phase] = Phase{Count: uint64(st.Count), AvgMs: round(st.Avg/1e6, 3), MinMs: ms(st.Min), MedMs: ms(st.Med),
				P90Ms: ms(st.P90), P95Ms: ms(st.P95), P99Ms: ms(st.P99), MaxMs: ms(st.Max)}
		}
		return out
	}
	p := &Phases{Names: b.Names, Run: conv(b.Run)}
	for _, st := range b.Steps {
		p.Steps = append(p.Steps, StepPhases{Scenario: st.Scenario, Step: st.Step, Phases: conv(st.Phases)})
	}
	return p
}

// scenarios reads journeys.<scenario>.<outcome> counters and the
// journey_nano:<scenario> histograms.
func scenarios(c map[string]uint64, hists map[string]*hdr.Histogram, secs float64) map[string]Scenario {
	out := map[string]Scenario{}
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, "journeys.")
		if !ok {
			continue
		}
		i := strings.LastIndex(rest, ".")
		if i <= 0 {
			continue
		}
		name, outcome := rest[:i], rest[i+1:]
		sc := out[name]
		switch outcome {
		case "completed":
			sc.Completed = v
		case "failed":
			sc.Failed = v
		case "interrupted":
			sc.Interrupted = v
		default:
			continue
		}
		out[name] = sc
	}
	for k, h := range hists {
		name, ok := strings.CutPrefix(k, "journey_nano:")
		if !ok || h == nil || h.TotalCount() == 0 {
			continue
		}
		sc := out[name]
		d := digest(h)
		sc.Duration = &d
		out[name] = sc
	}
	for name, sc := range out {
		sc.Started = sc.Completed + sc.Failed + sc.Interrupted
		if sc.Started > 0 {
			// Not rounded: a rare failure must not publish as 0.
			sc.FailureRate = float64(sc.Failed) / float64(sc.Started)
		}
		if secs > 0 {
			sc.RatePerS = round(float64(sc.Completed+sc.Failed)/secs, 3)
		}
		if sc.Duration != nil && secs > 0 {
			sc.Duration.RatePerS = sc.RatePerS
		}
		out[name] = sc
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// checks reads checks.<name>.total and .pass counters.
func checks(c map[string]uint64) []Check {
	var out []Check
	for k, total := range c {
		rest, ok := strings.CutPrefix(k, "checks.")
		if !ok {
			continue
		}
		name, ok := strings.CutSuffix(rest, ".total")
		if !ok || name == "" {
			continue
		}
		pass := min(c["checks."+name+".pass"], total)
		ch := Check{Name: name, Total: total, Passed: pass, Failed: total - pass}
		if total > 0 {
			// Not rounded: a rare failure must not publish as 1.
			ch.PassRate = float64(pass) / float64(total)
		}
		out = append(out, ch)
	}
	slices.SortFunc(out, func(a, b Check) int { return strings.Compare(a.Name, b.Name) })
	return out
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
	if err := readMetadata(dir, &in); err != nil {
		return nil, err
	}
	// Counters: counters.pb (bundle) or counters.json (merged).
	if raw, err := os.ReadFile(filepath.Join(dir, "counters.pb")); err == nil {
		var c evidencev0.Counters
		if err := proto.Unmarshal(raw, &c); err != nil {
			return nil, fmt.Errorf("counters.pb: %w", err)
		}
		maps.Copy(in.Counters, c.GetValues())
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
		// The series key inside the file is authoritative: a file name
		// cannot hold every key (phase_nano:<phase>:<scenario>.<step>).
		if k := msg.GetSeriesKey(); k != "" {
			name = k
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

	// The time series is only read for SLO burn rates.
	if hasSLO(in.Objectives) {
		ivs, err := iev.ReadIntervals(filepath.Join(dir, "intervals"))
		if err != nil {
			return nil, err
		}
		in.Intervals = ivs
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
	if raw, err := os.ReadFile(filepath.Join(dir, "fleet.json")); err == nil {
		var fl struct {
			Start     int64    `json:"start_unix_nano"`
			End       int64    `json:"end_unix_nano"`
			Failovers int      `json:"failovers"`
			Workers   []string `json:"workers"`
			PerWorker map[string]struct {
				Uploaded bool `json:"uploaded"`
				Evicted  bool `json:"evicted"`
			} `json:"per_worker"`
		}
		if json.Unmarshal(raw, &fl) == nil {
			if in.Duration == 0 && fl.End > fl.Start && fl.Start > 0 {
				in.StartedAt = time.Unix(0, fl.Start)
				in.Duration = time.Duration(fl.End - fl.Start)
			}
			in.Failovers = fl.Failovers
			ids := make([]string, 0, len(fl.PerWorker))
			for id := range fl.PerWorker {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			for _, id := range ids {
				if p := fl.PerWorker[id]; !p.Uploaded && !p.Evicted {
					in.MissingWorkers = append(in.MissingWorkers, id)
				}
			}
		}
	}

	return Build(in), nil
}

// LoadVerdict reads the same records used by summary.json and JUnit without
// loading the histograms. Standalone verdict reports need no counters.
func LoadVerdict(dir string) (verdict.Report, error) {
	if _, err := os.Stat(dir); err != nil {
		return verdict.Report{}, err
	}
	var in Input
	if err := readMetadata(dir, &in); err != nil {
		return verdict.Report{}, err
	}
	rep := verdict.Report{ExitCode: in.ExitCode, Validity: in.Validity, Objectives: in.Objectives, Invalid: in.ExitCode == 2}
	for i := range rep.Validity {
		rep.Invalid = rep.Invalid || !rep.Validity[i].Passed
	}
	for i := range rep.Objectives {
		rep.ObjectiveFail = rep.ObjectiveFail || !rep.Objectives[i].Passed
	}
	if in.ExitCode == 1 && !rep.ObjectiveFail {
		// Exit 1 with no failed objective record: failed journeys (or an
		// abortOnFail threshold, which records no failed objective).
		if hasThresholdAbort(in.Validity) {
			rep.ObjectiveFail = true
		} else {
			rep.JourneyFail = true
		}
	}
	return rep, nil
}

// hasThresholdAbort reports whether an abortOnFail threshold stopped the
// run (its "threshold_abort" validity record).
func hasThresholdAbort(val []evidencev0.ValidityRecord) bool {
	for i := range val {
		if val[i].GetSignal() == "threshold_abort" {
			return true
		}
	}
	return false
}

func readMetadata(dir string, in *Input) error {
	exitKnown := false

	// Run identity and window.
	if raw, err := os.ReadFile(filepath.Join(dir, "run.json")); err == nil {
		var info struct {
			RunID    string `json:"run_id"`
			Start    int64  `json:"start_unix_nano"`
			End      int64  `json:"end_unix_nano"`
			ExitCode *int   `json:"exit_code"`
			Send     int64  `json:"send_window_nano"`
			Drain    int64  `json:"drain_nano"`
			Started  uint64 `json:"journeys_started"`
			Failed   uint64 `json:"journeys_failed"`
			Intr     uint64 `json:"journeys_interrupted"`
		}
		if err := json.Unmarshal(raw, &info); err != nil {
			return fmt.Errorf("run.json: %w", err)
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
		if info.Send > 0 {
			in.SendWindow, in.Drain = time.Duration(info.Send), time.Duration(max(info.Drain, 0))
		}
		in.JourneysStarted, in.JourneysFailed, in.JourneysInterrupted = info.Started, info.Failed, info.Intr
	} else if !os.IsNotExist(err) {
		return err
	}

	// Read the two record sets independently. Older merged runs can have
	// just one of the files and the other set in summary.json.
	read := func(name string, dst any) (bool, error) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if os.IsNotExist(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if err = json.Unmarshal(b, dst); err != nil {
			return false, fmt.Errorf("%s: %w", name, err)
		}
		return true, nil
	}
	haveV, err := read("validity.json", &in.Validity)
	if err != nil {
		return err
	}
	haveO, err := read("objectives.json", &in.Objectives)
	if err != nil {
		return err
	}
	haveRecords := haveV && haveO
	if raw, err := os.ReadFile(filepath.Join(dir, FileName)); err == nil {
		prev, err := parsePrevious(raw)
		if err != nil {
			return err
		}
		if !haveV {
			in.Validity = prev.validity
		}
		if !haveO {
			in.Objectives = prev.objectives
		}
		if !exitKnown && prev.exitKnown {
			in.ExitCode, exitKnown = prev.exit, true
		}
		if prev.summary != nil {
			if in.Run == "" {
				in.Run = prev.summary.Run
			}
			if in.StartedAt.IsZero() && prev.summary.StartedAt != "" {
				if t, err := time.Parse(time.RFC3339Nano, prev.summary.StartedAt); err == nil {
					in.StartedAt = t
				}
			}
			if in.Duration == 0 && prev.summary.DurationS > 0 {
				in.Duration = time.Duration(prev.summary.DurationS * float64(time.Second))
			}
			if in.SendWindow == 0 && prev.summary.SendWindowS > 0 {
				in.SendWindow = time.Duration(prev.summary.SendWindowS * float64(time.Second))
				in.Drain = time.Duration(prev.summary.DrainS * float64(time.Second))
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if !exitKnown {
		// Fail closed: without a recorded exit code, derive it from the
		// records, and with no records at all the run cannot vouch for
		// itself. Failed journeys then fail a passing run, except those a
		// scenario's SLO judges by its error budget, as the run did.
		in.ExitCode = exitFromRecords(in.Validity, in.Objectives, haveRecords)
		if in.JourneysFailed > 0 && in.ExitCode == 0 && uncoveredFailures(dir, in.JourneysFailed) > 0 {
			in.ExitCode = 1
		}
	} else if rec := exitFromRecords(in.Validity, in.Objectives, true); rec > in.ExitCode {
		// The recorded exit code already holds the run's judgement of
		// failed journeys (slo.UncoveredFailures); a failed record can
		// only make it worse.
		in.ExitCode = rec
	}
	return nil
}

// uncoveredFailures is slo.UncoveredFailures over the bundle's plan and
// counters. Without them every failed journey counts (fail closed).
func uncoveredFailures(dir string, failed uint64) uint64 {
	raw, err := os.ReadFile(filepath.Join(dir, "plan.pb"))
	if err != nil {
		return failed
	}
	var plan planv0.Plan
	if proto.Unmarshal(raw, &plan) != nil {
		return failed
	}
	counters := map[string]uint64{}
	if raw, err := os.ReadFile(filepath.Join(dir, "counters.pb")); err == nil {
		var c evidencev0.Counters
		if proto.Unmarshal(raw, &c) != nil {
			return failed
		}
		maps.Copy(counters, c.GetValues())
	} else if raw, err := os.ReadFile(filepath.Join(dir, "counters.json")); err == nil {
		if json.Unmarshal(raw, &counters) != nil {
			return failed
		}
	} else {
		return failed
	}
	return slo.UncoveredFailures(&plan, counters, failed)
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
	slices.Sort(keys)
	for _, k := range keys {
		d := doc[k]
		out[k] = Metric{Count: d.Count, MinMs: ms(d.Min), MeanMs: ms(d.Mean), P50Ms: ms(d.P50), P90Ms: ms(d.P90), P95Ms: ms(d.P95), P99Ms: ms(d.P99), P999Ms: ms(d.P999), MaxMs: ms(d.Max)}
	}
	return out, nil
}

// hasSLO reports whether any objective record is an SLO.
func hasSLO(recs []evidencev0.ObjectiveRecord) bool {
	for i := range recs {
		if slo.IsStatistic(recs[i].GetStatistic()) {
			return true
		}
	}
	return false
}
