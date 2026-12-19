// Package phases reads per-request timing phases from evidence histograms
// for the HTML report, the terminal summary and summary.json.
//
// The engine records one histogram per phase for the whole run,
//
//	phase_nano:<phase>
//
// and one per phase for each op step,
//
//	phase_nano:<phase>:<scenario>.<step>
//
// in nanoseconds. ("<scenario>/<step>" is read too: the shared contract
// first spelled it that way, but a bundle's histogram file name cannot hold
// a '/'.) Canonical phases (blocked, dns, connect, tls, sending,
// waiting, receiving) come first in that order, then protocol-specific
// extras alphabetically. The histograms' lowest trackable value is 1us, so
// a value in the 1us bucket or below (a reused connection's connect time,
// say) is reported as 0.
package phases

import (
	"cmp"
	"slices"
	"strings"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Prefix starts every phase histogram key.
const Prefix = "phase_nano:"

// Key is the evidence key of a run-wide phase histogram, or of one step's
// when scenario or step is set.
func Key(phase, scenario, step string) string {
	if scenario == "" && step == "" {
		return Prefix + phase
	}
	return Prefix + phase + ":" + scenario + "." + step
}

// Stat is one phase's distribution. Times are nanoseconds, 0 at or below
// the histogram floor.
type Stat struct {
	Phase                        string
	Count                        int64
	Avg                          float64
	Min, Med, P90, P95, P99, Max int64
}

// StepPhases is one op step's phases, in canonical order.
type StepPhases struct {
	Scenario, Step string
	Phases         []Stat
}

// Label is "scenario / step", as the report names steps.
func (s StepPhases) Label() string { return s.Scenario + " / " + s.Step }

// Total is the sum of the step's phase means: about its mean latency.
func (s StepPhases) Total() float64 { return Total(s.Phases) }

// Get returns the named phase, if the step recorded it.
func (s StepPhases) Get(phase string) (Stat, bool) { return Get(s.Phases, phase) }

// Breakdown is every phase the evidence holds.
type Breakdown struct {
	// Names are the phases recorded anywhere, canonical first.
	Names []string
	// Run is each phase over every op of the run.
	Run []Stat
	// Steps are per-step phases, in the order Collect was given, then by
	// scenario and step.
	Steps []StepPhases
}

// Empty reports whether the evidence holds no phase histogram with samples.
func (b Breakdown) Empty() bool { return len(b.Run) == 0 && len(b.Steps) == 0 }

// Total is the sum of the phase means.
func Total(stats []Stat) float64 {
	var t float64
	for _, s := range stats {
		t += s.Avg
	}
	return t
}

// Get returns the named phase from stats.
func Get(stats []Stat, phase string) (Stat, bool) {
	for _, s := range stats {
		if s.Phase == phase {
			return s, true
		}
	}
	return Stat{}, false
}

// Names resolves the "<scenario>.<step>" part of step keys, which is
// ambiguous when a name holds a '.'. Steps are known (scenario, step)
// pairs, such as the plan's metrics; Scenarios are known scenario names,
// such as those of the journeys.<scenario>.* counters.
type Names struct {
	Steps     [][2]string
	Scenarios []string
}

// resolver matches a step key's "<scenario>.<step>" (or "/") part.
type resolver struct {
	steps     map[string][2]string
	scenarios []string // longest first
}

func newResolver(n Names) resolver {
	r := resolver{steps: map[string][2]string{}}
	for _, p := range n.Steps {
		r.steps[p[0]+"."+p[1]] = p
		r.steps[p[0]+"/"+p[1]] = p
	}
	r.scenarios = append(r.scenarios, n.Scenarios...)
	slices.SortStableFunc(r.scenarios, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	return r
}

func (r resolver) split(ss string) (scenario, step string, ok bool) {
	if p, ok := r.steps[ss]; ok {
		return p[0], p[1], true
	}
	for _, sc := range r.scenarios {
		if sc == "" {
			continue
		}
		for _, sep := range []string{".", "/"} {
			if st, ok := strings.CutPrefix(ss, sc+sep); ok && st != "" {
				return sc, st, true
			}
		}
	}
	for _, sep := range []string{".", "/"} {
		if sc, st, ok := strings.Cut(ss, sep); ok && sc != "" && st != "" {
			return sc, st, true
		}
	}
	return "", "", false
}

// ParseKey splits a phase histogram key. scenario and step are empty for a
// run-wide key. A step key's "<scenario>.<step>" resolves against names
// first, then splits at the first '.' (or '/').
func ParseKey(k string, names Names) (phase, scenario, step string, ok bool) {
	return parseKey(k, newResolver(names))
}

func parseKey(k string, r resolver) (phase, scenario, step string, ok bool) {
	rest, ok := strings.CutPrefix(k, Prefix)
	if !ok || rest == "" || strings.Contains(rest, "@") {
		return "", "", "", false
	}
	phase, ss, hasStep := strings.Cut(rest, ":")
	if phase == "" {
		return "", "", "", false
	}
	if !hasStep {
		return phase, "", "", true
	}
	scenario, step, ok = r.split(ss)
	if !ok {
		return "", "", "", false
	}
	return phase, scenario, step, true
}

// Sort orders phase names canonically: opmeta.Phases in order, then any
// other name alphabetically.
func Sort(names []string) {
	rank := func(n string) int {
		if i := opmeta.PhaseIndex(n); i >= 0 {
			return i
		}
		return len(opmeta.Phases)
	}
	slices.SortStableFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), strings.Compare(a, b))
	})
}

// Hist is what a phase digest reads: a dense *hdr.Histogram or a sparse
// *hdr.PackedHistogram, which hold the same counts and so give the same
// statistics.
type Hist interface {
	TotalCount() int64
	Min() int64
	Max() int64
	Mean() float64
	ValueAtPercentile(float64) int64
}

// geometry answers bucket questions for floored; it is only read.
var geometry = iev.NewLatencyHistogram()

// floored is v, or 0 when v falls in the histogram's lowest (1us) bucket.
func floored(v int64) int64 {
	if v <= iev.LowestTrackableNano || geometry.ValuesAreEquivalent(v, iev.LowestTrackableNano) {
		return 0
	}
	return v
}

// isNil reports whether h holds no histogram.
func isNil(h Hist) bool {
	switch x := h.(type) {
	case nil:
		return true
	case *hdr.Histogram:
		return x == nil
	case *hdr.PackedHistogram:
		return x == nil
	}
	return false
}

// Of digests one phase histogram; ok is false when it has no samples.
func Of(phase string, h Hist) (Stat, bool) {
	if isNil(h) || h.TotalCount() == 0 {
		return Stat{}, false
	}
	s := Stat{
		Phase: phase,
		Count: h.TotalCount(),
		Min:   floored(h.Min()),
		Med:   floored(h.ValueAtPercentile(50)),
		P90:   floored(h.ValueAtPercentile(90)),
		P95:   floored(h.ValueAtPercentile(95)),
		P99:   floored(h.ValueAtPercentile(99)),
		Max:   floored(h.Max()),
	}
	if m := h.Mean(); m > 0 && floored(int64(m)) > 0 {
		s.Avg = m
	}
	return s, true
}

// mergeInto adds h's samples to dst.
func mergeInto(dst *hdr.Histogram, h Hist) {
	switch x := h.(type) {
	case *hdr.Histogram:
		dst.Merge(x)
	case *hdr.PackedHistogram:
		x.MergeInto(dst)
	}
}

// Collect reads every phase histogram in hists. names resolve ambiguous
// step keys, and names.Steps (the report's steps, in plan order) set the
// order of Steps; other steps follow by scenario and step. A run without
// run-wide keys gets run-wide phases merged from its steps.
func Collect[H Hist](hists map[string]H, names Names) Breakdown {
	r := newResolver(names)
	pos := make(map[[2]string]int, len(names.Steps))
	for i, p := range names.Steps {
		if _, dup := pos[p]; !dup {
			pos[p] = i
		}
	}
	run := map[string]Hist{}
	steps := map[[2]string]map[string]Hist{}
	seen := map[string]bool{}
	for k, h := range hists {
		phase, scenario, step, ok := parseKey(k, r)
		if !ok || isNil(h) || h.TotalCount() == 0 {
			continue
		}
		seen[phase] = true
		if scenario == "" {
			run[phase] = h
			continue
		}
		id := [2]string{scenario, step}
		if steps[id] == nil {
			steps[id] = map[string]Hist{}
		}
		steps[id][phase] = h
	}
	var b Breakdown
	for n := range seen {
		b.Names = append(b.Names, n)
	}
	Sort(b.Names)

	ids := make([][2]string, 0, len(steps))
	for id := range steps {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b [2]string) int {
		pa, aok := pos[a]
		pb, bok := pos[b]
		switch {
		case aok && bok:
			return cmp.Compare(pa, pb)
		case aok:
			return -1
		case bok:
			return 1
		}
		return cmp.Or(strings.Compare(a[0], b[0]), strings.Compare(a[1], b[1]))
	})
	for _, id := range ids {
		sp := StepPhases{Scenario: id[0], Step: id[1]}
		for _, n := range b.Names {
			if st, ok := Of(n, steps[id][n]); ok {
				sp.Phases = append(sp.Phases, st)
			}
		}
		b.Steps = append(b.Steps, sp)
	}

	for _, n := range b.Names {
		h := run[n]
		if h == nil {
			// Older or partial evidence: merge the steps' histograms.
			var merged *hdr.Histogram
			for _, id := range ids {
				if sh := steps[id][n]; sh != nil {
					if merged == nil {
						merged = iev.NewLatencyHistogram()
					}
					mergeInto(merged, sh)
				}
			}
			if merged != nil {
				h = merged
			}
		}
		if st, ok := Of(n, h); ok {
			b.Run = append(b.Run, st)
		}
	}
	return b
}
