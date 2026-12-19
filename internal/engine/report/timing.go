package report

import (
	"cmp"
	"fmt"
	"html"
	"html/template"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dipjyotimetia/typhon/internal/engine/report/phases"
)

// Request timing breakdown: where each request's time went (blocked, dns,
// connect, tls, sending, waiting, receiving), from the phase_nano:*
// histograms, and bytes per scenario from bytes.<scenario>.* counters.

// timingView is the "Request timing breakdown" section; nil hides it.
type timingView struct {
	Chart     template.HTML
	Legend    []legendItem
	ChartNote string
	Run       table
	Steps     []timingStep
	Hints     []string
}

// timingStep is one step's expandable phase table.
type timingStep struct {
	Scenario, Step, Summary string
	Table                   table
}

// maxPhaseBars caps the step rows of the stacked-bar chart; the tables list
// every step.
const maxPhaseBars = 12

// phaseBreakdown collects the evidence's phases, with steps in the
// report's step order.
func phaseBreakdown(ev *Evidence, steps []stepStat) phases.Breakdown {
	n := phases.Names{Scenarios: scenarioNames(ev, seriesOf(steps))}
	for _, s := range steps {
		n.Steps = append(n.Steps, [2]string{s.scenario, s.step})
	}
	if len(ev.Phases) > 0 {
		return phases.Collect(ev.Phases, n)
	}
	return phases.Collect(ev.Histograms, n)
}

// phaseSlots maps each phase to a palette slot: canonical phases keep one
// colour across runs; the first extra is grey, the second takes the last
// slot, any others are grey.
func phaseSlots(names []string) map[string]int {
	fixed := map[string]int{"waiting": 1, "connect": 2, "sending": 3, "blocked": 4, "dns": 5, "receiving": 6, "tls": 7}
	out := map[string]int{}
	extra := 0
	for _, n := range names {
		if s, ok := fixed[n]; ok {
			out[n] = s
			continue
		}
		if extra == 1 {
			out[n] = 8
		} else {
			out[n] = 0
		}
		extra++
	}
	return out
}

func timingSection(b phases.Breakdown) *timingView {
	if b.Empty() {
		return nil
	}
	slots := phaseSlots(b.Names)
	t := &timingView{}
	for _, n := range b.Names {
		t.Legend = append(t.Legend, legendItem{Name: n, Class: slotClass(slots[n])})
	}

	type bar struct {
		label string
		stats []phases.Stat
	}
	var rows []bar
	if len(b.Run) > 0 && len(b.Steps) != 1 {
		rows = append(rows, bar{"All requests", b.Run})
	}
	for i, s := range b.Steps {
		if i == maxPhaseBars {
			t.ChartNote = "The chart shows the first " + strconv.Itoa(maxPhaseBars) + " of " + strconv.Itoa(len(b.Steps)) + " steps; the tables below list every step."
			break
		}
		rows = append(rows, bar{s.Label(), s.Phases})
	}
	labels := make([]string, len(rows))
	stats := make([][]phases.Stat, len(rows))
	for i, r := range rows {
		labels[i], stats[i] = r.label, r.stats
	}
	t.Chart = phaseBars("phase-bars", "Mean time per request phase, by step", labels, stats, slots)

	t.Run = phaseTable("phases-run", b.Run, slots)
	for i, s := range b.Steps {
		sum := "mean " + fmtMs(s.Total())
		if d, share := dominant(s.Phases); d != "" {
			sum += " · largest " + d + " (" + fmtPct(share) + ")"
		}
		t.Steps = append(t.Steps, timingStep{Scenario: s.Scenario, Step: s.Step, Summary: sum, Table: phaseTable("phases-step-"+strconv.Itoa(i), s.Phases, slots)})
	}
	t.Hints = phaseHints(b)
	return t
}

// dominant is the phase with the largest share of the mean, when there is
// time to share.
func dominant(stats []phases.Stat) (string, float64) {
	tot := phases.Total(stats)
	if tot <= 0 {
		return "", 0
	}
	best := phases.Stat{}
	for _, s := range stats {
		if s.Avg > best.Avg {
			best = s
		}
	}
	return best.Phase, best.Avg / tot
}

func phaseTable(id string, stats []phases.Stat, slots map[string]int) table {
	t := table{ID: id, Cols: []col{
		{Label: "Phase", Left: true}, {Label: "Avg", Title: "mean over every request, zeros included"}, {Label: "Med"},
		{Label: "p90"}, {Label: "p95"}, {Label: "p99"}, {Label: "Max"},
	}}
	ms := func(ns int64) cell { return numCell(fmtMs(float64(ns)), float64(ns), "") }
	for _, s := range stats {
		name := `<span class="key sq ` + slotClass(slots[s.Phase]) + `"></span> <span class="mono">` + html.EscapeString(s.Phase) + `</span>`
		r := row{Cells: []cell{
			{HTML: template.HTML(name), Sort: s.Phase, Left: true},
			numCell(fmtMs(s.Avg), s.Avg, "em"),
			ms(s.Med), ms(s.P90), ms(s.P95), ms(s.P99), ms(s.Max),
		}}
		t.Rows = append(t.Rows, r)
	}
	return t
}

// Hint thresholds: new connections (dns + connect + tls) or waiting for a
// connection (blocked) taking this share of the mean request time.
const (
	connHintShare    = 0.20
	blockedHintShare = 0.10
)

type phaseShares struct {
	conn, blocked, total float64
	connectMed           int64
	blockedP95           int64
}

func sharesOf(stats []phases.Stat) phaseShares {
	var s phaseShares
	s.total = phases.Total(stats)
	for _, st := range stats {
		switch st.Phase {
		case "dns", "tls":
			s.conn += st.Avg
		case "connect":
			s.conn += st.Avg
			s.connectMed = st.Med
		case "blocked":
			s.blocked = st.Avg
			s.blockedP95 = st.P95
		}
	}
	return s
}

func (s phaseShares) connHigh() bool {
	return s.total > 0 && s.conn/s.total >= connHintShare
}

func (s phaseShares) blockedHigh() bool {
	return s.total > 0 && s.blocked/s.total >= blockedHintShare
}

const (
	connAdvice    = "Connections are probably not being reused: check that the target and any proxy keep connections alive, and that requests are not closing them."
	blockedAdvice = "The connection pool or the server's stream limit is saturated: if the plan sets adapters.http maxConnsPerHost or adapters.grpc connsPerTarget, raise it, or lower the in-flight ceiling."
)

// phaseHints explain phase mixes that point at the client side: new
// connections on most requests (no reuse), or requests queueing for a
// connection (pool saturation). Run-wide first; failing that, the steps
// where it happens.
func phaseHints(b phases.Breakdown) []string {
	var out []string
	run := sharesOf(b.Run)
	if run.connHigh() {
		h := "New connections (dns + connect + tls) take " + fmtPct(run.conn/run.total) + " of the mean request time (" + fmtMs(run.conn) + " of " + fmtMs(run.total) + ")."
		if run.connectMed > 0 {
			h += " At least half the requests opened one (median connect " + fmtMs(float64(run.connectMed)) + ")."
		}
		out = append(out, h+" "+connAdvice)
	} else if names := stepsWhere(b.Steps, func(s phaseShares) (bool, float64) { return s.connHigh(), s.conn / s.total }); names != "" {
		out = append(out, "New connections (dns + connect + tls) take a large share of the mean request time at "+names+". "+connAdvice)
	}
	if run.blockedHigh() {
		h := "Requests waited for a free connection or stream (blocked) for " + fmtPct(run.blocked/run.total) + " of the mean request time (avg " + fmtMs(run.blocked) + ", p95 " + fmtMs(float64(run.blockedP95)) + ")."
		out = append(out, h+" "+blockedAdvice)
	} else if names := stepsWhere(b.Steps, func(s phaseShares) (bool, float64) { return s.blockedHigh(), s.blocked / s.total }); names != "" {
		out = append(out, "Requests waited for a free connection or stream (blocked) for a large share of the mean request time at "+names+". "+blockedAdvice)
	}
	return out
}

// stepsWhere names up to three steps where test holds, largest share
// first: "shop / pay (41%), browse / home (30%)".
func stepsWhere(steps []phases.StepPhases, test func(phaseShares) (bool, float64)) string {
	if len(steps) < 2 {
		return ""
	}
	type hit struct {
		label string
		share float64
	}
	var hits []hit
	for _, s := range steps {
		if ok, share := test(sharesOf(s.Phases)); ok {
			hits = append(hits, hit{s.Label(), share})
		}
	}
	slices.SortStableFunc(hits, func(a, b hit) int { return cmp.Compare(b.share, a.share) })
	var parts []string
	for i, h := range hits {
		if i == 3 {
			parts = append(parts, plural(len(hits)-3, "more step", "more steps"))
			break
		}
		parts = append(parts, h.label+" ("+fmtPct(h.share)+")")
	}
	return strings.Join(parts, ", ")
}

// phaseBars draws one horizontal bar per row, stacked by phase mean, on a
// shared millisecond axis.
func phaseBars(id, label string, labels []string, rows [][]phases.Stat, slots map[string]int) template.HTML {
	const pitch, barH = 26.0, 16.0
	c := chartSize{w: 1200, l: 210, r: 84, t: 8, b: 26}
	natural := c.t + c.b + pitch*float64(len(rows))
	c.h = math.Max(120, natural)
	top0 := c.t + (c.h-natural)/2
	most := 0.0
	for _, r := range rows {
		most = math.Max(most, phases.Total(r))
	}
	if most <= 0 {
		return emptyChart("Every phase was 0 (below the 1 µs resolution).")
	}
	top, step := niceScale(most/1e6, 5)
	sx := func(ms float64) float64 { return c.l + c.plotW()*ms/top }
	var b strings.Builder
	svgOpen(&b, "chart phases", id, label, c, "")
	axisY := c.h - c.b
	b.WriteString(`<g class="grid">`)
	for v := step; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, sx(v), sx(v), top0, axisY)
	}
	b.WriteString(`</g><g class="xtick">`)
	for v := 0.0; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s</text>`, sx(v), c.h-7, html.EscapeString(niceTick(v)+" ms"))
	}
	b.WriteString(`</g>`)
	fmt.Fprintf(&b, `<line class="axis" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.l, top0, axisY)
	for i, r := range rows {
		y := top0 + pitch*float64(i) + (pitch-barH)/2
		tot := phases.Total(r)
		fmt.Fprintf(&b, `<g class="prow"><title>%s: mean %s</title>`, html.EscapeString(labels[i]), html.EscapeString(fmtMs(tot)))
		fmt.Fprintf(&b, `<text class="plabel" x="%.1f" y="%.1f">%s</text>`, c.l-8, y+barH/2+4, html.EscapeString(ellipsis(labels[i], 30)))
		x := c.l
		for _, s := range r {
			w := c.plotW() * s.Avg / 1e6 / top
			if w < 0.05 {
				continue
			}
			tip := labels[i] + "\n" + s.Phase + ": " + fmtMs(s.Avg) + " mean (" + fmtPct(s.Avg/tot) + ")\np95 " + fmtMs(float64(s.P95))
			fmt.Fprintf(&b, `<rect class="bar pseg %s" x="%.1f" y="%.1f" width="%.1f" height="%.1f" tabindex="0" data-tip="%s"/>`,
				slotClass(slots[s.Phase]), x, y, w, barH, html.EscapeString(tip))
			x += w
		}
		fmt.Fprintf(&b, `<text class="ptotal" x="%.1f" y="%.1f">%s</text></g>`, x+6, y+barH/2+4, html.EscapeString(fmtMs(tot)))
	}
	b.WriteString(`</svg>`)
	return template.HTML(b.String())
}

// ellipsis shortens s to n runes.
func ellipsis(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n-1]) + "…"
}

// scenarioBytes reads bytes.<scenario>.sent and .received counters.
func scenarioBytes(c map[string]uint64) map[string][2]uint64 {
	out := map[string][2]uint64{}
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, "bytes.")
		if !ok {
			continue
		}
		if n, ok := strings.CutSuffix(rest, ".sent"); ok && n != "" {
			b := out[n]
			b[0] = v
			out[n] = b
		} else if n, ok := strings.CutSuffix(rest, ".received"); ok && n != "" {
			b := out[n]
			b[1] = v
			out[n] = b
		}
	}
	return out
}
