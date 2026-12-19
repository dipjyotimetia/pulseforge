package report

import (
	"fmt"
	"html"
	"html/template"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
)

// Each function here builds one section of the view from aggregates.

func timeCharts(ev *Evidence, tl *timeline, cs *chartSet, steps []stepStat, all *hdr.Histogram, limits []objectiveLimit) []chartCard {
	var out []chartCard
	if tl.len() < 2 {
		return nil
	}
	out = append(out, chartCard{ID: "throughput", Title: "Throughput",
		Desc: "Requests and failed requests per second.",
		SVG: cs.time(timeSpec{ID: "throughput-svg", Label: "Throughput over time", Size: sizeFull, Kind: yRate, Series: []tseries{
			{Name: "requests/s", Slot: 1, Values: tl.rate("ops.total")},
			{Name: "errors/s", Slot: 2, Values: tl.rate("ops.failed")},
		}})})
	if all != nil {
		ss := seriesOf(steps)
		overall := tl.overall(ss)
		// With one step, "all requests" is that step: draw its objectives.
		var refs []refLine
		if len(steps) == 1 {
			for _, l := range limits {
				if l.key == steps[0].key && l.pct >= 0 {
					refs = append(refs, refLine{Y: l.ms, Label: l.label, From: l.from, To: l.to})
				}
			}
		}
		out = append(out, chartCard{ID: "latency", Title: "Latency, all requests",
			Desc: "Percentiles of every request in each interval; the shaded band spans p50 to p99.",
			SVG: cs.time(timeSpec{ID: "latency-svg", Label: "Latency percentiles over time", Size: sizeFull, Kind: yMs, Band: &[2]int{0, 3}, ClipSeries: 4, Limits: refs, Series: []tseries{
				{Name: "p50", Slot: 1, Values: tl.pct(overall, 50)},
				{Name: "p90", Slot: 3, Values: tl.pct(overall, 90)},
				{Name: "p95", Slot: 2, Values: tl.pct(overall, 95)},
				{Name: "p99", Slot: 7, Values: tl.pct(overall, 99)},
				{Name: "max", Slot: 0, Thin: true, Values: tl.pct(overall, 100)},
			}})})
	}
	if classes := tl.keys("ops.failed."); len(classes) > 0 {
		out = append(out, chartCard{ID: "errors", Title: "Errors by class",
			Desc: "Failed requests per second, stacked by error class.",
			SVG:  cs.time(timeSpec{ID: "errors-svg", Label: "Errors by class over time", Size: sizeFull, Kind: yRate, Stacked: true, Series: stackSeries(tl, "ops.failed.", classes)})})
	}
	if card, ok := statusChart(tl, cs); ok {
		out = append(out, card)
	}
	if done, failed := tl.journeyRates(); done != nil {
		out = append(out, chartCard{ID: "journeys", Title: "Journeys",
			Desc: "Journeys finished per second, by outcome.",
			SVG: cs.time(timeSpec{ID: "journeys-svg", Label: "Journeys over time", Size: sizeFull, Kind: yRate, Stacked: true, Series: []tseries{
				{Name: "completed", Slot: 1, Values: done},
				{Name: "failed", Slot: 2, Values: failed},
			}})})
	} else if ev.Counters["vu_iterations"] > 0 {
		out = append(out, chartCard{ID: "journeys", Title: "Closed-loop iterations",
			Desc: "Journeys started per second by closed-loop virtual users.",
			SVG:  cs.time(timeSpec{ID: "journeys-svg", Label: "Iterations over time", Size: sizeFull, Kind: yRate, Series: []tseries{{Name: "iterations/s", Slot: 1, Values: tl.rate("vu_iterations")}}})})
	}
	if ev.Counters["bytes.sent"]+ev.Counters["bytes.received"] > 0 {
		out = append(out, chartCard{ID: "bytes", Title: "Data transfer",
			Desc: "Bytes per second sent to and received from the target.",
			SVG: cs.time(timeSpec{ID: "bytes-svg", Label: "Bytes per second over time", Size: sizeFull, Kind: yBytes, Series: []tseries{
				{Name: "received", Slot: 1, Values: tl.rate("bytes.received")},
				{Name: "sent", Slot: 2, Values: tl.rate("bytes.sent")},
			}})})
	}
	return out
}

// statusChart stacks responses per second by status code: only the error
// codes (400 and above, or not a number) when there are any, otherwise all.
func statusChart(tl *timeline, cs *chartSet) (chartCard, bool) {
	codes := tl.keys("ops.status.")
	var bad []string
	for _, code := range codes {
		if n, err := strconv.Atoi(code); err != nil || n >= 400 || n < 100 {
			bad = append(bad, code)
		}
	}
	switch {
	case len(bad) > 0:
		return chartCard{ID: "status", Title: "Error responses by status",
			Desc: "Responses per second with a status of 400 or above, stacked by code.",
			SVG:  cs.time(timeSpec{ID: "status-svg", Label: "Error status codes over time", Size: sizeFull, Kind: yRate, Stacked: true, Series: stackSeries(tl, "ops.status.", bad)})}, true
	case len(codes) > 0:
		return chartCard{ID: "status", Title: "Responses by status",
			Desc: "Responses per second, stacked by status code. No error statuses were returned.",
			SVG:  cs.time(timeSpec{ID: "status-svg", Label: "Status codes over time", Size: sizeFull, Kind: yRate, Stacked: true, Series: stackSeries(tl, "ops.status.", codes)})}, true
	}
	return chartCard{}, false
}

// journeyRates sums journeys.<scenario>.completed and .failed per second;
// nil when the evidence has no per-scenario journey counters.
func (tl *timeline) journeyRates() (done, failed []float64) {
	has := false
	for _, b := range tl.buckets {
		for k := range b.counters {
			if strings.HasPrefix(k, "journeys.") {
				has = true
				break
			}
		}
	}
	if !has {
		return nil, nil
	}
	done = tl.sumRate(func(k string) bool { return strings.HasPrefix(k, "journeys.") && strings.HasSuffix(k, ".completed") })
	failed = tl.sumRate(func(k string) bool { return strings.HasPrefix(k, "journeys.") && strings.HasSuffix(k, ".failed") })
	return done, failed
}

// stackSeries is one series per key, at most seven, then "other".
func stackSeries(tl *timeline, prefix string, keys []string) []tseries {
	var out []tseries
	for i, k := range keys {
		if i == 7 && len(keys) > 8 {
			rest := map[string]bool{}
			for _, r := range keys[7:] {
				rest[prefix+r] = true
			}
			out = append(out, tseries{Name: "other", Slot: 8, Values: tl.sumRate(func(k string) bool { return rest[k] })})
			break
		}
		out = append(out, tseries{Name: k, Slot: i + 1, Values: tl.rate(prefix + k)})
	}
	return out
}

// loadStack is "load vs response": concurrency, throughput and latency on
// three aligned rows of one time axis (never two scales on one plot).
func loadStack(ev *Evidence, tl *timeline, cs *chartSet, steps []stepStat) ([]chartCard, string) {
	if tl.len() < 2 {
		return nil, ""
	}
	var conc []tseries
	if tl.hasGauge("in_flight") {
		conc = append(conc, tseries{Name: "in flight", Slot: 1, Values: tl.gauge("in_flight")})
	}
	if tl.hasGauge("vus") {
		conc = append(conc, tseries{Name: "VUs", Slot: 2, Values: tl.gauge("vus")})
	}
	var scen []string
	for _, b := range tl.buckets {
		for k := range b.gauges {
			if sc, ok := strings.CutPrefix(k, "active."); ok && !slices.Contains(scen, sc) {
				scen = append(scen, sc)
			}
		}
	}
	if len(scen) > 1 {
		for i, sc := range slices.Sorted(slices.Values(scen)) {
			if i >= 5 {
				break
			}
			conc = append(conc, tseries{Name: "active " + sc, Slot: 3 + i, Values: tl.gauge("active." + sc)})
		}
	}
	if len(conc) == 0 {
		return nil, "Concurrency (in-flight journeys and VUs) is not in this evidence; engines from this version record it."
	}
	ss := seriesOf(steps)
	overall := tl.overall(ss)
	rows := []struct {
		id, title string
		kind      yKind
		series    []tseries
	}{
		{"conc", "Concurrency", yCount, conc},
		{"conc-rps", "Throughput (requests/s)", yRate, []tseries{{Name: "requests/s", Slot: 1, Values: tl.rate("ops.total")}}},
	}
	if len(steps) > 0 {
		rows = append(rows, struct {
			id, title string
			kind      yKind
			series    []tseries
		}{"conc-lat", "Latency p95, all requests", yMs, []tseries{{Name: "p95", Slot: 2, Values: tl.pct(overall, 95)}}})
	}
	var out []chartCard
	for i, r := range rows {
		last := i == len(rows)-1
		size := sizeWide
		if last {
			size = sizeWideAxis
		}
		out = append(out, chartCard{ID: r.id, Title: r.title, SVG: cs.time(timeSpec{ID: r.id + "-svg", Label: r.title + " over time", Size: size, Kind: r.kind, Series: r.series, HideX: !last})})
	}
	return out, ""
}

// stepCharts are per-step p95 and p99 small multiples, on one y scale so
// steps compare at a glance, with the step's latency objectives dashed.
func stepCharts(tl *timeline, cs *chartSet, steps []stepStat, limits []objectiveLimit) ([]chartCard, []legendItem) {
	if tl.len() < 2 || len(steps) < 1 {
		return nil, nil
	}
	type ser struct{ p95, p99 []float64 }
	data := make([]ser, len(steps))
	top := 0.0
	for i, s := range steps {
		h := tl.histKey(s.key)
		data[i] = ser{tl.pct(h, 95), tl.pct(h, 99)}
		top = math.Max(top, math.Max(peak(data[i].p95), peak(data[i].p99)))
	}
	var out []chartCard
	for i, s := range steps {
		var refs []refLine
		for _, l := range limits {
			if l.key == s.key && l.pct >= 0 {
				refs = append(refs, refLine{Y: l.ms, Label: l.label, From: l.from, To: l.to})
			}
		}
		id := "step-" + strconv.Itoa(i)
		svg := cs.time(timeSpec{ID: id + "-svg", Label: s.label() + " latency over time", Size: sizeSmall, Kind: yMs, NoLegend: true, Limits: refs, Series: []tseries{
			{Name: "p95", Slot: 2, Values: data[i].p95},
			{Name: "p99", Slot: 7, Values: data[i].p99},
		}, YMax: top})
		out = append(out, chartCard{ID: id, Title: s.label(), SVG: svg, Desc: "p95 " + pctl(s.h, 95) + " · p99 " + pctl(s.h, 99)})
	}
	return out, []legendItem{{"p95", "s2"}, {"p99", "s7"}}
}

func distPanels(all *hdr.Histogram, steps []stepStat, limits []objectiveLimit) []distPanel {
	panel := func(id, name string, h *hdr.Histogram, marks []specMark, slot int) distPanel {
		spec := []spectrumSeries{{Name: name, Slot: slot, Points: spectrumPoints(h, 160), Max: float64(h.Max()) / 1e6}}
		p := distPanel{ID: id, Name: name,
			Spectrum: spectrumChart(id+"-spectrum", name+": latency by percentile", spec, marks),
			Histo:    histogramChart(id+"-hist", name+": latency histogram", latencyBins(h, 48), slot),
		}
		p.Stats = []metaItem{
			{Label: "samples", Value: fmtCount(uint64(h.TotalCount()))},
			{Label: "min", Value: fmtMs(float64(h.Min()))},
			{Label: "mean", Value: fmtMs(h.Mean())},
			{Label: "stdev", Value: fmtMs(h.StdDev())},
			{Label: "p50", Value: pctl(h, 50)},
			{Label: "p90", Value: pctl(h, 90)},
			{Label: "p99", Value: pctl(h, 99)},
			{Label: "p99.9", Value: pctl(h, 99.9)},
			{Label: "p99.99", Value: pctl(h, 99.99)},
			{Label: "max", Value: fmtMs(float64(h.Max()))},
		}
		return p
	}
	// The first panel compares every step's spectrum (up to eight).
	cmp := []spectrumSeries{}
	for i, s := range steps {
		if s.h == nil || i >= 8 {
			continue
		}
		cmp = append(cmp, spectrumSeries{Name: s.label(), Slot: i + 1, Points: spectrumPoints(s.h, 120), Max: float64(s.h.Max()) / 1e6})
	}
	var out []distPanel
	if all != nil {
		first := panel("dist-all", "All requests", all, nil, 1)
		first.Selected = true
		if len(cmp) > 1 {
			first.Spectrum = spectrumChart("dist-all-spectrum", "Latency by percentile, every step", append([]spectrumSeries{{Name: "all requests", Slot: 0, Points: spectrumPoints(all, 160), Max: float64(all.Max()) / 1e6}}, cmp...), nil)
		}
		out = append(out, first)
	}
	for i, s := range steps {
		if s.h == nil {
			continue
		}
		var marks []specMark
		for _, l := range limits {
			if l.key == s.key && l.pct > 0 && l.pct < 100 {
				marks = append(marks, specMark{P: l.pct, Ms: l.ms, Label: l.label})
			}
		}
		slot := i + 1
		if i >= 8 {
			slot = 1
		}
		out = append(out, panel("dist-"+strconv.Itoa(i), s.label(), s.h, marks, slot))
	}
	if len(out) > 0 {
		out[0].Selected = true
	}
	if len(out) == 1 {
		out[0].NoSelect = true
	}
	return out
}

func scenarioTable(ev *Evidence, tl *timeline, scen []scenarioStat) table {
	t := table{ID: "scenarios", Cols: []col{
		{Label: "Scenario", Left: true}, {Label: "Journeys", Title: "completed + failed + interrupted"}, {Label: "Completed"}, {Label: "Failed"},
		{Label: "Cut off", Title: "interrupted at the hard end"}, {Label: "Failure %"}, {Label: "Rate"}, {Label: "Duration p50"}, {Label: "p90"}, {Label: "p95"}, {Label: "p99"}, {Label: "Max"},
		{Label: "Requests"}, {Label: "Req errors"},
	}}
	// Data volume per scenario, when the adapters report it.
	bytes := scenarioBytes(ev.Counters)
	if len(bytes) > 0 {
		t.Cols = append(t.Cols, col{Label: "Data", Title: "bytes received from (in) and sent to (out) the target; sorts by the total"})
	}
	t.Cols = append(t.Cols, col{Label: "Trend", Title: "journeys finished per second", NoSort: true})
	secs := ev.RateWindow().Seconds()
	for _, s := range scen {
		r := row{}
		r.Cells = append(r.Cells, cell{HTML: template.HTML(`<b>` + html.EscapeString(s.Name) + `</b> <span class="sub">` + plural(s.Steps, "step", "steps") + `</span>`), Sort: s.Name, Left: true})
		if s.HaveJourneys {
			fr := math.NaN()
			if s.started() > 0 {
				fr = float64(s.Failed) / float64(s.started())
			}
			r.Cells = append(r.Cells, countCell(s.started(), ""), countCell(s.Completed, ""), countCell(s.Failed, errClass(s.Failed, 1)),
				countCell(s.Interrupted, ""), numCell(pctOrDash(s.Failed, s.started()), fr, errClass(s.Failed, 1)),
				numCell(rateOrDash(float64(s.Completed+s.Failed), secs), float64(s.Completed+s.Failed)/math.Max(secs, 1e-9), ""))
		} else {
			for range 6 {
				r.Cells = append(r.Cells, cell{Text: "—"})
			}
		}
		r.Cells = append(r.Cells, msCell(s.Duration, 50), msCell(s.Duration, 90), msCell(s.Duration, 95), msCell(s.Duration, 99), msCell(s.Duration, 100),
			countCell(s.Requests, ""), countCell(s.Errors, errClass(s.Errors, 1)))
		if len(bytes) > 0 {
			if b, ok := bytes[s.Name]; ok {
				in, out := html.EscapeString(fmtBytes(float64(b[1]))), html.EscapeString(fmtBytes(float64(b[0])))
				r.Cells = append(r.Cells, cell{HTML: template.HTML(in + ` <span class="sub">in</span><br>` + out + ` <span class="sub">out</span>`), Sort: strconv.FormatUint(b[0]+b[1], 10)})
			} else {
				r.Cells = append(r.Cells, cell{Text: "—"})
			}
		}
		jr := tl.sumRate(func(k string) bool {
			return k == "journeys."+s.Name+".completed" || k == "journeys."+s.Name+".failed"
		})
		r.Cells = append(r.Cells, cell{HTML: sparkline(jr, s.Name+" journeys per second")})
		t.Rows = append(t.Rows, r)
	}
	return t
}

func stepTable(ev *Evidence, tl *timeline, steps []stepStat, apdexT time.Duration) table {
	t := table{ID: "steps", Filter: true, Cols: []col{
		{Label: "Step", Left: true}, {Label: "Requests"}, {Label: "Rate"}, {Label: "Errors"}, {Label: "Error %"},
		{Label: "Min"}, {Label: "Mean"}, {Label: "p50"}, {Label: "p90"}, {Label: "p95"}, {Label: "p99"}, {Label: "p99.9"}, {Label: "Max"},
		{Label: "p95 ok", Title: "p95 of successful requests only; the columns before it time every request, failures included"},
		{Label: "p99 ok", Title: "p99 of successful requests only"},
		{Label: "APDEX", Title: "satisfied ≤ T, tolerating ≤ 4T; failures count as frustrated"}, {Label: "p95 trend", NoSort: true},
	}}
	secs := ev.RateWindow().Seconds()
	for _, s := range steps {
		name := `<span class="sub">` + html.EscapeString(s.scenario) + ` /</span> <b class="mono">` + html.EscapeString(s.step) + `</b>`
		if s.measure != "latency_nano" {
			name += ` <span class="sub">(` + html.EscapeString(strings.TrimSuffix(s.measure, "_nano")) + `)</span>`
		}
		if s.count == 0 && s.h == nil {
			// A step of the plan that never ran.
			name += ` <span class="sub">· no requests</span>`
		}
		ep := math.NaN()
		if s.count > 0 {
			ep = float64(s.errs) / float64(s.count)
		}
		r := row{Cells: []cell{
			{HTML: template.HTML(name), Sort: s.label(), Left: true},
			countCell(s.count, ""),
			numCell(rateOrDash(float64(s.count), secs), float64(s.count)/math.Max(secs, 1e-9), ""),
			countCell(s.errs, errClass(s.errs, s.count)),
			numCell(pctOrDash(s.errs, s.count), ep, errClass(s.errs, s.count)),
			msCell(s.h, -1), meanCell(s.h), msCell(s.h, 50), msCell(s.h, 90), msCell(s.h, 95), msCell(s.h, 99), msCell(s.h, 99.9), msCell(s.h, 100),
		}}
		r.Cells[9].Class, r.Cells[10].Class = "em", "em"
		r.Cells = append(r.Cells, okCell(s, 95), okCell(s, 99))
		if s.h != nil {
			score := apdex(s.h, s.ok, apdexT, s.errs, s.count)
			word, cl := apdexWord(score)
			r.Cells = append(r.Cells, cell{HTML: template.HTML(`<span class="apdex ` + cl + `" title="` + word + `">` + strconv.FormatFloat(score, 'f', 2, 64) + `</span>`), Sort: strconv.FormatFloat(score, 'f', 4, 64)})
		} else {
			r.Cells = append(r.Cells, cell{Text: "—"})
		}
		r.Cells = append(r.Cells, cell{HTML: sparkline(tl.pct(tl.histKey(s.key), 95), s.label()+" p95")})
		t.Rows = append(t.Rows, r)
	}
	return t
}

// okCell is a percentile of the step's successful requests (the ok:
// series), "none" in red when the step ran and none succeeded, and "—"
// when the evidence has no success-only series (older bundles, measures
// other than latency).
func okCell(s stepStat, p float64) cell {
	if s.ok != nil && s.ok.TotalCount() > 0 {
		return msCell(s.ok, p)
	}
	if s.count > 0 && s.errs >= s.count {
		return cell{Text: "none", Class: "bad", Sort: "-1"}
	}
	return cell{Text: "—"}
}

// barRows turns counts into rows with bars scaled to the largest.
func barRows(names []string, counts map[string]uint64, of uint64, class func(string) string) []barRow {
	var most uint64
	for _, n := range names {
		most = max(most, counts[n])
	}
	out := make([]barRow, 0, len(names))
	for _, n := range names {
		v := counts[n]
		r := barRow{Name: n, Count: fmtCount(v), Share: pctOrDash(v, of), Class: class(n)}
		if most > 0 {
			r.Bar = math.Round(1000*float64(v)/float64(most)) / 10
		}
		out = append(out, r)
	}
	return out
}

func prefixed(c map[string]uint64, prefix string) map[string]uint64 {
	out := map[string]uint64{}
	for k, v := range c {
		if n, ok := strings.CutPrefix(k, prefix); ok && n != "" && !strings.Contains(n, ".") {
			out[n] = v
		}
	}
	return out
}

func errorSections(v *view, ev *Evidence, steps []stepStat) {
	c := ev.Counters
	total, failed := c["ops.total"], c["ops.failed"]
	classes := prefixed(c, "ops.failed.")
	v.ErrorClasses = barRows(sortedByCount(classes), classes, failed, func(string) string { return "bad" })
	codes := prefixed(c, "ops.status.")
	v.StatusCodes = barRows(sortedByCount(codes), codes, total, func(code string) string {
		if n, err := strconv.Atoi(code); err == nil && n >= 400 {
			return "bad"
		}
		return "ok"
	})
	// One series per step, so a step with a second measure is not listed
	// (and counted) twice.
	steps = countedSteps(steps)
	byStep := map[string]uint64{}
	var stepErrs uint64
	for _, s := range steps {
		if s.errs > 0 {
			byStep[s.label()] = s.errs
			stepErrs += s.errs
		}
	}
	rows := barRows(sortedByCount(byStep), byStep, stepErrs, func(string) string { return "bad" })
	for i := range rows {
		for _, s := range steps {
			if s.label() == rows[i].Name {
				rows[i].Detail = pctOrDash(s.errs, s.count) + " failed"
			}
		}
	}
	v.ErrorsByStep = rows
	v.Failures = failureRows(reasons.Failures(c))
	v.Checks, v.ChecksSummary = checkRows(c)
}

// failureRows are journey failures by reason at a step, or by reason alone
// when no failure names a step.
func failureRows(fs []reasons.Failure) []barRow {
	var jf, most uint64
	for _, f := range fs {
		if f.Step == "" {
			jf += f.Count
		} else {
			most = max(most, f.Count)
		}
	}
	var out []barRow
	for _, f := range fs {
		if f.Step == "" {
			continue
		}
		r := barRow{Name: f.Reason, Detail: f.Step, Count: fmtCount(f.Count), Share: pctOrDash(f.Count, jf), Class: "bad"}
		if most > 0 {
			r.Bar = math.Round(1000*float64(f.Count)/float64(most)) / 10
		}
		out = append(out, r)
	}
	if len(out) == 0 {
		for _, f := range fs {
			out = append(out, barRow{Name: f.Reason, Count: fmtCount(f.Count), Share: pctOrDash(f.Count, jf), Class: "bad", Bar: 100 * float64(f.Count) / float64(max(fs[0].Count, 1))})
		}
	}
	return out
}

// checkRows are the per-check pass bars and the all-checks summary line.
func checkRows(c map[string]uint64) (rows []barRow, summary string) {
	all, each := checkStats(c)
	for _, ch := range each {
		r := barRow{Name: ch.Name, Count: fmtCount(ch.Pass) + " / " + fmtCount(ch.Total), Share: pctOrDash(ch.Pass, ch.Total), Detail: fmtCount(ch.failed()) + " failed"}
		if ch.Total > 0 {
			r.Bar = math.Round(1000*float64(ch.Pass)/float64(ch.Total)) / 10
		}
		if ch.failed() > 0 {
			// Green for the passed share on a red track for the failed.
			r.Class = "split"
		} else {
			r.Class = "ok"
		}
		rows = append(rows, r)
	}
	if all.Total > 0 {
		summary = fmtCount(all.Pass) + " of " + fmtCount(all.Total) + " checks passed (" + pctOrDash(all.Pass, all.Total) + ")."
	}
	return rows, summary
}

// correctness is the coordinated-omission and generator-health panel.
type correctness struct {
	Trust, TrustTitle string
	TrustText         []string
	Open, Closed      bool
	Arrivals          []barRow
	Lag, Queue        []metaItem
	LagMeter          *meter
	Causes            []barRow
	Charts            []chartCard
}

type meter struct {
	Pct          float64
	Class, Label string
}

func correctnessView(ev *Evidence, tl *timeline, cs *chartSet) correctness {
	c := ev.Counters
	var k correctness
	k.Open = c["scheduled"] > 0
	k.Closed = c["vu_iterations"] > 0
	k.Trust, k.TrustTitle, k.TrustText = trustVerdict(ev.Report.Validity)
	k.Arrivals = arrivalRows(c)
	k.Lag, k.LagMeter = lagStats(ev)
	if h := ev.Histograms[queueWait]; h != nil && h.TotalCount() > 0 {
		k.Queue = []metaItem{{Label: "p50", Value: pctl(h, 50)}, {Label: "p99", Value: pctl(h, 99)}, {Label: "max", Value: fmtMs(float64(h.Max()))}}
	}
	causes := prefixed(c, "missed_arrival.")
	k.Causes = barRows(sortedByCount(causes), causes, c["missed"], func(string) string { return "bad" })
	k.Charts = generatorCharts(ev, tl, cs)
	return k
}

// trustVerdict says whether the generator kept its own promises, from the
// validity gates.
func trustVerdict(validity []evidencev0.ValidityRecord) (trust, title string, text []string) {
	var failedSignals []string
	for i := range validity {
		r := &validity[i]
		if !r.GetPassed() {
			failedSignals = append(failedSignals, signalLabel(r.GetSignal()))
		}
	}
	switch {
	case len(validity) == 0:
		return "unknown", "Not verified", []string{"This evidence records no validity gates, so the generator's own health was not checked."}
	case len(failedSignals) > 0:
		return "no", "Not trustworthy", []string{"The generator missed its own promises (" + strings.Join(failedSignals, ", ") + "). Latency and throughput may describe the load generator rather than the target; fix the generator side (more workers, lower rate, higher in-flight ceiling) and run again."}
	default:
		return "yes", "Trustworthy", []string{"Every validity gate passed: arrivals left on schedule and none were silently skipped, so the latency figures describe the target."}
	}
}

// arrivalRows account for every scheduled arrival, as shares of scheduled.
func arrivalRows(c map[string]uint64) []barRow {
	var out []barRow
	sched := c["scheduled"]
	add := func(key, label string, bad bool) {
		v, ok := c[key]
		if !ok {
			return
		}
		cl := ""
		if bad && v > 0 {
			cl = "bad"
		}
		r := barRow{Name: label, Count: fmtCount(v), Class: cl, Plain: true}
		if sched > 0 {
			r.Share = pctOrDash(v, sched)
			r.Bar = math.Min(100, math.Round(1000*float64(v)/float64(sched))/10)
		}
		out = append(out, r)
	}
	add("scheduled", "Arrivals scheduled", false)
	add("dispatched", "Arrivals dispatched", false)
	add("missed", "Arrivals missed (sent late or never)", true)
	add("dropped", "Arrivals dropped (queue full)", true)
	add("in_flight_ceiling_hit", "Refused at the in-flight ceiling", true)
	add("arrivals.truncated", "Never scheduled (arrival cap)", true)
	add("paused", "Skipped while paused", false)
	if v := c["vu_iterations"]; v > 0 {
		out = append(out, barRow{Name: "Closed-loop iterations", Count: fmtCount(v), Plain: true})
	}
	if v := c["vu_iterations_planned"]; v > 0 {
		out = append(out, barRow{Name: "Iterations planned (capped users)", Count: fmtCount(v), Plain: true})
	}
	// Designed after the end, so never scheduled: not a share of
	// scheduled arrivals.
	if v := c["arrivals.beyond_end"]; v > 0 {
		out = append(out, barRow{Name: "Cut by the run's end (profile)", Count: fmtCount(v), Class: "bad", Plain: true})
	}
	// Not a share of scheduled arrivals: users schedule none.
	if v := c["vu_iterations_not_run"]; v > 0 {
		out = append(out, barRow{Name: "Iterations never started (capped)", Count: fmtCount(v), Class: "bad", Plain: true})
	}
	return out
}

// lagStats are the scheduler-lag percentiles and, when a p99 lag gate is
// declared, a meter of p99 against it.
func lagStats(ev *Evidence) ([]metaItem, *meter) {
	h := ev.Histograms[schedulerLag]
	if h == nil || h.TotalCount() == 0 {
		return nil, nil
	}
	stats := []metaItem{{Label: "p50", Value: pctl(h, 50)}, {Label: "p99", Value: pctl(h, 99)}, {Label: "max", Value: fmtMs(float64(h.Max()))}}
	var m *meter
	for i := range ev.Report.Validity {
		r := &ev.Report.Validity[i]
		if r.GetSignal() == "p99_scheduler_lag" && r.GetLimit() > 0 {
			p99 := float64(h.ValueAtPercentile(99))
			m = &meter{Pct: math.Min(100, 100*p99/r.GetLimit()), Class: "ok"}
			if !r.GetPassed() {
				m.Class = "bad"
			} else if p99 > 0.7*r.GetLimit() {
				m.Class = "warn"
			}
			m.Label = "p99 " + pctl(h, 99) + " of a " + fmtMs(r.GetLimit()) + " gate"
		}
	}
	return stats, m
}

// generatorCharts are scheduler lag and queue wait over time, and missed
// and dropped arrivals over time when there were any.
func generatorCharts(ev *Evidence, tl *timeline, cs *chartSet) []chartCard {
	if tl.len() < 2 {
		return nil
	}
	c := ev.Counters
	var out []chartCard
	if ev.Histograms[schedulerLag] != nil || ev.Histograms[queueWait] != nil {
		var ss []tseries
		if ev.Histograms[schedulerLag] != nil {
			ss = append(ss, tseries{Name: "scheduler lag p99", Slot: 1, Values: tl.pct(tl.histKey(schedulerLag), 99)})
		}
		if ev.Histograms[queueWait] != nil {
			ss = append(ss, tseries{Name: "queue wait p99", Slot: 2, Values: tl.pct(tl.histKey(queueWait), 99)})
		}
		var refs []refLine
		for i := range ev.Report.Validity {
			r := &ev.Report.Validity[i]
			if r.GetSignal() == "p99_scheduler_lag" && r.GetLimit() > 0 {
				refs = append(refs, refLine{Y: r.GetLimit() / 1e6, Label: "lag gate " + fmtMs(r.GetLimit())})
			}
			if r.GetSignal() == "p99_queue_wait" && r.GetLimit() > 0 && ev.Histograms[queueWait] != nil && (len(refs) == 0 || refs[0].Y != r.GetLimit()/1e6) {
				refs = append(refs, refLine{Y: r.GetLimit() / 1e6, Label: "queue wait gate " + fmtMs(r.GetLimit())})
			}
		}
		out = append(out, chartCard{ID: "lag", Title: "Scheduler lag and queue wait",
			Desc: "How late arrivals left the scheduler, and how long they queued for an executor (p99 per interval).",
			SVG:  cs.time(timeSpec{ID: "lag-svg", Label: "Scheduler lag over time", Size: sizeFull, Kind: yMs, Series: ss, Limits: refs})})
	}
	if c["missed"]+c["dropped"] > 0 {
		out = append(out, chartCard{ID: "missed", Title: "Missed and dropped arrivals",
			Desc: "Arrivals per second the generator could not send on time.",
			SVG: cs.time(timeSpec{ID: "missed-svg", Label: "Missed arrivals over time", Size: sizeFull, Kind: yRate, Series: []tseries{
				{Name: "missed/s", Slot: 1, Values: tl.rate("missed")},
				{Name: "dropped/s", Slot: 2, Values: tl.rate("dropped")},
			}})})
	}
	return out
}

func workerSlot(i int) string {
	if i < 8 {
		return slotClass(i + 1)
	}
	return "s0"
}

func workerTable(ev *Evidence) (table, []segment) {
	t := table{ID: "workers", Cols: []col{
		{Label: "Worker", Left: true}, {Label: "State", Left: true}, {Label: "Requests"}, {Label: "Share of load", Left: true},
		{Label: "Errors"}, {Label: "Error %"}, {Label: "p99"}, {Label: "Clock offset", Title: "controller clock minus worker clock"}, {Label: "Clock RTT"},
	}}
	var total uint64
	for _, w := range ev.Workers {
		if w.HasStats && w.Uploaded {
			total += w.Requests
		}
	}
	var segs []segment
	for i, w := range ev.Workers {
		state, stCl := "merged", "ok"
		switch {
		case w.Evicted:
			state, stCl = "failed over", "bad"
		case !w.Uploaded:
			state, stCl = "no evidence", "bad"
		}
		key := `<span class="key sq ` + workerSlot(i) + `"></span> `
		r := row{Cells: []cell{
			{HTML: template.HTML(key + `<span class="mono">` + html.EscapeString(w.ID) + `</span>`), Sort: w.ID, Left: true},
			{HTML: template.HTML(`<span class="state ` + stCl + `">` + state + `</span>`), Sort: state, Left: true},
		}}
		if w.HasStats && w.Uploaded {
			share := 0.0
			if total > 0 {
				share = float64(w.Requests) / float64(total)
			}
			ep := math.NaN()
			if w.Requests > 0 {
				ep = float64(w.Errors) / float64(w.Requests)
			}
			r.Cells = append(r.Cells, countCell(w.Requests, ""),
				cell{HTML: template.HTML(fmt.Sprintf(`<span class="meter"><span class="fill %s" style="width:%.1f%%"></span></span> %s`, workerSlot(i), share*100, fmtPct(share))), Sort: strconv.FormatFloat(share, 'f', 6, 64), Left: true},
				countCell(w.Errors, errClass(w.Errors, w.Requests)), numCell(pctOrDash(w.Errors, w.Requests), ep, errClass(w.Errors, w.Requests)))
			if w.P99 > 0 {
				r.Cells = append(r.Cells, numCell(fmtMs(float64(w.P99)), float64(w.P99), ""))
			} else {
				r.Cells = append(r.Cells, cell{Text: "—"})
			}
			if total > 0 && w.Requests > 0 {
				segs = append(segs, segment{Name: w.ID, Share: fmtPct(share), Width: share * 100, Class: workerSlot(i), Label: share >= 0.08,
					Tip: w.ID + "\n" + fmtCount(w.Requests) + " requests (" + fmtPct(share) + ")"})
			}
		} else {
			for range 5 {
				r.Cells = append(r.Cells, cell{Text: "—"})
			}
		}
		if w.ClockMeasured {
			r.Cells = append(r.Cells, numCell(signedMs(w.ClockOffset), float64(w.ClockOffset), ""), numCell(fmtMs(float64(w.ClockRTT)), float64(w.ClockRTT), ""))
		} else {
			r.Cells = append(r.Cells, cell{Text: "not measured", Class: "sub"}, cell{Text: "—"})
		}
		t.Rows = append(t.Rows, r)
	}
	return t, segs
}

// workerChart is per-worker throughput over time from the merged
// intervals' worker:<id>:ops.total counters.
func workerChart(ev *Evidence, tl *timeline, cs *chartSet) chartCard {
	if tl.len() < 2 {
		return chartCard{}
	}
	var ss []tseries
	for i, w := range ev.Workers {
		key := "worker:" + w.ID + ":ops.total"
		found := false
		for _, b := range tl.buckets {
			if _, ok := b.counters[key]; ok {
				found = true
				break
			}
		}
		if !found {
			continue
		}
		slot := i + 1
		if i >= 8 {
			slot = 0
		}
		ss = append(ss, tseries{Name: w.ID, Slot: slot, Values: tl.rate(key)})
	}
	if len(ss) == 0 {
		return chartCard{ID: "worker-rps", Title: "Throughput by worker", SVG: emptyChart("This fleet's merged intervals have no per-worker series; controllers from this version record them.")}
	}
	return chartCard{ID: "worker-rps", Title: "Throughput by worker", Desc: "Requests per second sent by each worker. Lines should run together; a gap or a drop is a worker that stalled or failed over.",
		SVG: cs.time(timeSpec{ID: "worker-rps-svg", Label: "Requests per second by worker", Size: sizeFull, Kind: yRate, Series: ss})}
}
