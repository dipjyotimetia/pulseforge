package report

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
)

// TextOptions tunes the terminal summary.
type TextOptions struct {
	// Color adds ANSI colors (pass on a terminal only).
	Color bool
	// ApdexT is the APDEX threshold; zero selects DefaultApdexT.
	ApdexT time.Duration
	// MaxSteps caps the latency table; zero shows up to 25 steps.
	MaxSteps int
}

// WriteTextDir prints the end-of-run summary of the evidence in dir.
func WriteTextDir(dir string, w io.Writer, opts TextOptions) error {
	ev, err := Load(dir)
	if err != nil {
		return err
	}
	return WriteText(ev, w, opts)
}

// WriteText prints the end-of-run summary: the verdict and its reasons,
// thresholds and validity with ✓/✗, traffic, latency per step, journeys
// per scenario, failures, checks and generator health, grouped and
// aligned.
func WriteText(ev *Evidence, w io.Writer, opts TextOptions) error {
	if opts.ApdexT <= 0 {
		opts.ApdexT = DefaultApdexT
	}
	if opts.MaxSteps <= 0 {
		opts.MaxSteps = 25
	}
	p := &printer{w: w, color: opts.Color}
	steps := stepStats(ev, stepKeys(ev))
	scen := scenarioStats(ev, steps)
	tl := newTimeline(ev, 0)
	all := mergeSteps(ev.Histograms, seriesOf(steps))
	c := ev.Counters

	// Header.
	name := ev.RunID
	if ev.Plan != nil && ev.Plan.GetHeader().GetName() != "" && ev.Plan.GetHeader().GetName() != ev.RunID {
		name = ev.Plan.GetHeader().GetName() + " · " + ev.RunID
	}
	workers := "1 process"
	if ev.Fleet {
		workers = plural(len(ev.Workers), "worker", "workers")
	}
	p.line("")
	dur := fmtDur(ev.RateWindow())
	if ev.Drain >= 100*time.Millisecond {
		dur += " + " + fmtDur(ev.Drain) + " drain"
	}
	p.line("  " + p.bold("Typhon") + p.dim(" · "+name+" · "+dur+" · "+workers))
	p.line("")

	// Verdict and reasons.
	rs := reasons.Compute(reasonInput(ev))
	status, banner, headline := verdictWords(reportExit{ev.Report.ExitCode, ev.Report.Invalid, ev.Report.ObjectiveFail}, rs)
	mark, paint := "✓", p.green
	switch status {
	case "invalid":
		mark, paint = "⚠", p.yellow
	case "fail", "error":
		mark, paint = "✗", p.red
	}
	p.line("  " + paint(p.bold(mark+" "+banner)) + "  " + headline + p.dim(" (exit "+strconv.Itoa(ev.Report.ExitCode)+")"))
	for _, r := range rs {
		m, col := "✗", p.red
		switch r.Severity {
		case reasons.Invalid:
			m, col = "⚠", p.yellow
		case reasons.Warn:
			m, col = "!", p.dim
		}
		p.line("      " + col(m) + " " + r.Message)
	}

	// Thresholds.
	if obj := objectiveRows(ev); len(obj) > 0 {
		p.section("THRESHOLDS")
		var rows [][]string
		for _, o := range obj {
			rows = append(rows, []string{p.check(o.Passed), o.Name, o.Detail, o.Observed, o.Limit})
		}
		p.table(rows, []bool{false, false, false, true, false}, 4)
	}
	if slos := sloRows(ev); len(slos) > 0 {
		met := 0
		var rows [][]string
		for _, r := range slos {
			if r.Met {
				met++
			}
			mark := p.check(r.Met)
			if r.Unjudged {
				mark = p.dim("–")
			}
			rows = append(rows, []string{mark, r.Name, r.Kind, r.Attained, r.Objective, r.Budget, r.Burn, r.Alerts})
		}
		p.section("SLOs  " + p.dim(strconv.Itoa(met)+" of "+strconv.Itoa(len(slos))+" met · budget left · burn rate"))
		p.table(rows, []bool{false, false, false, true, false, true, true, false}, 4)
		for _, r := range slos {
			if r.Exhausted != "" {
				p.line("      " + p.dim(r.Name+": "+r.Exhausted))
			}
		}
	}
	if val := validityRows(ev); len(val) > 0 {
		passed := 0
		var rows [][]string
		for _, v := range val {
			if v.Passed {
				passed++
			}
			rows = append(rows, []string{p.check(v.Passed), v.Name, v.Observed, v.Limit})
		}
		p.section("VALIDITY  " + p.dim(strconv.Itoa(passed)+" of "+strconv.Itoa(len(val))+" passed"))
		p.table(rows, []bool{false, false, true, false}, 4)
	}

	// Traffic.
	p.section("TRAFFIC")
	total, failed := c["ops.total"], c["ops.failed"]
	secs := ev.RateWindow().Seconds()
	var kv [][]string
	req := []string{"requests", fmtCount(total), rateOrDash(float64(total), secs) + " mean"}
	if pk := peak(tl.rate("ops.total")); !math.IsNaN(pk) {
		req = append(req, fmtRate(pk)+" peak")
	}
	kv = append(kv, req)
	errLine := []string{"errors", fmtCount(failed), pctOrDash(failed, total)}
	if cl := sortedByCount(prefixed(c, "ops.failed.")); len(cl) > 0 {
		var parts []string
		for _, k := range cl {
			parts = append(parts, k+" "+fmtCount(c["ops.failed."+k]))
		}
		errLine = append(errLine, strings.Join(parts, " · "))
	}
	if failed > 0 {
		errLine[1] = p.red(errLine[1])
		errLine[2] = p.red(errLine[2])
	}
	kv = append(kv, errLine)
	if n := c["ops.cut_off"]; n > 0 {
		// Requests in flight when the run ended (no graceful stop, sent
		// late in it, or the run stopped early): not counted above.
		kv = append(kv, []string{"cut off", fmtCount(n), "in flight at the end, not counted as requests"})
	}
	if codes := sortedByCount(prefixed(c, "ops.status.")); len(codes) > 0 {
		var parts []string
		for _, k := range codes {
			parts = append(parts, k+" "+fmtCount(c["ops.status."+k]))
		}
		kv = append(kv, []string{"status", strings.Join(parts, " · ")})
	}
	if in, out := c["bytes.received"], c["bytes.sent"]; in+out > 0 {
		rate := "—"
		if secs > 0 {
			rate = fmtBytes(float64(in)/secs) + "/s in"
		}
		kv = append(kv, []string{"data", "received " + fmtBytes(float64(in)), "sent " + fmtBytes(float64(out)), rate})
	}
	// Per scenario, when there is more than one to tell apart.
	if sb := scenarioBytes(c); len(sb) > 1 {
		names := make([]string, 0, len(sb))
		for _, s := range scen {
			if _, ok := sb[s.Name]; ok {
				names = append(names, s.Name)
			}
		}
		for _, n := range names {
			b := sb[n]
			kv = append(kv, []string{"  " + n, "received " + fmtBytes(float64(b[1])), "sent " + fmtBytes(float64(b[0]))})
		}
	}
	if pk := peak(tl.peakGauge("in_flight")); !math.IsNaN(pk) {
		line := []string{"concurrency", "peak in flight " + fmtNum(pk)}
		if v := peak(tl.peakGauge("vus")); !math.IsNaN(v) && v > 0 {
			line = append(line, "peak VUs "+fmtNum(v))
		}
		kv = append(kv, line)
	}
	if all != nil {
		score := apdex(all, okSteps(ev.Histograms, seriesOf(steps)), opts.ApdexT, failed, total)
		word, _ := apdexWord(score)
		kv = append(kv, []string{"apdex", strconv.FormatFloat(score, 'f', 2, 64), word + " (T " + fmtMs(float64(opts.ApdexT)) + ")"})
	}
	p.dotted(kv)

	// Latency.
	if len(steps) > 0 {
		p.section("LATENCY")
		head := []string{"", "requests", "rate", "errors", "p50", "p90", "p95", "p99", "p99.9", "max"}
		rows := [][]string{p.dimAll(head)}
		lat := func(label string, h *hdr.Histogram, n, errs uint64) []string {
			r := []string{label, fmtCount(n), rateOrDash(float64(n), secs), pctOrDash(errs, n)}
			if errs > 0 {
				r[3] = p.red(r[3])
			}
			for _, q := range []float64{50, 90, 95, 99, 99.9} {
				r = append(r, pctl(h, q))
			}
			mx := "—"
			if h != nil && h.TotalCount() > 0 {
				mx = fmtMs(float64(h.Max()))
			}
			return append(r, mx)
		}
		if len(steps) > 1 && all != nil {
			rows = append(rows, lat(p.bold("all requests"), all, total, failed))
		}
		for i, s := range steps {
			if i == opts.MaxSteps {
				rows = append(rows, []string{p.dim(fmt.Sprintf("… %d more steps in the HTML report", len(steps)-i))})
				break
			}
			if s.count == 0 && s.h == nil {
				// A step of the plan that never ran: shown, not left out.
				rows = append(rows, []string{s.label() + p.dim(" · no requests"), "0", "—", "—", "—", "—", "—", "—", "—", "—"})
				continue
			}
			rows = append(rows, lat(s.label(), s.h, s.count, s.errs))
			// A step with errors also shows its successful requests'
			// latency: failures (a refused connection, a timeout) sit in
			// the same series and can pull its percentiles either way.
			if s.errs > 0 && s.count > 0 {
				if s.ok != nil && s.ok.TotalCount() > 0 {
					r := lat(p.dim("  └ succeeded only"), s.ok, uint64(s.ok.TotalCount()), 0)
					r[2] = p.dim(r[2])
					rows = append(rows, r)
				} else {
					rows = append(rows, []string{p.red("  └ succeeded only: none"), "0", "—", "—", "—", "—", "—", "—", "—", "—"})
				}
			}
		}
		p.table(rows, []bool{false, true, true, true, true, true, true, true, true, true}, 4)
	}

	// Request phases, k6-style.
	if pb := phaseBreakdown(ev, steps); len(pb.Run) > 0 {
		p.section("REQUEST PHASES  " + p.dim("over all requests; values under 1 µs show as 0"))
		var rows [][]string
		for _, st := range pb.Run {
			rows = append(rows, []string{st.Phase, "avg " + fmtMs(st.Avg), "min " + fmtMs(float64(st.Min)), "med " + fmtMs(float64(st.Med)),
				"max " + fmtMs(float64(st.Max)), "p90 " + fmtMs(float64(st.P90)), "p95 " + fmtMs(float64(st.P95))})
		}
		p.dotted(rows)
		for _, h := range phaseHints(pb) {
			p.line("      " + p.yellow("!") + " " + h)
		}
	}

	// Journeys.
	var js [][]string
	for _, s := range scen {
		if !s.HaveJourneys && s.Duration == nil {
			continue
		}
		r := []string{s.Name, fmtCount(s.started()), fmtCount(s.Completed), fmtCount(s.Failed), fmtCount(s.Interrupted), pctl(s.Duration, 50), pctl(s.Duration, 95), pctl(s.Duration, 99)}
		if s.Failed > 0 {
			r[3] = p.red(r[3])
		}
		js = append(js, r)
	}
	if len(js) > 0 {
		p.section("JOURNEYS  " + p.dim("duration from intended start to end"))
		rows := append([][]string{p.dimAll([]string{"", "started", "completed", "failed", "cut off", "p50", "p95", "p99"})}, js...)
		p.table(rows, []bool{false, true, true, true, true, true, true, true}, 4)
	}

	// Failures.
	if fs := reasons.Failures(c); len(fs) > 0 {
		p.section("JOURNEY FAILURES")
		var rows [][]string
		for i, f := range fs {
			if f.Step == "" {
				continue
			}
			if i >= 8 {
				break
			}
			rows = append(rows, []string{f.Reason, p.dim("at"), f.Step, p.red(fmtCount(f.Count))})
		}
		if len(rows) == 0 {
			for _, f := range fs {
				rows = append(rows, []string{f.Reason, p.red(fmtCount(f.Count))})
			}
		}
		p.table(rows, nil, 4)
	}

	// Checks.
	if allc, each := checkStats(c); allc.Total > 0 {
		p.section("CHECKS  " + p.dim(pctOrDash(allc.Pass, allc.Total)+" passed ("+fmtCount(allc.Pass)+"/"+fmtCount(allc.Total)+")"))
		var rows [][]string
		for _, ch := range each {
			rows = append(rows, []string{p.check(ch.failed() == 0), ch.Name, pctOrDash(ch.Pass, ch.Total), p.dim(fmtCount(ch.Pass) + "/" + fmtCount(ch.Total))})
		}
		p.table(rows, []bool{false, false, true, true}, 4)
	}

	// Generator.
	var gen [][]string
	if c["scheduled"] > 0 {
		line := []string{"arrivals", fmtCount(c["scheduled"]) + " scheduled", fmtCount(c["dispatched"]) + " dispatched"}
		miss := fmtCount(c["missed"]) + " missed"
		drop := fmtCount(c["dropped"]) + " dropped"
		if c["missed"] > 0 {
			miss = p.red(miss)
		}
		if c["dropped"] > 0 {
			drop = p.red(drop)
		}
		gen = append(gen, append(line, miss, drop))
	}
	// Designed load the run never scheduled: an explicit arrival cap, or a
	// stages: profile that lasts longer than the run.
	if v := c["arrivals.truncated"]; v > 0 {
		gen = append(gen, []string{"not sent", p.red(fmtCount(v) + " cut by the arrival cap")})
	}
	if v := c["arrivals.beyond_end"]; v > 0 {
		gen = append(gen, []string{"profile cut", p.red(fmtCount(v) + " designed after the run's end, never sent")})
	}
	if v := c["vu_iterations"]; v > 0 || c["vu_iterations_planned"] > 0 {
		line := []string{"iterations", fmtCount(v) + " closed-loop"}
		// Capped users: what they ran of their caps. vu_iterations also
		// counts uncapped users, so it is not compared with planned.
		if planned := c["vu_iterations_planned"]; planned > 0 {
			left := min(c["vu_iterations_not_run"], planned)
			line = append(line, "capped users "+fmtCount(planned-left)+" of "+fmtCount(planned)+" planned")
			if left > 0 {
				line = append(line, p.red(fmtCount(left)+" never started"))
			}
		}
		gen = append(gen, line)
	}
	if h := ev.Histograms[schedulerLag]; h != nil && h.TotalCount() > 0 {
		line := []string{"scheduler lag", "p99 " + pctl(h, 99), "max " + fmtMs(float64(h.Max()))}
		for i := range ev.Report.Validity {
			if r := &ev.Report.Validity[i]; r.GetSignal() == "p99_scheduler_lag" {
				line = append(line, "gate "+fmtMs(r.GetLimit())+" "+p.check(r.GetPassed()))
			}
		}
		gen = append(gen, line)
	}
	if h := ev.Histograms[queueWait]; h != nil && h.TotalCount() > 0 {
		line := []string{"queue wait", "p99 " + pctl(h, 99), "max " + fmtMs(float64(h.Max()))}
		for i := range ev.Report.Validity {
			if r := &ev.Report.Validity[i]; r.GetSignal() == "p99_queue_wait" {
				line = append(line, "gate "+fmtMs(r.GetLimit())+" "+p.check(r.GetPassed()))
			}
		}
		gen = append(gen, line)
	}
	if len(gen) > 0 {
		p.section("GENERATOR  " + p.dim("latency counts from each request's intended send time"))
		p.dotted(gen)
	}
	if ev.Fleet && len(ev.Workers) > 0 {
		p.section("WORKERS")
		var tot uint64
		for _, w := range ev.Workers {
			tot += w.Requests
		}
		rows := [][]string{p.dimAll([]string{"", "state", "requests", "share", "errors", "p99"})}
		for _, w := range ev.Workers {
			state := "merged"
			switch {
			case w.Evicted:
				state = p.red("failed over")
			case !w.Uploaded:
				state = p.red("no evidence")
			}
			p99 := "—"
			if w.P99 > 0 {
				p99 = fmtMs(float64(w.P99))
			}
			rows = append(rows, []string{w.ID, state, fmtCount(w.Requests), pctOrDash(w.Requests, tot), fmtCount(w.Errors), p99})
		}
		p.table(rows, []bool{false, false, true, true, true, true}, 4)
	}
	p.line("")
	return p.err
}

// printer writes aligned, optionally colored text.
type printer struct {
	w     io.Writer
	color bool
	err   error
}

func (p *printer) line(s string) {
	if p.err == nil {
		_, p.err = io.WriteString(p.w, s+"\n")
	}
}

func (p *printer) wrap(code, s string) string {
	if !p.color || s == "" {
		return s
	}
	return "\x1b[" + code + "m" + s + "\x1b[0m"
}

func (p *printer) bold(s string) string   { return p.wrap("1", s) }
func (p *printer) dim(s string) string    { return p.wrap("2", s) }
func (p *printer) red(s string) string    { return p.wrap("31", s) }
func (p *printer) green(s string) string  { return p.wrap("32", s) }
func (p *printer) yellow(s string) string { return p.wrap("33", s) }

func (p *printer) dimAll(ss []string) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = p.dim(s)
	}
	return out
}

func (p *printer) check(ok bool) string {
	if ok {
		return p.green("✓")
	}
	return p.red("✗")
}

func (p *printer) section(title string) {
	p.line("")
	p.line("  " + p.bold(title))
}

// visible is the printed width of s, ignoring ANSI sequences.
func visible(s string) int {
	n, esc := 0, false
	for _, r := range s {
		switch {
		case r == '\x1b':
			esc = true
		case esc:
			if r == 'm' {
				esc = false
			}
		default:
			n++
		}
	}
	return n
}

func padTo(s string, w int, right bool) string {
	gap := w - visible(s)
	if gap <= 0 {
		return s
	}
	if right {
		return strings.Repeat(" ", gap) + s
	}
	return s + strings.Repeat(" ", gap)
}

// table prints rows in aligned columns; right marks right-aligned ones.
func (p *printer) table(rows [][]string, right []bool, indent int) {
	widths := map[int]int{}
	for _, r := range rows {
		if len(r) == 1 {
			continue
		}
		for i, c := range r {
			widths[i] = max(widths[i], visible(c))
		}
	}
	for _, r := range rows {
		var b strings.Builder
		b.WriteString(strings.Repeat(" ", indent))
		for i, c := range r {
			if i > 0 {
				b.WriteString("  ")
			}
			ra := i < len(right) && right[i]
			if i == len(r)-1 && !ra {
				b.WriteString(c)
				continue
			}
			b.WriteString(padTo(c, widths[i], ra))
		}
		p.line(strings.TrimRight(b.String(), " "))
	}
}

// dotted prints "label ..... value  value" lines with aligned values.
func (p *printer) dotted(rows [][]string) {
	lw := 0
	for _, r := range rows {
		lw = max(lw, utf8.RuneCountInString(r[0]))
	}
	vw := map[int]int{}
	for _, r := range rows {
		for i, c := range r[1:] {
			if i < len(r)-2 {
				vw[i] = max(vw[i], visible(c))
			}
		}
	}
	for _, r := range rows {
		label := r[0] + " " + p.dim(strings.Repeat(".", lw-utf8.RuneCountInString(r[0])+3))
		var b strings.Builder
		b.WriteString("    " + label + " ")
		for i, c := range r[1:] {
			if i > 0 {
				b.WriteString("   ")
			}
			if i < len(r)-2 {
				b.WriteString(padTo(c, vw[i], false))
			} else {
				b.WriteString(c)
			}
		}
		p.line(strings.TrimRight(b.String(), " "))
	}
}
