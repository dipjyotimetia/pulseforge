package report

import (
	"html/template"
	"strconv"
	"strings"

	"github.com/dipjyotimetia/pulseforge/internal/engine/report/humanize"
	"github.com/dipjyotimetia/pulseforge/internal/engine/slo"
)

// sloRow is one SLO as the text and HTML reports show it.
type sloRow struct {
	Name, Kind, Description string
	// Attained is the SLI; Objective the target.
	Attained, Objective string
	// Budget is the error budget left ("62% left", "overspent 3.1x").
	Budget string
	// BudgetClass is ok, warn or bad, for the HTML budget bar.
	BudgetClass string
	// BudgetLeft is the budget left as a fraction clamped to [0, 1].
	BudgetLeft float64
	// Burn is the burn rate over the whole run.
	Burn string
	// Alerts lists the burn-rate alerts that fired.
	Alerts string
	// AlertList is Alerts one per entry, for the HTML report.
	AlertList []string
	// Exhausted says when the budget ran out, if it did; ExhaustedAt is
	// just the time.
	Exhausted, ExhaustedAt string
	Met                    bool
	Enforced               bool
	// Unjudged is a report-only SLO without data: it neither met nor
	// missed, and the verdict passes it.
	Unjudged bool
	// Series is the burn rate per interval, for a chart.
	Series []slo.BurnPoint
}

// sloResults evaluates the run's SLOs from its objective records.
func sloResults(ev *Evidence) []slo.Result {
	return slo.Evaluate(ev.Report.Objectives, slo.Source{Counters: ev.Counters, Histograms: ev.Histograms}, ev.Intervals)
}

func sloRows(ev *Evidence) []sloRow {
	var out []sloRow
	for _, r := range sloResults(ev) {
		row := sloRow{
			Name:        r.Name,
			Description: r.Description,
			Objective:   "≥ " + slo.FormatObjective(r.Objective),
			Met:         r.Met,
			Enforced:    r.Enforced,
			Series:      r.Burn,
		}
		row.Kind = "SLO"
		if r.Enforced {
			row.Kind = "SLA"
		}
		if r.NoData {
			// An enforced SLO without data fails the run; a report-only
			// one is simply not judged.
			row.Attained, row.Budget, row.Burn, row.BudgetClass = "no data", "—", "—", "bad"
			if !r.Enforced {
				row.Unjudged, row.BudgetClass = true, "warn"
			}
			out = append(out, row)
			continue
		}
		row.Attained = humanize.Pct(r.Attained)
		row.BudgetLeft = min(max(r.BudgetRemaining, 0), 1)
		switch {
		case r.BudgetRemaining < 0:
			row.Budget = "overspent " + strconv.FormatFloat(r.BudgetConsumed, 'f', 1, 64) + "x"
			row.BudgetClass = "bad"
		default:
			row.Budget = humanize.Pct(r.BudgetRemaining) + " left"
			row.BudgetClass = "ok"
			if r.BudgetRemaining < 0.25 {
				row.BudgetClass = "warn"
			}
		}
		row.Burn = strconv.FormatFloat(r.BurnRate, 'f', 2, 64) + "x"
		var fired []string
		for _, a := range r.Alerts {
			if a.Fired {
				fired = append(fired, a.Name+" burn "+strconv.FormatFloat(a.Peak, 'f', 1, 64)+"x (≥ "+strconv.FormatFloat(a.Factor, 'f', -1, 64)+"x) at "+fmtSecs(a.FiredAt))
			}
		}
		row.Alerts = strings.Join(fired, " · ")
		for _, a := range r.Alerts {
			if a.Fired {
				row.AlertList = append(row.AlertList, a.Name+" "+strconv.FormatFloat(a.Peak, 'f', 0, 64)+"x at "+fmtSecs(a.FiredAt))
			}
		}
		if r.BudgetExhaustedAtS != nil {
			row.ExhaustedAt = fmtSecs(*r.BudgetExhaustedAtS)
			row.Exhausted = "error budget exhausted " + row.ExhaustedAt + " into the run"
		}
		out = append(out, row)
	}
	return out
}

func fmtSecs(s float64) string {
	return strconv.FormatFloat(s, 'f', 1, 64) + "s"
}

// sloView is an SLO row for the HTML report, with its burn-rate sparkline
// and the budget bar's width.
type sloView struct {
	sloRow
	Spark template.HTML
	// BarPct is the budget left, 0 to 100, for the bar's width.
	BarPct string
}

func sloViews(ev *Evidence) []sloView {
	rows := sloRows(ev)
	out := make([]sloView, 0, len(rows))
	for _, r := range rows {
		vals := make([]float64, len(r.Series))
		for i, p := range r.Series {
			vals[i] = p.BurnRate
		}
		out = append(out, sloView{
			sloRow: r,
			Spark:  sparkline(vals, "burn rate of "+r.Name),
			BarPct: strconv.FormatFloat(r.BudgetLeft*100, 'f', 1, 64),
		})
	}
	return out
}
