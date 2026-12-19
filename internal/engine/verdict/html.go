package verdict

import (
	"bytes"
	"html/template"
	"strconv"
	"strings"
)

// HTML renders a verdict-only document: the banner, validity and
// objectives, in human units. It needs nothing but the Report, for callers
// that have no evidence directory. The full report, with charts and per-step
// tables, is report.WriteHTML (engine/report), which reads the evidence
// directory and should be preferred wherever one exists.
func HTML(r Report) []byte {
	status, banner := "pass", "pass"
	switch {
	case r.Invalid:
		status, banner = "invalid", "invalid"
	case r.ExitCode == 3:
		status, banner = "error", "error"
	case r.ObjectiveFail || r.ExitCode == 1:
		status, banner = "objective-failure", "objective failure"
	}
	v := htmlView{Status: status, Banner: banner, ExitCode: r.ExitCode}
	for i := range r.Validity {
		rec := &r.Validity[i]
		u := signalUnitOf(rec.GetSignal())
		v.Validity = append(v.Validity, htmlRow{
			Name:     rec.GetSignal(),
			Observed: fmtValue(u, rec.GetObserved()),
			Limit:    cmpSym(rec.GetComparison()) + " " + fmtValue(u, rec.GetLimit()),
			Passed:   rec.GetPassed(),
		})
	}
	for i := range r.Objectives {
		o := &r.Objectives[i]
		u := unitNanos
		switch o.GetStatistic() {
		case "count", "errors":
			u = unitCount
		case "error_rate":
			u = unitFraction
		}
		v.Objectives = append(v.Objectives, htmlRow{
			Name:     o.GetMetricKey(),
			Stat:     o.GetStatistic(),
			Observed: fmtValue(u, o.GetObserved()),
			Limit:    cmpSym(o.GetComparison()) + " " + fmtValue(u, o.GetLimit()),
			Passed:   o.GetPassed(),
		})
	}
	var buf bytes.Buffer
	if err := reportTmpl.Execute(&buf, v); err != nil {
		return []byte("<!DOCTYPE html><html><body>report error</body></html>")
	}
	return buf.Bytes()
}

type htmlView struct {
	Status, Banner       string
	ExitCode             int
	Validity, Objectives []htmlRow
}

type htmlRow struct {
	Name, Stat, Observed, Limit string
	Passed                      bool
}

type valueUnit int

const (
	unitCount valueUnit = iota
	unitNanos
	unitMillis
	unitSeconds
	unitFraction
)

func signalUnitOf(sig string) valueUnit {
	switch {
	case sig == "p99_scheduler_lag", sig == "p99_queue_wait", strings.HasSuffix(sig, "_nano"):
		return unitNanos
	case strings.HasSuffix(sig, "_rate"), strings.HasSuffix(sig, "_fraction"):
		return unitFraction
	case strings.HasSuffix(sig, "_ms"):
		return unitMillis
	case strings.HasSuffix(sig, "_seconds"):
		return unitSeconds
	}
	return unitCount
}

func fmtValue(u valueUnit, v float64) string {
	switch u {
	case unitNanos:
		return fmtFloat(v/1e6) + " ms"
	case unitMillis:
		return fmtFloat(v) + " ms"
	case unitSeconds:
		return fmtFloat(v) + " s"
	case unitFraction:
		return fmtFloat(v*100) + "%"
	}
	return fmtFloat(v)
}

// fmtFloat prints a number with up to three significant decimals and never
// in scientific notation.
func fmtFloat(v float64) string {
	prec := 3
	switch a := v; {
	case a >= 100 || a <= -100:
		prec = 0
	case a >= 10 || a <= -10:
		prec = 1
	case a >= 1 || a <= -1:
		prec = 2
	}
	s := strconv.FormatFloat(v, 'f', prec, 64)
	if strings.Contains(s, ".") {
		s = strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
	}
	return s
}

func cmpSym(c string) string {
	switch c {
	case "lte":
		return "≤"
	case "lt":
		return "<"
	case "gte":
		return "≥"
	case "gt":
		return ">"
	case "eq":
		return "="
	}
	return c
}

var reportTmpl = template.Must(template.New("verdict").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Typhon verdict: {{.Banner}}</title>
<style>
:root { color-scheme: light dark; --ink: #191919; --ink-2: #5f6368; --hair: #e3e5e8; --page: #f6f7f9; --surface: #fff; --good: #0a7d1f; --good-bg: #e6f4e9; --bad: #b42318; --bad-bg: #fdecea; --warn: #8a5a00; --warn-bg: #fff4dc; }
@media (prefers-color-scheme: dark) { :root { --ink: #efefef; --ink-2: #9c9c9c; --hair: #303030; --page: #0b0b0b; --surface: #191919; --good: #53c556; --good-bg: #12301a; --bad: #ff8a80; --bad-bg: #3a1513; --warn: #fbb315; --warn-bg: #352a0c; } }
body { margin: 0; background: var(--page); color: var(--ink); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 960px; margin: 0 auto; padding: 24px; }
.card { background: var(--surface); border: 1px solid var(--hair); border-radius: 10px; padding: 14px 16px; margin-top: 16px; }
h1 { font-size: 20px; margin: 0; } h2 { font-size: 15px; margin: 0 0 8px; }
.verdict { display: inline-block; padding: 6px 16px; border-radius: 999px; font-weight: 700; }
.v-pass { color: var(--good); background: var(--good-bg); } .v-invalid { color: var(--warn); background: var(--warn-bg); }
.v-objective-failure, .v-error { color: var(--bad); background: var(--bad-bg); }
table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; }
th, td { padding: 6px 10px; border-bottom: 1px solid var(--hair); text-align: right; }
th:first-child, td:first-child { text-align: left; }
th { font-size: 12px; color: var(--ink-2); text-transform: uppercase; }
.pass { color: var(--good); font-weight: 600; } .fail { color: var(--bad); font-weight: 600; }
</style>
</head>
<body data-status="{{.Status}}">
<main>
<h1 class="verdict v-{{.Status}}">Typhon verdict: {{.Banner}}</h1>
<p>Exit code {{.ExitCode}}</p>
<section class="card"><h2>Validity</h2>
<table><thead><tr><th>Signal</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead><tbody>
{{range .Validity}}<tr><td>{{.Name}}</td><td>{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="pass">pass</span>{{else}}<span class="fail">fail</span>{{end}}</td></tr>
{{end}}</tbody></table></section>
<section class="card"><h2>Objectives</h2>
<table><thead><tr><th>Metric</th><th>Statistic</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead><tbody>
{{range .Objectives}}<tr><td>{{.Name}}</td><td>{{.Stat}}</td><td>{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="pass">pass</span>{{else}}<span class="fail">fail</span>{{end}}</td></tr>
{{end}}</tbody></table></section>
</main>
</body>
</html>
`))
