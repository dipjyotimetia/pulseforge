package report

import (
	"bufio"
	"html/template"
	"io"
)

// WriteHTML renders the evidence in evidenceDir (a single-run bundle, a
// fleet's merged directory, or the fleet run directory holding merged/) as
// one self-contained HTML document.
func WriteHTML(evidenceDir string, w io.Writer, opts Options) error {
	ev, err := Load(evidenceDir)
	if err != nil {
		return err
	}
	return Render(ev, w, opts)
}

// Render writes the HTML report for loaded evidence.
func Render(ev *Evidence, w io.Writer, opts Options) error {
	bw := bufio.NewWriter(w)
	if err := pageTmpl.Execute(bw, page{view: build(ev, opts), CSS: template.CSS(pageCSS), JS: template.JS(pageJS)}); err != nil {
		return err
	}
	return bw.Flush()
}

type page struct {
	view
	CSS template.CSS
	JS  template.JS
}

// CSP is the report's Content-Security-Policy: nothing loads from
// anywhere; only the page's own inline style and script run.
const CSP = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:"

var pageTmpl = template.Must(template.New("report").Parse(pageHTML))

const pageHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="` + CSP + `">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<meta name="generator" content="typhon">
<title>{{.Title}}</title>
<style>{{.CSS}}</style>
</head>
<body data-status="{{.Status}}">
<nav class="topbar" aria-label="Sections">
  <span class="brand">Typhon</span>
  <a href="#overview">Overview</a><a href="#time">Over time</a>{{if .Dist}}<a href="#dist">Distribution</a>{{end}}{{if .Timing}}<a href="#timing">Timing</a>{{end}}<a href="#tables">Scenarios &amp; steps</a><a href="#errors">Errors</a><a href="#correctness">Correctness</a>{{if .Fleet}}<a href="#workers">Workers</a>{{end}}
  <button type="button" id="theme-toggle" class="theme" aria-label="Switch between light and dark theme" hidden>Theme</button>
</nav>
<main>
<header class="hero v-{{.Status}}" id="overview">
  <div class="hero-main">
    <div class="verdict-row">
      <span class="verdict" role="status"><span class="verdict-icon" aria-hidden="true">{{if eq .Status "pass"}}✓{{else if eq .Status "invalid"}}⚠{{else}}✗{{end}}</span>{{.Banner}}</span>
      <span class="exit">exit {{.ExitCode}}</span>
    </div>
    <h1>{{if .PlanName}}{{.PlanName}}{{else}}{{.RunID}}{{end}}</h1>
    <p class="headline">{{.Headline}}</p>
    {{if .Reasons}}<ol class="reasons">{{range .Reasons}}<li class="r-{{.Severity}}"><span class="r-icon" aria-hidden="true">{{.Icon}}</span><span class="r-sev">{{.Severity}}</span> {{.Text}}</li>{{end}}</ol>{{end}}
  </div>
  <dl class="meta">{{range .Meta}}<div><dt>{{.Label}}</dt><dd{{if .Mono}} class="mono"{{end}}>{{.Value}}</dd></div>{{end}}</dl>
</header>

<section class="tiles" aria-label="Key figures" style="--cols: {{.TileCols}}">
{{range .KPIs}}<div class="tile {{.Class}}"><div class="label">{{.Label}}</div><div class="value">{{.Value}}</div>{{if .Note}}<div class="note">{{.Note}}</div>{{end}}{{if .Spark}}<div class="sparkwrap">{{.Spark}}</div>{{end}}</div>
{{end}}</section>

<div class="grid2 gap-top">
  <section class="card">
    <h2 class="h3">Objectives</h2>
    <p class="desc">Thresholds from the scenario. A failed objective fails the run (exit 1).</p>
    {{if .Objectives}}<div class="scroll"><table>
      <thead><tr><th class="l">Metric</th><th>Statistic</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead>
      <tbody>{{range .Objectives}}<tr><td class="l wrap">{{.Name}}</td><td>{{.Detail}}</td><td class="em{{if not .Passed}} bad{{end}}">{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="badge pass">pass</span>{{else}}<span class="badge fail">fail</span>{{end}}</td></tr>
      {{end}}</tbody></table></div>{{else}}<p class="empty">{{if .SLOs}}No thresholds besides the SLOs below.{{else}}No thresholds were declared.{{end}}</p>{{end}}
  </section>
  <section class="card">
    <h2 class="h3">Validity</h2>
    <p class="desc">Whether the generator delivered the load it promised. Any failure makes the run invalid (exit 2).</p>
    {{if .Validity}}<div class="scroll"><table>
      <thead><tr><th class="l">Signal</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead>
      <tbody>{{range .Validity}}<tr><td class="l wrap" title="{{.Detail}}">{{.Name}}</td><td class="em{{if not .Passed}} bad{{end}}">{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="badge pass">pass</span>{{else}}<span class="badge fail">fail</span>{{end}}</td></tr>
      {{end}}</tbody></table></div>{{else}}<p class="empty">No validity gates were recorded.</p>{{end}}
  </section>
</div>

{{if .SLOs}}<section class="card gap-top" id="slos">
  <h2 class="h3">Service level objectives</h2>
  <p class="desc">Each SLO's SLI is good events over valid events; the objective leaves an error budget of (1 &minus; objective) &times; valid events. Burn rate is the error rate over the rate the budget allows: 1x spends exactly the budget over the run. Alerts follow the SRE workbook's multi-window rule (a long and a short window both above the factor), with windows scaled to the run. An SLA is an enforced SLO: missing it fails the run (exit 1).</p>
  <div class="scroll"><table>
    <thead><tr><th class="l">SLO</th><th class="l">Objective</th><th>Attained</th><th class="l">Error budget</th><th>Burn rate</th><th class="l">Burn over time</th><th class="l">Alerts</th></tr></thead>
    <tbody>{{range .SLOs}}<tr><td class="l nowrap">{{if .Met}}<span class="badge pass">met</span>{{else if .Unjudged}}<span class="badge">no data</span>{{else}}<span class="badge fail">missed</span>{{end}} <b>{{.Name}}</b> <span class="muted">{{.Kind}}</span></td><td class="l">{{.Description}}</td><td class="em{{if and (not .Met) (not .Unjudged)}} bad{{end}}">{{.Attained}}</td><td class="l"><div class="budget"><div class="budget-fill {{.BudgetClass}}" style="width: {{.BarPct}}%"></div></div><span class="{{if eq .BudgetClass "bad"}}bad{{end}}">{{.Budget}}</span>{{if .ExhaustedAt}}<div class="muted">exhausted at {{.ExhaustedAt}}</div>{{end}}</td><td>{{.Burn}}</td><td class="l">{{.Spark}}</td><td class="l nowrap" title="{{.Alerts}}">{{range .AlertList}}<div class="bad">{{.}}</div>{{else}}<span class="muted">none</span>{{end}}</td></tr>
    {{end}}</tbody></table></div>
</section>{{end}}

<h2 id="time">Over time</h2>
{{if .IntervalNote}}<p class="desc">{{.IntervalNote}}</p>{{end}}
{{if .Charts}}<div class="grid2">
{{range .Charts}}<figure class="card chart-card" id="{{.ID}}"><figcaption><h3>{{.Title}}</h3>{{if .Desc}}<p class="desc">{{.Desc}}</p>{{end}}</figcaption>{{.SVG}}</figure>
{{end}}</div>{{else}}<p class="empty card">This evidence has fewer than two intervals, so there are no time series.</p>{{end}}

{{if .Stack}}<figure class="card chart-card stack gap-top" id="load-vs-response"><figcaption><h3>Load vs response</h3><p class="desc">Concurrency, throughput and latency on one time axis, each on its own scale. Rising latency while throughput stays flat as concurrency grows is the signature of saturation.</p></figcaption>
<div class="stack-rows">{{range .Stack}}<div class="stack-row"><h4 class="stack-label">{{.Title}}</h4>{{.SVG}}</div>{{end}}</div></figure>
{{else if .StackNote}}<p class="desc gap-top">{{.StackNote}}</p>{{end}}

{{if .StepCharts}}<h3 class="sub-h">Latency by step</h3>
<p class="desc">p95 and p99 per interval for every step, on one shared scale; dashed lines are the step's objectives.{{if .StepLegend}} <span class="inline-legend">{{range .StepLegend}}<span><span class="key {{.Class}}"></span>{{.Name}}</span>{{end}}<span><span class="key ref"></span>objective</span></span>{{end}}</p>
<div class="multiples">
{{range .StepCharts}}<figure class="card chart-card small" id="{{.ID}}"><figcaption><h3 class="mono-title">{{.Title}}</h3><p class="desc">{{.Desc}}</p></figcaption>{{.SVG}}</figure>
{{end}}</div>{{end}}

{{if .Dist}}<h2 id="dist">Latency distribution</h2>
<p class="desc">The percentile spectrum spreads the tail out: each step right is ten times rarer (90%, 99%, 99.9%…), so p99.9 gets as much room as the median. The histogram shows where requests cluster, on a log scale of latency.</p>
{{if not (index .Dist 0).NoSelect}}<div class="controls"><label for="dist-select">Show</label> <select id="dist-select" disabled>{{range .Dist}}<option value="{{.ID}}"{{if .Selected}} selected{{end}}>{{.Name}}</option>{{end}}</select></div>{{end}}
{{range .Dist}}<section class="dist-panel" id="{{.ID}}"{{if not .Selected}} hidden{{end}}>
  <dl class="stats">{{range .Stats}}<div><dt>{{.Label}}</dt><dd>{{.Value}}</dd></div>{{end}}</dl>
  <div class="grid2">
    <figure class="card chart-card"><figcaption><h3>Percentile spectrum</h3><p class="desc">{{.Name}}: latency at each percentile, 0% to 99.999%.</p></figcaption>{{.Spectrum}}</figure>
    <figure class="card chart-card"><figcaption><h3>Histogram</h3><p class="desc">{{.Name}}: share of requests by latency.</p></figcaption>{{.Histo}}</figure>
  </div>
</section>{{end}}{{end}}

{{with .Timing}}<h2 id="timing">Request timing breakdown</h2>
<p class="desc">Where each request's time went, phase by phase: waiting for a connection (blocked), opening one (dns, connect, tls; 0 when a connection was reused), sending the request, waiting for the first byte, and receiving the response. Means are over every request, zeros included, so the phases of a step add up to about its mean latency. Values below 1 µs show as 0.</p>
{{range .Hints}}<p class="hint" role="note"><span class="hint-icon" aria-hidden="true">!</span> {{.}}</p>{{end}}
<figure class="card chart-card" id="phase-breakdown"><figcaption><h3>Mean time per phase</h3><p class="desc">Each bar is one step's mean request, split into phases on a shared scale; hover a segment for its value.{{if .ChartNote}} {{.ChartNote}}{{end}}</p></figcaption>{{.Chart}}
<ul class="legend">{{range .Legend}}<li><span class="key sq {{.Class}}"></span>{{.Name}}</li>{{end}}</ul></figure>
<div class="card gap-top">
<h3>Phases, all requests</h3>
<div class="scroll">{{template "table" .Run}}</div>
{{if .Steps}}<h4>By step</h4>
{{range .Steps}}<details class="phase-step"><summary><span class="sub">{{.Scenario}} /</span> <b class="mono">{{.Step}}</b> <span class="sub">· {{.Summary}}</span></summary><div class="scroll">{{template "table" .Table}}</div></details>
{{end}}{{end}}
</div>{{end}}

<h2 id="tables">Scenarios</h2>
<div class="card scroll">{{if .Scenarios.Rows}}{{template "table" .Scenarios}}<p class="notes">Journey duration runs from a journey's intended start to its end, for completed and failed journeys (like k6's iteration_duration).</p>{{else}}<p class="empty">No scenarios were recorded.</p>{{end}}</div>

<h2>Steps</h2>
<div class="card">
{{if .Steps.Rows}}<div class="controls"><label for="steps-filter">Filter</label> <input type="search" id="steps-filter" data-filter="steps" placeholder="scenario or step" disabled></div>
<div class="scroll">{{template "table" .Steps}}</div>
<p class="notes">Latency is measured from when each request was due, so queueing in the generator counts against the target (no coordinated omission). APDEX: satisfied ≤ {{.ApdexT}}, tolerating ≤ 4×, failed requests count as frustrated. Click a column to sort.</p>
{{else}}<p class="empty">No per-step latency was recorded.</p>{{end}}
{{range .Notes}}<p class="notes">{{.}}</p>{{end}}
</div>

<h2 id="errors">Errors</h2>
<div class="grid3">
  <section class="card"><h3>By class</h3><p class="desc">Failed requests by error class.</p>{{if .ErrorClasses}}{{template "bars" .ErrorClasses}}{{else}}<p class="empty">No failed requests.</p>{{end}}</section>
  <section class="card"><h3>By status code</h3><p class="desc">Every response by protocol status.</p>{{if .StatusCodes}}{{template "bars" .StatusCodes}}{{else}}<p class="empty">No status codes were recorded.</p>{{end}}</section>
  <section class="card"><h3>By step</h3><p class="desc">Failed requests per step.</p>{{if .ErrorsByStep}}{{template "bars" .ErrorsByStep}}{{else}}<p class="empty">No step recorded a failed request.</p>{{end}}</section>
</div>
<div class="grid2 gap-top">
  <section class="card"><h3>Journey failures</h3><p class="desc">Why journeys failed, and at which step.</p>{{if .Failures}}{{template "bars" .Failures}}{{else}}<p class="empty">No journey failed.</p>{{end}}</section>
  <section class="card"><h3>Checks</h3><p class="desc">Soft checks are recorded but do not fail a journey. {{.ChecksSummary}}</p>{{if .Checks}}{{template "bars" .Checks}}{{else}}<p class="empty">The scenario declares no checks.</p>{{end}}</section>
</div>

<h2 id="correctness">Correctness</h2>
<section class="card trust t-{{.Correct.Trust}}">
  <div class="trust-head"><span class="trust-icon" aria-hidden="true">{{if eq .Correct.Trust "yes"}}✓{{else if eq .Correct.Trust "no"}}✗{{else}}?{{end}}</span><div><h3>Results trustworthy? {{.Correct.TrustTitle}}</h3>{{range .Correct.TrustText}}<p>{{.}}</p>{{end}}</div></div>
</section>
<div class="grid2 gap-top">
  <section class="card">
    <h3>How latency is measured</h3>
    <p class="prose">Typhon stamps every request with the time it <em>should</em> have been sent and measures latency from there, not from when the generator got round to sending it. If the target stalls and requests back up, the wait counts against the target, so a slow system cannot hide behind a generator that slowed down with it (coordinated omission).{{if .Correct.Open}} Open-model scenarios send on a fixed arrival schedule whatever the target does; an arrival that could not leave on time is counted as missed.{{end}}{{if .Correct.Closed}} Closed-loop virtual users wait for each journey before the next, so their throughput falls when the target slows; read their latency with that in mind.{{end}}</p>
    {{if .Correct.Arrivals}}<h4>Arrivals</h4>{{template "bars" .Correct.Arrivals}}{{end}}
  </section>
  <section class="card">
    <h3>Generator health</h3>
    {{if .Correct.Lag}}<h4>Scheduler lag</h4><p class="desc">How late arrivals left the scheduler.</p><dl class="stats compact">{{range .Correct.Lag}}<div><dt>{{.Label}}</dt><dd>{{.Value}}</dd></div>{{end}}</dl>
    {{with .Correct.LagMeter}}<div class="gauge"><span class="meter wide"><span class="fill st-{{.Class}}" style="width:{{printf "%.1f" .Pct}}%"></span></span><span class="sub">{{.Label}}</span></div>{{end}}{{end}}
    {{if .Correct.Queue}}<h4>Queue wait</h4><p class="desc">How long arrivals waited for a free executor.</p><dl class="stats compact">{{range .Correct.Queue}}<div><dt>{{.Label}}</dt><dd>{{.Value}}</dd></div>{{end}}</dl>{{end}}
    {{if .Correct.Causes}}<h4>Missed-arrival causes</h4>{{template "bars" .Correct.Causes}}{{end}}
    {{if not (or .Correct.Lag .Correct.Queue .Correct.Causes)}}<p class="empty">No generator health series in this evidence.</p>{{end}}
  </section>
</div>
{{if .Correct.Charts}}<div class="grid2 gap-top">{{range .Correct.Charts}}<figure class="card chart-card" id="{{.ID}}"><figcaption><h3>{{.Title}}</h3><p class="desc">{{.Desc}}</p></figcaption>{{.SVG}}</figure>{{end}}</div>{{end}}

{{if .Fleet}}<h2 id="workers">Workers</h2>
<section class="card">
  {{if .Balance}}<h3>Load balance</h3><p class="desc">Each worker's share of the requests. Shares follow how the plan was split: closed-loop users divide evenly, and open-loop scenarios go to workers by arrival rate (each whole on one worker when there are more of them than workers), so a scenario with more steps per journey adds more requests. An uneven split alone is not a problem: a worker that fell behind shows as missed arrivals under Correctness and as a drop in the throughput chart below.</p>
  <div class="segbar" role="img" aria-label="Share of requests by worker">{{range .Balance}}<span class="seg {{.Class}}" style="width:{{printf "%.2f" .Width}}%" tabindex="0" data-tip="{{.Tip}}">{{if .Label}}<span>{{.Share}}</span>{{end}}</span>{{end}}</div>
  <ul class="legend">{{range .Balance}}<li><span class="key sq {{.Class}}"></span>{{.Name}}</li>{{end}}</ul>{{end}}
  <div class="scroll gap-top">{{if .Workers.Rows}}{{template "table" .Workers}}<p class="notes">Clock offset is the controller's clock minus the worker's; the true offset is within half the round trip. Each worker's intervals are shifted by its offset before merging.</p>{{else}}<p class="empty">No worker records in fleet.json.</p>{{end}}</div>
</section>
{{if .WorkerChart.SVG}}<figure class="card chart-card gap-top" id="{{.WorkerChart.ID}}"><figcaption><h3>{{.WorkerChart.Title}}</h3><p class="desc">{{.WorkerChart.Desc}}</p></figcaption>{{.WorkerChart.SVG}}</figure>{{end}}{{end}}

<footer>Generated by {{.Generator}} on {{.Generated}} from the run's evidence. This file is self-contained: it loads nothing from the network, and every chart is drawn without script; the small inline script adds the crosshair, tooltips, sorting and the theme switch.</footer>
</main>
<div id="tip" class="tip" role="tooltip" hidden></div>
<script type="application/json" id="pf-data">{{.Data}}</script>
<script>{{.JS}}</script>
</body>
</html>
{{define "table"}}<table id="{{.ID}}" class="data{{if .Filter}} filterable{{end}}">
<thead><tr>{{range $i, $c := .Cols}}<th{{if $c.Left}} class="l"{{end}}{{if $c.Title}} title="{{$c.Title}}"{{end}}{{if not $c.NoSort}} data-sort="{{$i}}"{{end}}>{{$c.Label}}</th>{{end}}</tr></thead>
<tbody>{{range .Rows}}<tr>{{range .Cells}}<td{{if or .Class .Left}} class="{{if .Left}}l {{end}}{{.Class}}"{{end}}{{if .Sort}} data-v="{{.Sort}}"{{end}}>{{if .HTML}}{{.HTML}}{{else}}{{.Text}}{{end}}</td>{{end}}</tr>
{{end}}</tbody></table>{{end}}
{{define "bars"}}<table class="bars"><tbody>{{range .}}<tr><td class="l name"><span{{if not .Plain}} class="mono"{{end}}>{{.Name}}</span>{{if .Detail}} <span class="sub">{{.Detail}}</span>{{end}}</td><td class="barcell"><span class="meter"><span class="fill st-{{if .Class}}{{.Class}}{{else}}neutral{{end}}" style="width:{{printf "%.1f" .Bar}}%"></span></span></td><td class="num">{{.Count}}</td><td class="num sub">{{.Share}}</td></tr>{{end}}</tbody></table>{{end}}
`
