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
	if err := pageTmpl.Execute(bw, build(ev, opts)); err != nil {
		return err
	}
	return bw.Flush()
}

var pageTmpl = template.Must(template.New("report").Parse(pageHTML))

const pageHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="generator" content="pulseforge">
<title>{{.Title}}</title>
<style>
:root {
  color-scheme: light dark;
  --page: #f6f7f9; --surface: #ffffff; --ink: #191919; --ink-2: #5f6368; --hair: #e3e5e8; --axis: #c2c2c2;
  --s1: #257de0; --s2: #f47230; --s3: #00b894; --s4: #f2a600; --s5: #ee7fac; --s6: #008a17; --s7: #6a4ce2; --s8: #ec4647;
  --good: #0a7d1f; --good-bg: #e6f4e9; --bad: #b42318; --bad-bg: #fdecea; --warn: #8a5a00; --warn-bg: #fff4dc;
  --band: rgba(37,125,224,0.08);
}
@media (prefers-color-scheme: dark) {
  :root {
    --page: #0b0b0b; --surface: #191919; --ink: #efefef; --ink-2: #9c9c9c; --hair: #303030; --axis: #474747;
    --s1: #338ced; --s2: #e76624; --s3: #00a888; --s4: #d28e05; --s5: #e24d8b; --s6: #0aac23; --s7: #9887ef; --s8: #eb6263;
    --good: #53c556; --good-bg: #12301a; --bad: #ff8a80; --bad-bg: #3a1513; --warn: #fbb315; --warn-bg: #352a0c;
    --band: rgba(51,140,237,0.14);
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
main { max-width: 1240px; margin: 0 auto; padding: 24px 24px 48px; }
h1 { font-size: 22px; margin: 0; font-weight: 650; letter-spacing: -0.01em; }
h2 { font-size: 16px; margin: 32px 0 12px; font-weight: 650; }
h3 { font-size: 14px; margin: 0 0 2px; font-weight: 600; }
p { margin: 0; }
.muted, .desc { color: var(--ink-2); }
.desc { font-size: 12.5px; margin-bottom: 8px; }
header.top { display: flex; flex-direction: column; gap: 16px; padding: 20px 24px; background: var(--surface); border: 1px solid var(--hair); border-radius: 10px; }
.verdict { display: inline-flex; align-items: center; gap: 8px; padding: 6px 14px; border-radius: 999px; font-weight: 700; font-size: 15px; letter-spacing: 0.04em; }
.verdict::before { content: ""; width: 10px; height: 10px; border-radius: 50%; background: currentColor; }
.v-pass { color: var(--good); background: var(--good-bg); }
.v-objective-failure, .v-error { color: var(--bad); background: var(--bad-bg); }
.v-invalid { color: var(--warn); background: var(--warn-bg); }
.summary { margin-top: 6px; color: var(--ink-2); }
dl.meta { display: flex; flex-wrap: wrap; gap: 8px 40px; margin: 0; padding-top: 14px; border-top: 1px solid var(--hair); }
dl.meta div { min-width: 0; }
dl.meta dt { font-size: 11.5px; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.05em; }
dl.meta dd { margin: 0; font-weight: 550; overflow-wrap: anywhere; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin-top: 16px; }
.tile { background: var(--surface); border: 1px solid var(--hair); border-radius: 10px; padding: 14px 16px; }
.tile .label { font-size: 12px; color: var(--ink-2); }
.tile .value { font-size: 26px; font-weight: 650; letter-spacing: -0.02em; margin-top: 2px; white-space: nowrap; }
.tile .note { font-size: 12px; color: var(--ink-2); }
.tile.bad .value { color: var(--bad); }
.journeys { margin-top: 10px; color: var(--ink-2); font-size: 13px; }
.journeys b { color: var(--ink); font-weight: 600; }
.journeys .bad b { color: var(--bad); }
.grid2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(520px, 1fr)); gap: 16px; }
.grid3 { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
.card { background: var(--surface); border: 1px solid var(--hair); border-radius: 10px; padding: 14px 16px; min-width: 0; break-inside: avoid; }
table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; }
.scroll { overflow-x: auto; }
th, td { padding: 7px 10px; border-bottom: 1px solid var(--hair); text-align: right; white-space: nowrap; }
th { font-size: 11.5px; font-weight: 600; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.04em; }
th:first-child, td:first-child, td.l, th.l { text-align: left; }
tbody tr:last-child td { border-bottom: 0; }
td.bad, span.bad { color: var(--bad); font-weight: 600; }
.badge { display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: 12px; font-weight: 650; }
.badge.pass { color: var(--good); background: var(--good-bg); }
.badge.fail { color: var(--bad); background: var(--bad-bg); }
.badge.pass::before { content: "✓ "; }
.badge.fail::before { content: "✗ "; }
.apdex.good { color: var(--good); } .apdex.warn { color: var(--warn); } .apdex.bad { color: var(--bad); }
.sub { color: var(--ink-2); font-size: 12px; }
.code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12.5px; }
svg.chart { width: 100%; height: auto; display: block; overflow: visible; }
svg.chart .grid line { stroke: var(--hair); stroke-width: 1; }
svg.chart .axis { stroke: var(--axis); stroke-width: 1; }
svg.chart text { fill: var(--ink-2); font-size: 11px; font-variant-numeric: tabular-nums; }
svg.chart .ytick text { text-anchor: end; }
svg.chart .xtick text { text-anchor: middle; }
svg.chart .line { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
svg.chart .hover rect { fill: transparent; }
svg.chart .hover line { stroke: transparent; stroke-width: 1; }
svg.chart .hover g:hover rect { fill: var(--band); }
svg.chart .hover g:hover line { stroke: var(--axis); }
.line.s1 { stroke: var(--s1); } .line.s2 { stroke: var(--s2); } .line.s3 { stroke: var(--s3); } .line.s4 { stroke: var(--s4); }
.line.s5 { stroke: var(--s5); } .line.s6 { stroke: var(--s6); } .line.s7 { stroke: var(--s7); } .line.s8 { stroke: var(--s8); }
.dot.s1, .key.s1 { fill: var(--s1); background: var(--s1); } .dot.s2, .key.s2 { fill: var(--s2); background: var(--s2); }
.dot.s3, .key.s3 { fill: var(--s3); background: var(--s3); } .dot.s4, .key.s4 { fill: var(--s4); background: var(--s4); }
.dot.s5, .key.s5 { fill: var(--s5); background: var(--s5); } .dot.s6, .key.s6 { fill: var(--s6); background: var(--s6); }
.dot.s7, .key.s7 { fill: var(--s7); background: var(--s7); } .dot.s8, .key.s8 { fill: var(--s8); background: var(--s8); }
ul.legend { list-style: none; display: flex; flex-wrap: wrap; gap: 4px 16px; margin: 6px 0 0; padding: 0 0 0 64px; font-size: 12px; color: var(--ink-2); }
ul.legend li { display: inline-flex; align-items: center; gap: 6px; }
.key { display: inline-block; width: 14px; height: 3px; border-radius: 2px; }
.empty { color: var(--ink-2); font-size: 13px; padding: 24px 0; text-align: center; }
.notes { margin-top: 12px; color: var(--ink-2); font-size: 13px; }
footer { margin-top: 36px; color: var(--ink-2); font-size: 12px; }
@media print {
  :root { --page: #fff; --surface: #fff; --ink: #000; --ink-2: #444; --hair: #ccc; }
  body { font-size: 11px; }
  main { max-width: none; padding: 0; }
  .card, header.top, .tile { border-color: #bbb; }
  .grid2, .grid3 { grid-template-columns: 1fr 1fr; }
  h2 { break-after: avoid; }
  svg.chart .hover { display: none; }
}
@media (forced-colors: active) { svg.chart .line { stroke: CanvasText; } .key { background: CanvasText; } }
</style>
</head>
<body data-status="{{.Status}}">
<main>
<header class="top">
  <div>
    <span class="verdict v-{{.Status}}" role="status">{{.Banner}}</span>
    <h1 style="margin-top:10px">{{.RunID}}</h1>
    <p class="summary">{{.Summary}} <span class="sub">Exit code {{.ExitCode}}.</span></p>
  </div>
  <dl class="meta">
    {{if .PlanName}}<div><dt>Plan</dt><dd>{{.PlanName}}</dd></div>{{end}}
    <div><dt>Scenarios</dt><dd>{{.Scenarios}}</dd></div>
    <div><dt>Started</dt><dd>{{.Started}}</dd></div>
    <div><dt>Duration</dt><dd>{{.Duration}}</dd></div>
    <div><dt>Workers</dt><dd>{{.WorkerCount}}{{if .Fleet}} (distributed){{else}} (single process){{end}}</dd></div>
  </dl>
</header>

<section class="tiles" aria-label="Key figures">
{{range .KPIs}}<div class="tile {{.Class}}"><div class="label">{{.Label}}</div><div class="value">{{.Value}}</div>{{if .Note}}<div class="note">{{.Note}}</div>{{end}}</div>
{{end}}</section>
{{if .Journeys}}<p class="journeys">Journeys:{{range $i, $j := .Journeys}}{{if $i}} ·{{end}} <span class="{{$j.Class}}"><b>{{$j.Value}}</b> {{$j.Label}}</span>{{end}}</p>{{end}}

<h2>Objectives and validity</h2>
<div class="grid2">
  <div class="card">
    <h3>Objectives</h3>
    <p class="desc">Thresholds from the scenario. A failed objective fails the run (exit 1).</p>
    {{if .Objectives}}<div class="scroll"><table>
      <thead><tr><th>Metric</th><th>Statistic</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead>
      <tbody>{{range .Objectives}}<tr><td>{{.Name}}</td><td>{{.Detail}}</td><td{{if not .Passed}} class="bad"{{end}}>{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="badge pass">pass</span>{{else}}<span class="badge fail">fail</span>{{end}}</td></tr>
      {{end}}</tbody></table></div>{{else}}<p class="empty">No thresholds were declared.</p>{{end}}
  </div>
  <div class="card">
    <h3>Validity</h3>
    <p class="desc">Whether the generator delivered the load it promised. Any failure makes the run invalid (exit 2).</p>
    {{if .Validity}}<div class="scroll"><table>
      <thead><tr><th>Signal</th><th>Observed</th><th>Limit</th><th>Result</th></tr></thead>
      <tbody>{{range .Validity}}<tr><td title="{{.Detail}}">{{.Name}}</td><td{{if not .Passed}} class="bad"{{end}}>{{.Observed}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="badge pass">pass</span>{{else}}<span class="badge fail">fail</span>{{end}}</td></tr>
      {{end}}</tbody></table></div>{{else}}<p class="empty">No validity gates were recorded.</p>{{end}}
  </div>
</div>

<h2>Over time</h2>
{{if .IntervalNote}}<p class="desc">{{.IntervalNote}}</p>{{end}}
<div class="grid2">
{{range .Charts}}<figure class="card" id="{{.ID}}" style="margin:0"><h3>{{.Title}}</h3><p class="desc">{{.Desc}}</p>{{.SVG}}</figure>
{{end}}</div>

<h2>Steps</h2>
<div class="card scroll">
{{if .Steps}}<table id="steps">
  <thead><tr><th>Step</th><th>Requests</th><th>Rate</th><th>Errors</th><th>Error %</th><th>Min</th><th>Mean</th><th>p50</th><th>p90</th><th>p95</th><th>p99</th><th>p99.9</th><th>Max</th><th>Apdex</th></tr></thead>
  <tbody>{{range .Steps}}<tr><td><span class="sub">{{.Scenario}} /</span> <b>{{.Step}}</b>{{if .Measure}} <span class="sub">({{.Measure}})</span>{{end}}</td><td>{{.Count}}</td><td>{{.Rate}}</td><td class="{{.ErrClass}}">{{.Errors}}</td><td class="{{.ErrClass}}">{{.ErrorPct}}</td><td>{{.Min}}</td><td>{{.Mean}}</td><td>{{.P50}}</td><td>{{.P90}}</td><td><b>{{.P95}}</b></td><td><b>{{.P99}}</b></td><td>{{.P999}}</td><td>{{.Max}}</td><td><span class="apdex {{.ApdexClass}}" title="{{.ApdexWord}}">{{.Apdex}}</span>{{if .ApdexWord}} <span class="sub">{{.ApdexWord}}</span>{{end}}</td></tr>
  {{end}}</tbody>
</table>
<p class="notes">Latency in milliseconds, measured from when each request was due, so queueing in the generator counts against the target (no coordinated omission). Apdex: satisfied ≤ {{.ApdexT}}, tolerating ≤ 4×, failed requests count as frustrated.</p>
{{else}}<p class="empty">No per-step latency was recorded.</p>{{end}}
{{range .Notes}}<p class="notes">{{.}}</p>{{end}}
</div>

{{if .StepCharts}}<h2>Latency by step</h2>
<div class="grid3">
{{range .StepCharts}}<figure class="card" id="{{.ID}}" style="margin:0"><h3>{{.Title}}</h3>{{.SVG}}</figure>
{{end}}</div>{{end}}

<h2>Responses</h2>
<div class="grid3">
  <div class="card"><h3>Status codes</h3>
  {{if .StatusCodes}}<table id="status-codes"><thead><tr><th>Status</th><th>Responses</th><th>Share</th></tr></thead><tbody>
  {{range .StatusCodes}}<tr><td class="code {{.Class}}">{{.Name}}</td><td>{{.Count}}</td><td>{{.Share}}</td></tr>{{end}}
  </tbody></table>{{else}}<p class="empty">No status codes were recorded.</p>{{end}}</div>
  <div class="card"><h3>Error classes</h3>
  {{if .ErrorClasses}}<table id="error-classes"><thead><tr><th>Class</th><th>Errors</th><th>Share of errors</th></tr></thead><tbody>
  {{range .ErrorClasses}}<tr><td class="code">{{.Name}}</td><td class="bad">{{.Count}}</td><td>{{.Share}}</td></tr>{{end}}
  </tbody></table>{{else}}<p class="empty">No failed requests.</p>{{end}}</div>
  <div class="card"><h3>Load generator</h3>
  {{if .Load}}<table><thead><tr><th>Counter</th><th>Value</th></tr></thead><tbody>
  {{range .Load}}<tr><td>{{.Name}}</td><td class="{{.Class}}">{{.Count}}</td></tr>{{end}}
  </tbody></table>{{else}}<p class="empty">No generator counters.</p>{{end}}</div>
</div>

{{if or .Failures .Checks}}<div class="grid2" style="margin-top:16px">
  {{if .Failures}}<div class="card"><h3>Journey failures</h3><p class="desc">Why journeys failed, and at which step.</p>
  <table id="failures"><thead><tr><th>Reason</th><th class="l">Step</th><th>Journeys</th><th>Share</th></tr></thead><tbody>
  {{range .Failures}}<tr><td class="code">{{.Name}}</td><td class="l">{{if .Detail}}{{.Detail}}{{else}}<span class="sub">all steps</span>{{end}}</td><td class="bad">{{.Count}}</td><td>{{.Share}}</td></tr>{{end}}
  </tbody></table></div>{{end}}
  {{if .Checks}}<div class="card"><h3>Checks</h3><p class="desc">Soft checks: recorded, they do not fail a journey.</p>
  <table id="checks"><thead><tr><th>Check</th><th>Evaluated</th><th>Passed</th><th>Failed</th><th>Pass rate</th></tr></thead><tbody>
  {{range .Checks}}<tr><td>{{.Name}}</td><td>{{.Total}}</td><td>{{.Passed}}</td><td class="{{.Class}}">{{.Failed}}</td><td>{{.Rate}}</td></tr>{{end}}
  </tbody></table></div>{{end}}
</div>{{end}}

{{if .Fleet}}<h2>Workers</h2>
<div class="card scroll">
{{if .Workers}}<table id="workers"><thead><tr><th>Worker</th><th class="l">State</th><th>Requests</th><th>Errors</th><th>Error %</th><th>p99 (all steps)</th><th>Clock offset</th><th>Clock RTT</th></tr></thead><tbody>
{{range .Workers}}<tr><td class="code">{{.ID}}</td><td class="l{{if .Bad}} bad{{end}}">{{.State}}</td><td>{{.Requests}}</td><td>{{.Errors}}</td><td>{{.ErrorPct}}</td><td>{{.P99}}</td><td>{{.Offset}}</td><td>{{.RTT}}</td></tr>{{end}}
</tbody></table>
<p class="notes">Clock offset is the controller's clock minus the worker's; the true offset is within half the round trip.</p>
{{else}}<p class="empty">No worker records in fleet.json.</p>{{end}}
</div>{{end}}

<footer>Generated by PulseForge on {{.Generated}} from the run's evidence. This file is self-contained: no scripts or network access.</footer>
</main>
</body>
</html>
`
