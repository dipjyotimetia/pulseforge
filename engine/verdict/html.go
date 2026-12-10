package verdict

import (
	"bytes"
	"html/template"
)

const reportHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>PulseForge evidence report</title>
<style>
body { font-family: ui-sans-serif, sans-serif; margin: 2rem; color: #1b1b1b; }
h1 { font-size: 1.4rem; }
table { border-collapse: collapse; margin: 1rem 0; }
th, td { border: 1px solid #ccc; padding: 0.35rem 0.6rem; text-align: left; }
.pass { color: #146c2e; }
.fail { color: #8b1e1e; }
</style>
</head>
<body data-status="{{.Status}}">
<h1>PulseForge verdict: {{.Banner}}</h1>
<p>Exit code {{.ExitCode}}</p>
<h2>Validity</h2>
<table>
<thead><tr><th>Signal</th><th>Observed</th><th>Comparison</th><th>Limit</th><th>Passed</th></tr></thead>
<tbody>
{{range .Validity}}
<tr><td>{{.Signal}}</td><td>{{.Observed}}</td><td>{{.Comparison}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="pass">pass</span>{{else}}<span class="fail">fail</span>{{end}}</td></tr>
{{end}}
</tbody>
</table>
<h2>Objectives</h2>
<table>
<thead><tr><th>Threshold</th><th>Metric</th><th>Statistic</th><th>Observed</th><th>Comparison</th><th>Limit</th><th>Passed</th></tr></thead>
<tbody>
{{range .Objectives}}
<tr><td>{{.ThresholdId}}</td><td>{{.MetricKey}}</td><td>{{.Statistic}}</td><td>{{.Observed}}</td><td>{{.Comparison}}</td><td>{{.Limit}}</td><td>{{if .Passed}}<span class="pass">pass</span>{{else}}<span class="fail">fail</span>{{end}}</td></tr>
{{end}}
</tbody>
</table>
</body>
</html>
`

var reportTmpl = template.Must(template.New("report").Parse(reportHTML))

type htmlView struct {
	Report
	Status string
	Banner string
}

// HTML renders a single self-contained document. Invalid and objective-failure
// reports use different verdict strings.
func HTML(r Report) []byte {
	status, banner := "pass", "pass"
	switch {
	case r.Invalid:
		status, banner = "invalid", "invalid"
	case r.ExitCode == 3:
		status, banner = "error", "error"
	case r.ObjectiveFail:
		status, banner = "objective-failure", "objective failure"
	}
	var buf bytes.Buffer
	if err := reportTmpl.Execute(&buf, htmlView{Report: r, Status: status, Banner: banner}); err != nil {
		return []byte("<!DOCTYPE html><html><body>report error</body></html>")
	}
	return buf.Bytes()
}
