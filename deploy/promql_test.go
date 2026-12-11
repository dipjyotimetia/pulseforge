package deploy

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

// exported is what a fully fed engine/export registry gathers: every family
// it emits, with its type and label names. The deploy assets are checked
// against it, so a renamed metric or label in the exporter fails here.
type exported struct {
	types  map[string]string   // family -> counter, gauge or histogram
	labels map[string][]string // family -> label names, sorted
}

func gatherRegistry(t *testing.T) exported {
	t.Helper()
	r := export.NewRegistry("run-1", "w1")
	r.SetRunInfo(export.RunInfo{Plan: "plan", Version: "v1", Start: time.Unix(1, 0)})
	r.Declare("s")
	r.DeclareChecks("s", "c")
	phases := opmeta.PhasesFrom(map[string]int64{opmeta.PhaseWaiting: 1e6})
	r.ObserveRequest(export.Request{Scenario: "s", Step: "st", Status: "200", LatencyNanos: 1e6, BytesSent: 1, BytesRecv: 1, Phases: &phases})
	r.ObserveJourney("s", 1e6)
	r.SchedulerLag(1e3)
	e := exported{types: map[string]string{}, labels: map[string][]string{}}
	for _, f := range r.Gather() {
		e.types[f.Name] = f.Type
		var ls []export.Label
		switch {
		case len(f.Samples) > 0:
			ls = f.Samples[0].Labels
		case len(f.Hists) > 0:
			ls = f.Hists[0].Labels
		default:
			t.Fatalf("family %s gathered no series", f.Name)
		}
		names := make([]string, 0, len(ls))
		for _, l := range ls {
			names = append(names, l.Name)
		}
		slices.Sort(names)
		e.labels[f.Name] = names
	}
	return e
}

// The hand-written contract (and docs/observability.md, which it mirrors)
// must match what the registry actually gathers.
func TestContractMatchesRegistry(t *testing.T) {
	e := gatherRegistry(t)
	if got, want := slices.Sorted(maps.Keys(e.types)), slices.Sorted(maps.Keys(contract)); !slices.Equal(got, want) {
		t.Fatalf("registry gathers %v, contract lists %v", got, want)
	}
	for name, labels := range contract {
		want := slices.Sorted(slices.Values(labels))
		if !slices.Equal(e.labels[name], want) {
			t.Errorf("%s: registry labels %v, contract %v", name, e.labels[name], want)
		}
		if isHist := e.types[name] == "histogram"; isHist != export.Histograms[name] {
			t.Errorf("%s: registry type %s, export.Histograms says %v", name, e.types[name], export.Histograms[name])
		}
	}
}

// seriesType is the Prometheus type of one series name as scraped: the
// _bucket, _sum and _count series of a histogram are counters. ok is false
// for a name the exporter never emits, including a histogram's bare name.
func (e exported) seriesType(name string) (typ string, ok bool) {
	for _, sfx := range []string{"_bucket", "_sum", "_count"} {
		if b, cut := strings.CutSuffix(name, sfx); cut && e.types[b] == "histogram" {
			return "counter", true
		}
	}
	typ, ok = e.types[name]
	if typ == "histogram" {
		return "", false
	}
	return typ, ok
}

var (
	// counterFnRe matches a counter-only function applied to a selector.
	counterFnRe = regexp.MustCompile(`\b(rate|irate|increase|resets)\(\s*(pulseforge_[a-z_]+)`)
	// gaugeFnRe matches a gauge-only function applied to a selector.
	gaugeFnRe   = regexp.MustCompile(`\b(delta|idelta|deriv|predict_linear)\(\s*(pulseforge_[a-z_]+)`)
	quantileRe  = regexp.MustCompile(`\bhistogram_quantile\(`)
	groupingRe  = regexp.MustCompile(`\b(by|without|on|ignoring|group_left|group_right)\s*\(([^)]*)\)`)
	byLeRe      = regexp.MustCompile(`\bby\s*\([^)]*\ble\b[^)]*\)`)
	variableRe  = regexp.MustCompile(`\$\{?([A-Za-z_][A-Za-z0-9_]*)`)
	labelNameRe = regexp.MustCompile(`[a-z_]+`)
)

// callBody returns the text between the parenthesis that opens at open and
// its matching close, or the rest of s when it is unbalanced.
func callBody(s string, open int) string {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[open+1 : i]
			}
		}
	}
	return s[open+1:]
}

// typeErrors lists the type misuses in one PromQL expression: rate-like
// functions on gauges, delta-like functions on counters, histogram_quantile
// over anything but _bucket series aggregated by le, metric names the
// exporter does not emit, and grouping labels no metric in the expression
// carries.
func (e exported) typeErrors(expr string) []string {
	var errs []string
	for _, name := range metricRe.FindAllString(expr, -1) {
		if _, ok := e.seriesType(name); !ok {
			errs = append(errs, "series "+name+" is not emitted by engine/export")
		}
	}
	for _, m := range counterFnRe.FindAllStringSubmatch(expr, -1) {
		if typ, ok := e.seriesType(m[2]); ok && typ != "counter" {
			errs = append(errs, m[1]+"() on "+typ+" "+m[2])
		}
	}
	for _, m := range gaugeFnRe.FindAllStringSubmatch(expr, -1) {
		if typ, ok := e.seriesType(m[2]); ok && typ != "gauge" {
			errs = append(errs, m[1]+"() on "+typ+" "+m[2])
		}
	}
	for _, loc := range quantileRe.FindAllStringIndex(expr, -1) {
		body := callBody(expr, loc[1]-1)
		names := metricRe.FindAllString(body, -1)
		if len(names) == 0 {
			errs = append(errs, "histogram_quantile over no pulseforge series")
		}
		for _, n := range names {
			if !strings.HasSuffix(n, "_bucket") {
				errs = append(errs, "histogram_quantile over "+n+", want a _bucket series")
			}
		}
		if !byLeRe.MatchString(body) {
			errs = append(errs, "histogram_quantile without aggregating by le")
		}
	}
	carried := map[string]bool{}
	for _, name := range metricRe.FindAllString(expr, -1) {
		base := family(name)
		for _, l := range e.labels[base] {
			carried[l] = true
		}
		if strings.HasSuffix(name, "_bucket") && e.types[base] == "histogram" {
			carried["le"] = true
		}
	}
	if len(carried) > 0 {
		for _, m := range groupingRe.FindAllStringSubmatch(expr, -1) {
			for _, l := range labelNameRe.FindAllString(m[2], -1) {
				if !carried[l] {
					errs = append(errs, m[1]+" ("+l+"): no metric in the expression carries "+l)
				}
			}
		}
	}
	return errs
}

func TestTypeErrorsCatchesMisuse(t *testing.T) {
	e := gatherRegistry(t)
	tests := []struct {
		name, expr string
		bad        bool
	}{
		{"rate on counter", `sum(rate(pulseforge_requests_total[$__rate_interval]))`, false},
		{"rate on bucket", `sum by (le) (rate(pulseforge_request_duration_seconds_bucket[$__rate_interval]))`, false},
		{"quantile", `histogram_quantile(0.95, sum by (le, scenario) (rate(pulseforge_request_duration_seconds_bucket[$__rate_interval])))`, false},
		{"join", `pulseforge_run_start_timestamp_seconds * on (run, worker) group_left (plan, version) pulseforge_run_info`, false},
		{"gauge over time", `max_over_time(pulseforge_vus[$__range])`, false},
		{"rate on gauge", `rate(pulseforge_vus[$__rate_interval])`, true},
		{"increase on gauge", `increase(pulseforge_in_flight[$__range])`, true},
		{"deriv on counter", `deriv(pulseforge_requests_total[$__range])`, true},
		{"quantile on count", `histogram_quantile(0.9, sum by (le) (rate(pulseforge_request_duration_seconds_count[$__rate_interval])))`, true},
		{"quantile without le", `histogram_quantile(0.9, sum by (scenario) (rate(pulseforge_request_duration_seconds_bucket[$__rate_interval])))`, true},
		{"bare histogram", `pulseforge_request_duration_seconds`, true},
		{"unknown metric", `pulseforge_requests_count`, true},
		{"unknown grouping label", `sum by (endpoint) (rate(pulseforge_requests_total[$__rate_interval]))`, true},
		{"le on a counter", `sum by (le) (rate(pulseforge_requests_total[$__rate_interval]))`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if errs := e.typeErrors(tt.expr); (len(errs) > 0) != tt.bad {
				t.Fatalf("errors %v, want bad=%v", errs, tt.bad)
			}
		})
	}
}

// dashboardExprs is every PromQL expression the dashboard runs, keyed by
// where it lives.
func dashboardExprs(d dashboard) map[string]string {
	out := map[string]string{}
	for _, p := range d.all() {
		for _, tg := range p.Targets {
			if tg.Expr != "" {
				out["panel "+p.Title+"/"+tg.RefID] = tg.Expr
			}
		}
	}
	for _, a := range d.Annotations.List {
		if a.Expr != "" {
			out["annotation "+a.Name] = a.Expr
		}
	}
	for _, v := range d.Templating.List {
		if q, ok := v.Query.(map[string]any); ok {
			if s, _ := q["query"].(string); s != "" {
				out["variable "+v.Name] = s
			}
		}
	}
	return out
}

func TestDashboardPromQLTypes(t *testing.T) {
	e := gatherRegistry(t)
	for where, expr := range dashboardExprs(loadDashboard(t)) {
		for _, msg := range e.typeErrors(expr) {
			t.Errorf("%s: %s\n\t%s", where, msg, expr)
		}
	}
}

func TestRulesPromQLTypes(t *testing.T) {
	e := gatherRegistry(t)
	var rules struct {
		Groups []struct {
			Name  string `yaml:"name"`
			Rules []struct {
				Record string `yaml:"record"`
				Alert  string `yaml:"alert"`
				Expr   string `yaml:"expr"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	readYAML(t, "prometheus/pulseforge-rules.yaml", &rules)
	for _, g := range rules.Groups {
		for _, r := range g.Rules {
			// A recorded series (pulseforge:...) carries the labels its
			// rule kept; only check expressions over raw series.
			if strings.Contains(r.Expr, "pulseforge:") {
				continue
			}
			for _, msg := range e.typeErrors(r.Expr) {
				t.Errorf("%s/%s%s: %s", g.Name, r.Record, r.Alert, msg)
			}
		}
	}
}

// grafanaVars are the variables Grafana defines itself.
var grafanaVars = map[string]bool{
	"__rate_interval": true, "__range": true, "__interval": true, "__interval_ms": true,
	"__range_s": true, "__range_ms": true, "__from": true, "__to": true, "__dashboard": true,
}

func TestDashboardVariables(t *testing.T) {
	d := loadDashboard(t)
	defined := map[string]bool{}
	for _, v := range d.Templating.List {
		if defined[v.Name] {
			t.Errorf("variable %s defined twice", v.Name)
		}
		defined[v.Name] = true
	}
	used := map[string]bool{}
	for where, expr := range dashboardExprs(d) {
		for _, m := range variableRe.FindAllStringSubmatch(expr, -1) {
			name := m[1]
			used[name] = true
			if !defined[name] && !grafanaVars[name] {
				t.Errorf("%s uses $%s, which the dashboard does not define", where, name)
			}
		}
	}
	for _, p := range d.all() {
		if uid, _ := p.Datasource["uid"].(string); uid != "" {
			for _, m := range variableRe.FindAllStringSubmatch(uid, -1) {
				used[m[1]] = true
			}
		}
	}
	for name := range defined {
		if !used[name] {
			t.Errorf("variable %s is defined but no query uses it", name)
		}
	}
}
