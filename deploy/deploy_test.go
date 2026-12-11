// Package deploy holds monitoring assets (Grafana, Prometheus, Kubernetes).
// Its test keeps them on the metric contract that engine/export exports.
package deploy

import (
	"encoding/json"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/goccy/go-yaml"
)

// contract is every metric family engine/export exports, with the labels
// it carries (docs/observability.md).
var contract = map[string][]string{
	export.NameRequests:      {"run", "scenario", "step", "status", "error_class", "worker"},
	export.NameDuration:      {"run", "scenario", "step", "worker"},
	export.NamePhase:         {"run", "scenario", "step", "phase", "worker"},
	export.NameJourneys:      {"run", "scenario", "outcome", "worker"},
	export.NameJourneyDur:    {"run", "scenario", "worker"},
	export.NameChecks:        {"run", "scenario", "check", "result", "worker"},
	export.NameVUs:           {"run", "scenario", "worker"},
	export.NameUsers:         {"run", "scenario", "worker"},
	export.NameInFlight:      {"run", "worker"},
	export.NameBytesSent:     {"run", "scenario", "worker"},
	export.NameBytesReceived: {"run", "scenario", "worker"},
	export.NameDropped:       {"run", "scenario", "worker"},
	export.NameSchedulerLag:  {"run", "worker"},
	export.NameRunInfo:       {"run", "plan", "version", "worker"},
	export.NameRunStart:      {"run", "worker"},
}

// The label table above covers exactly the families the registry exports.
func TestContractCoversExportedFamilies(t *testing.T) {
	if len(contract) != len(export.Names) {
		t.Fatalf("contract lists %d families, engine/export %d", len(contract), len(export.Names))
	}
	for _, n := range export.Names {
		if _, ok := contract[n]; !ok {
			t.Errorf("engine/export exports %s; add its labels to the contract", n)
		}
	}
}

var metricRe = regexp.MustCompile(`\bpulseforge_[a-z_]+`)

// selectorRe matches a metric and its {label selector}.
var selectorRe = regexp.MustCompile(`\b(pulseforge_[a-z_]+)\{([^}]*)\}`)

var labelRe = regexp.MustCompile(`([a-z_]+)\s*(=~|!~|!=|=)`)

// windowRe matches a range or subquery window: [5m], [$__range:].
var windowRe = regexp.MustCompile(`\[([^\]:]+)(:[^\]]*)?\]`)

// family maps a series name (with a histogram suffix) to its family.
func family(name string) string {
	for _, sfx := range []string{"_bucket", "_sum", "_count"} {
		if b, ok := strings.CutSuffix(name, sfx); ok && export.Histograms[b] {
			return b
		}
	}
	return name
}

// checkExpr fails on a metric name engine/export does not export, or a
// label the metric does not carry. It returns the families it read.
func checkExpr(t *testing.T, where, expr string) []string {
	t.Helper()
	var fams []string
	for _, name := range metricRe.FindAllString(expr, -1) {
		base := family(name)
		if _, ok := contract[base]; !ok {
			t.Errorf("%s: metric %s is not exported by engine/export", where, name)
		}
		fams = append(fams, base)
	}
	for _, m := range selectorRe.FindAllStringSubmatch(expr, -1) {
		base := family(m[1])
		for _, l := range labelRe.FindAllStringSubmatch(m[2], -1) {
			ok := (l[1] == "le" && export.Histograms[base]) || slices.Contains(contract[base], l[1])
			if !ok {
				t.Errorf("%s: %s has no label %q", where, m[1], l[1])
			}
		}
	}
	return fams
}

type target struct {
	Expr       string         `json:"expr"`
	RefID      string         `json:"refId"`
	Datasource map[string]any `json:"datasource"`
	Range      bool           `json:"range"`
	Exemplar   bool           `json:"exemplar"`
}

type panel struct {
	ID          int            `json:"id"`
	Title       string         `json:"title"`
	Type        string         `json:"type"`
	Description string         `json:"description"`
	Datasource  map[string]any `json:"datasource"`
	GridPos     struct{ H, W, X, Y int }
	Targets     []target `json:"targets"`
	Panels      []panel  `json:"panels"` // a collapsed row's panels

	Transformations []struct {
		ID      string         `json:"id"`
		Options map[string]any `json:"options"`
	} `json:"transformations"`
}

type variable struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Query   any    `json:"query"`
	Options []struct {
		Value string `json:"value"`
	} `json:"options"`
}

type dashboard struct {
	UID        string   `json:"uid"`
	Title      string   `json:"title"`
	Tags       []string `json:"tags"`
	Links      []any    `json:"links"`
	Templating struct {
		List []variable `json:"list"`
	} `json:"templating"`
	Annotations struct {
		List []struct {
			Name       string         `json:"name"`
			Expr       string         `json:"expr"`
			Datasource map[string]any `json:"datasource"`
		} `json:"list"`
	} `json:"annotations"`
	Panels []panel `json:"panels"`
}

const dashboardPath = "grafana/pulseforge-dashboard.json"

func loadDashboard(t *testing.T) dashboard {
	t.Helper()
	raw, err := os.ReadFile(dashboardPath)
	if err != nil {
		t.Fatal(err)
	}
	var d dashboard
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatalf("%s: %v", dashboardPath, err)
	}
	return d
}

// all flattens the dashboard's panels, including those inside collapsed rows.
func (d dashboard) all() []panel {
	var out []panel
	for _, p := range d.Panels {
		out = append(out, p)
		out = append(out, p.Panels...)
	}
	return out
}

func TestDashboardIdentity(t *testing.T) {
	d := loadDashboard(t)
	if d.UID != "pulseforge-run" {
		t.Errorf("uid %q: keep it stable, links point at /d/pulseforge-run", d.UID)
	}
	if d.Title == "" || !slices.Contains(d.Tags, "pulseforge") || len(d.Links) == 0 {
		t.Errorf("title %q tags %v links %d", d.Title, d.Tags, len(d.Links))
	}
	vars := map[string]variable{}
	for _, v := range d.Templating.List {
		vars[v.Name] = v
		if q, ok := v.Query.(map[string]any); ok {
			if s, _ := q["query"].(string); s != "" {
				checkExpr(t, "variable "+v.Name, s)
			}
		}
	}
	for _, want := range []string{"datasource", "run", "scenario", "step", "worker", "apdex_t", "apdex_f", "slo_p95", "slo_error"} {
		if _, ok := vars[want]; !ok {
			t.Errorf("dashboard lacks variable %s", want)
		}
	}
	// Apdex is computed from le buckets, so its thresholds must be bounds.
	for _, name := range []string{"apdex_t", "apdex_f"} {
		for _, o := range vars[name].Options {
			f, err := strconv.ParseFloat(o.Value, 64)
			if err != nil || !slices.Contains(export.DurationBuckets, f) {
				t.Errorf("%s option %q is not a request-duration bucket bound", name, o.Value)
			}
		}
	}
}

func TestDashboardPanels(t *testing.T) {
	d := loadDashboard(t)
	ids := map[int]string{}
	read := map[string]bool{}
	rows := 0
	for _, p := range d.all() {
		if prev, dup := ids[p.ID]; dup {
			t.Errorf("panel id %d used by %q and %q", p.ID, prev, p.Title)
		}
		ids[p.ID] = p.Title
		if p.Description == "" {
			t.Errorf("panel %q has no description", p.Title)
		}
		if p.Type == "row" {
			rows++
			continue
		}
		if uid, _ := p.Datasource["uid"].(string); uid != "${datasource}" {
			t.Errorf("panel %q datasource %v, want ${datasource}", p.Title, p.Datasource)
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %q has no query", p.Title)
		}
		for _, tg := range p.Targets {
			where := "panel " + p.Title + "/" + tg.RefID
			if uid, _ := tg.Datasource["uid"].(string); uid != "${datasource}" {
				t.Errorf("%s: datasource %v, want ${datasource}", where, tg.Datasource)
			}
			for _, f := range checkExpr(t, where, tg.Expr) {
				read[f] = true
			}
			checkWindows(t, where, tg.Expr)
		}
	}
	if rows < 8 {
		t.Errorf("%d rows, want the overview, throughput, latency, journeys, fleet, health, step and phase rows", rows)
	}
	for _, a := range d.Annotations.List {
		if a.Expr == "" {
			continue
		}
		if uid, _ := a.Datasource["uid"].(string); uid != "${datasource}" {
			t.Errorf("annotation %q datasource %v", a.Name, a.Datasource)
		}
		for _, f := range checkExpr(t, "annotation "+a.Name, a.Expr) {
			read[f] = true
		}
	}
	for _, name := range export.Names {
		if !read[name] {
			t.Errorf("no panel or annotation reads %s", name)
		}
	}
}

// stablePanels are the dashboard's panels before the request phases row:
// links, saved views and annotations point at these ids, so each keeps its
// id and title.
var stablePanels = map[int]string{
	1: "Run overview", 2: "Plan", 3: "p95 SLO", 4: "Error SLO", 5: "Throughput", 6: "Error rate", 7: "p95 latency", 8: "p99 latency",
	9: "Apdex", 10: "Peak VUs", 11: "Journeys failed", 12: "Checks passed", 13: "Data rate", 14: "Dropped arrivals", 15: "Scheduler lag p99",
	16: "Workers", 17: "Throughput & errors", 18: "Requests per second by step", 19: "Errors per second by class and status",
	20: "Error ratio vs SLO", 21: "Responses by status", 22: "Latency", 23: "Latency percentiles", 24: "Latency distribution",
	25: "p95 by step", 26: "p99 by step", 27: "Apdex", 28: "Latency vs load", 29: "Journeys & checks", 30: "Journey duration",
	31: "Journey outcomes per second", 32: "Checks pass rate", 33: "Active VUs by scenario", 34: "Check failures per second",
	35: "Distributed fleet", 36: "Requests per second by worker", 37: "p99 by worker", 38: "Worker load share", 39: "In flight by worker",
	40: "Error ratio by worker", 41: "Generator health", 42: "Scheduler lag p99 vs 2 ms gate", 43: "Dropped arrivals per second",
	44: "Data sent and received", 45: "Scheduler lag distribution", 46: "In flight and active VUs", 47: "Per-step breakdown", 48: "Steps",
}

func TestDashboardPanelIDsStable(t *testing.T) {
	got := map[int]string{}
	for _, p := range loadDashboard(t).all() {
		got[p.ID] = p.Title
	}
	for id, title := range stablePanels {
		if got[id] != title {
			t.Errorf("panel %d is %q, want %q: keep existing panel ids", id, got[id], title)
		}
	}
}

// The request phases row shows where request time goes: mean time per
// phase (rate of _sum over rate of _count), p95 per phase, a step x phase
// table, waiting against receiving, and data by scenario.
func TestDashboardPhaseRow(t *testing.T) {
	d := loadDashboard(t)
	var row panel
	var in []panel
	for _, p := range d.Panels {
		switch {
		case p.Type == "row" && p.Title == "Request phases":
			row = p
		case row.ID != 0 && p.Type == "row":
			t.Fatalf("row %q after the request phases row: update this test", p.Title)
		case row.ID != 0:
			in = append(in, p)
		}
	}
	if row.ID == 0 {
		t.Fatal("no Request phases row")
	}
	find := func(title string) panel {
		t.Helper()
		for _, p := range in {
			if p.Title == title {
				return p
			}
		}
		t.Fatalf("Request phases row has no %q panel", title)
		return panel{}
	}
	sumOverCount := regexp.MustCompile(`sum by \(phase\) \(rate\(pulseforge_request_phase_seconds_sum\{[^}]*\}\[\$__rate_interval\]\)\) / sum by \(phase\) \(rate\(pulseforge_request_phase_seconds_count\{[^}]*\}\[\$__rate_interval\]\)\)`)
	mean := find("Mean time per phase")
	if len(mean.Targets) != 1 || !sumOverCount.MatchString(mean.Targets[0].Expr) {
		t.Errorf("mean phase panel: %+v", mean.Targets)
	}
	fc, _ := rawPanel(t, mean.ID)["fieldConfig"].(map[string]any)
	defaults, _ := fc["defaults"].(map[string]any)
	custom, _ := defaults["custom"].(map[string]any)
	if st, _ := custom["stacking"].(map[string]any); st["mode"] != "normal" || defaults["unit"] != "s" {
		t.Errorf("mean phase panel: stacking %v, unit %v; want stacked seconds", custom["stacking"], defaults["unit"])
	}
	if p95 := find("p95 by phase"); len(p95.Targets) != 1 || !strings.HasPrefix(p95.Targets[0].Expr, "histogram_quantile(0.95, sum by (le, phase) (rate(pulseforge_request_phase_seconds_bucket{") {
		t.Errorf("p95 phase panel: %+v", p95.Targets)
	}
	tab := find("Mean phase time by step")
	if tab.Type != "table" || len(tab.Targets) != 1 || !strings.Contains(tab.Targets[0].Expr, "sum by (scenario, step, phase) (increase(pulseforge_request_phase_seconds_sum{") {
		t.Errorf("step x phase table: %+v", tab)
	}
	if len(tab.Transformations) == 0 || tab.Transformations[0].ID != "groupingToMatrix" || tab.Transformations[0].Options["columnField"] != "phase" || tab.Transformations[0].Options["rowField"] != "step_name" {
		t.Errorf("step x phase table transformations %+v", tab.Transformations)
	}
	wr := find("Waiting vs receiving")
	for _, tg := range wr.Targets {
		if !strings.Contains(tg.Expr, `phase=~"waiting|receiving"`) {
			t.Errorf("waiting vs receiving/%s reads other phases: %s", tg.RefID, tg.Expr)
		}
	}
	for title, fam := range map[string]string{"Data received by scenario": export.NameBytesReceived, "Data sent by scenario": export.NameBytesSent} {
		p := find(title)
		if len(p.Targets) != 1 || !strings.HasPrefix(p.Targets[0].Expr, "sum by (scenario) (rate("+fam+"{") || !strings.Contains(p.Targets[0].Expr, `scenario=~"$scenario"`) {
			t.Errorf("%s: %+v", title, p.Targets)
		}
	}
	for _, p := range in {
		if p.GridPos.Y <= row.GridPos.Y {
			t.Errorf("panel %q sits above its row", p.Title)
		}
		for _, tg := range p.Targets {
			for _, v := range []string{"$run", "$worker"} {
				if !strings.Contains(tg.Expr, v) {
					t.Errorf("%s/%s ignores %s", p.Title, tg.RefID, v)
				}
			}
		}
	}
}

// rawPanel is panel id as decoded JSON, for settings the panel struct
// does not model.
func rawPanel(t *testing.T, id int) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(dashboardPath)
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Panels []map[string]any `json:"panels"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	for _, p := range d.Panels {
		if n, _ := p["id"].(float64); int(n) == id {
			return p
		}
	}
	t.Fatalf("no panel %d", id)
	return nil
}

// Request latency graphs ask for exemplars (trace_id, with tracing on and
// an OpenMetrics scrape), so a slow point links to its trace.
func TestDashboardLatencyExemplars(t *testing.T) {
	n := 0
	for _, p := range loadDashboard(t).all() {
		if p.Type != "timeseries" && p.Type != "heatmap" {
			continue
		}
		for _, tg := range p.Targets {
			latency := strings.Contains(tg.Expr, export.NameDuration+"_bucket") && (p.Type == "heatmap" || strings.HasPrefix(tg.Expr, "histogram_quantile("))
			if latency && tg.Range {
				n++
				if !tg.Exemplar {
					t.Errorf("panel %q/%s: latency query without exemplars", p.Title, tg.RefID)
				}
			}
		}
	}
	if n < 5 {
		t.Errorf("%d latency graph queries; expected the latency row's", n)
	}
}

// badWindows lists the range windows that neither follow the scrape
// interval ($__rate_interval) nor cover the time range ($__range).
func badWindows(expr string) []string {
	var bad []string
	for _, m := range windowRe.FindAllStringSubmatch(expr, -1) {
		if w := m[1]; w != "$__rate_interval" && w != "$__range" {
			bad = append(bad, w)
		}
	}
	return bad
}

func checkWindows(t *testing.T, where, expr string) {
	t.Helper()
	for _, w := range badWindows(expr) {
		t.Errorf("%s: window [%s]; use $__rate_interval or $__range", where, w)
	}
}

func TestDashboardLayout(t *testing.T) {
	type rect struct {
		title      string
		x, y, w, h int
	}
	var placed []rect
	for _, p := range loadDashboard(t).all() {
		g := p.GridPos
		if g.W <= 0 || g.H <= 0 || g.X < 0 || g.X+g.W > 24 {
			t.Errorf("panel %q gridPos %+v outside the 24-column grid", p.Title, g)
		}
		r := rect{p.Title, g.X, g.Y, g.W, g.H}
		for _, o := range placed {
			if r.x < o.x+o.w && o.x < r.x+r.w && r.y < o.y+o.h && o.y < r.y+r.h {
				t.Errorf("panels %q and %q overlap", r.title, o.title)
			}
		}
		placed = append(placed, r)
	}
}

func TestWindowCheckRejectsFixedWindows(t *testing.T) {
	tests := []struct {
		expr string
		ok   bool
	}{
		{`sum(rate(pulseforge_requests_total{run=~"$run"}[$__rate_interval]))`, true},
		{`sum(increase(pulseforge_requests_total[$__range]))`, true},
		{`avg_over_time((sum(rate(pulseforge_requests_total[$__rate_interval])) > 0)[$__range:])`, true},
		{`sum(rate(pulseforge_requests_total[1m]))`, false},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			if bad := badWindows(tt.expr); (len(bad) == 0) != tt.ok {
				t.Fatalf("bad windows %v, want ok=%v", bad, tt.ok)
			}
		})
	}
}

func readYAML(t *testing.T, file string, v any) {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, v); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

func TestGrafanaProvisioning(t *testing.T) {
	var ds struct {
		APIVersion  int `yaml:"apiVersion"`
		Datasources []struct {
			Name, Type, URL string
			UID             string         `yaml:"uid"`
			JSONData        map[string]any `yaml:"jsonData"`
		} `yaml:"datasources"`
	}
	readYAML(t, "grafana/provisioning/datasources/prometheus.yaml", &ds)
	if ds.APIVersion != 1 || len(ds.Datasources) != 1 || ds.Datasources[0].Type != "prometheus" || ds.Datasources[0].URL == "" {
		t.Fatalf("datasource provisioning %+v", ds)
	}
	if ds.Datasources[0].JSONData["timeInterval"] != "5s" {
		t.Errorf("timeInterval %v: match the 5s scrape interval", ds.Datasources[0].JSONData["timeInterval"])
	}

	var dp struct {
		APIVersion int `yaml:"apiVersion"`
		Providers  []struct {
			Type    string `yaml:"type"`
			Options struct {
				Path string `yaml:"path"`
			} `yaml:"options"`
		} `yaml:"providers"`
	}
	readYAML(t, "grafana/provisioning/dashboards/pulseforge.yaml", &dp)
	if dp.APIVersion != 1 || len(dp.Providers) != 1 || dp.Providers[0].Type != "file" || dp.Providers[0].Options.Path == "" {
		t.Fatalf("dashboard provisioning %+v", dp)
	}
	dir := dp.Providers[0].Options.Path

	var compose struct {
		Services map[string]struct {
			Image       string            `yaml:"image"`
			Command     []string          `yaml:"command"`
			Volumes     []string          `yaml:"volumes"`
			Environment map[string]string `yaml:"environment"`
		} `yaml:"services"`
	}
	readYAML(t, "grafana/docker-compose.yaml", &compose)
	g, p := compose.Services["grafana"], compose.Services["prometheus"]
	if g.Image == "" || p.Image == "" {
		t.Fatalf("compose services %v", compose.Services)
	}
	mounts := map[string]string{}
	for _, v := range append(g.Volumes, p.Volumes...) {
		parts := strings.Split(v, ":")
		if len(parts) >= 2 && strings.HasPrefix(parts[0], ".") {
			mounts[parts[1]] = parts[0]
			if _, err := os.Stat(path.Join("grafana", parts[0])); err != nil {
				t.Errorf("compose mounts %s, which does not exist", parts[0])
			}
		}
	}
	if src := mounts[path.Join(dir, "pulseforge-dashboard.json")]; src != "./pulseforge-dashboard.json" {
		t.Errorf("compose does not mount the dashboard into the provider path %s (mounts %v)", dir, mounts)
	}
	if g.Environment["GF_AUTH_ANONYMOUS_ENABLED"] != "true" || g.Environment["GF_AUTH_ANONYMOUS_ORG_ROLE"] != "Viewer" {
		t.Errorf("anonymous viewer access not enabled: %v", g.Environment)
	}

	var prom struct {
		Global struct {
			ScrapeInterval string `yaml:"scrape_interval"`
		} `yaml:"global"`
		RuleFiles     []string `yaml:"rule_files"`
		ScrapeConfigs []struct {
			JobName         string   `yaml:"job_name"`
			HonorLabels     bool     `yaml:"honor_labels"`
			ScrapeProtocols []string `yaml:"scrape_protocols"`
		} `yaml:"scrape_configs"`
	}
	readYAML(t, "grafana/prometheus.yaml", &prom)
	if prom.Global.ScrapeInterval != "5s" || len(prom.ScrapeConfigs) == 0 || !prom.ScrapeConfigs[0].HonorLabels || len(prom.RuleFiles) == 0 {
		t.Errorf("demo Prometheus config %+v: want a 5s scrape with honor_labels and the rules", prom)
	}

	// Exemplars: only an OpenMetrics scrape carries them, and Prometheus
	// keeps them only with exemplar storage on.
	if len(prom.ScrapeConfigs) > 0 {
		if sp := prom.ScrapeConfigs[0].ScrapeProtocols; len(sp) == 0 || !strings.HasPrefix(sp[0], "OpenMetricsText") {
			t.Errorf("scrape_protocols %v: want OpenMetrics first", sp)
		}
	}
	if !slices.Contains(p.Command, "--enable-feature=exemplar-storage") {
		t.Errorf("prometheus command %v lacks --enable-feature=exemplar-storage", p.Command)
	}
	raw, err := os.ReadFile("grafana/provisioning/datasources/prometheus.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "# exemplarTraceIdDestinations:") || !strings.Contains(string(raw), "#   - name: trace_id") {
		t.Error("datasource provisioning lacks the commented exemplarTraceIdDestinations example")
	}
}

func TestRulesUseContractMetrics(t *testing.T) {
	type rule struct {
		Record string `yaml:"record"`
		Alert  string `yaml:"alert"`
		Expr   string `yaml:"expr"`
	}
	type group struct {
		Name  string `yaml:"name"`
		Rules []rule `yaml:"rules"`
	}
	var plain struct {
		Groups []group `yaml:"groups"`
	}
	readYAML(t, "prometheus/pulseforge-rules.yaml", &plain)
	var crd struct {
		Kind string `yaml:"kind"`
		Spec struct {
			Groups []group `yaml:"groups"`
		} `yaml:"spec"`
	}
	readYAML(t, "k8s/prometheusrule.yaml", &crd)
	if crd.Kind != "PrometheusRule" || len(crd.Spec.Groups) != len(plain.Groups) {
		t.Fatalf("PrometheusRule out of step with the plain rules: kind %q, %d groups vs %d", crd.Kind, len(crd.Spec.Groups), len(plain.Groups))
	}
	recorded := map[string]bool{}
	for gi, g := range plain.Groups {
		if len(crd.Spec.Groups[gi].Rules) != len(g.Rules) {
			t.Errorf("group %s: PrometheusRule has %d rules, plain file %d", g.Name, len(crd.Spec.Groups[gi].Rules), len(g.Rules))
		}
		for ri, r := range g.Rules {
			if r.Record != "" {
				recorded[r.Record] = true
			}
			// Recorded series (pulseforge:...) are not metric names.
			checkExpr(t, g.Name+"/"+r.Record+r.Alert, r.Expr)
			if ri < len(crd.Spec.Groups[gi].Rules) && strings.TrimSpace(crd.Spec.Groups[gi].Rules[ri].Expr) != strings.TrimSpace(r.Expr) {
				t.Errorf("rule %s%s differs between the two files", r.Record, r.Alert)
			}
		}
	}
	for _, g := range plain.Groups {
		for _, r := range g.Rules {
			for _, ref := range regexp.MustCompile(`pulseforge:[a-z_0-9:]+`).FindAllString(r.Expr, -1) {
				if !recorded[ref] {
					t.Errorf("%s reads %s, which no rule records", r.Alert+r.Record, ref)
				}
			}
		}
	}
}

func TestServiceMonitorSelectsMetricsPort(t *testing.T) {
	raw, err := os.ReadFile("k8s/servicemonitor.yaml")
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	found := false
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			break
		}
		if doc["kind"] != "ServiceMonitor" {
			continue
		}
		found = true
		spec := doc["spec"].(map[string]any)
		sel := spec["selector"].(map[string]any)["matchLabels"].(map[string]any)
		if sel["app.kubernetes.io/name"] != "pulseforge" {
			t.Errorf("selector %v", sel)
		}
		ep := spec["endpoints"].([]any)[0].(map[string]any)
		if ep["port"] != "metrics" {
			t.Errorf("endpoint port %v, want metrics", ep["port"])
		}
	}
	if !found {
		t.Fatal("no ServiceMonitor")
	}
}
