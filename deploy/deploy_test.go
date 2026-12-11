// Package deploy holds monitoring assets (Grafana, Prometheus, Kubernetes).
// Its test keeps them on the shared metric contract.
package deploy

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
)

// contract is the shared metric naming contract (docs/reporting.md):
// each name and the labels it carries.
var contract = map[string][]string{
	"pulseforge_requests_total":            {"run", "scenario", "step", "status", "error_class", "worker"},
	"pulseforge_request_duration_seconds":  {"run", "scenario", "step", "worker"},
	"pulseforge_journeys_total":            {"run", "scenario", "outcome", "worker"},
	"pulseforge_vus":                       {"run", "scenario", "worker"},
	"pulseforge_in_flight":                 {"run", "worker"},
	"pulseforge_data_sent_bytes_total":     {"run", "worker"},
	"pulseforge_data_received_bytes_total": {"run", "worker"},
	"pulseforge_dropped_arrivals_total":    {"run", "scenario", "worker"},
	"pulseforge_scheduler_lag_seconds":     {"run", "worker"},
}

var histograms = map[string]bool{"pulseforge_request_duration_seconds": true, "pulseforge_scheduler_lag_seconds": true}

var metricRe = regexp.MustCompile(`\bpulseforge_[a-z_]+`)

// selectorRe matches a metric and its {label selector}.
var selectorRe = regexp.MustCompile(`\b(pulseforge_[a-z_]+)\{([^}]*)\}`)

var labelRe = regexp.MustCompile(`([a-z_]+)\s*(=~|!~|!=|=)`)

// checkExpr fails on a metric name outside the contract, or a label the
// metric does not carry.
func checkExpr(t *testing.T, where, expr string) int {
	t.Helper()
	n := 0
	for _, name := range metricRe.FindAllString(expr, -1) {
		base := name
		for _, sfx := range []string{"_bucket", "_sum", "_count"} {
			if b, ok := strings.CutSuffix(name, sfx); ok && histograms[b] {
				base = b
			}
		}
		if _, ok := contract[base]; !ok {
			t.Errorf("%s: metric %s is not in the contract", where, name)
		}
		n++
	}
	for _, m := range selectorRe.FindAllStringSubmatch(expr, -1) {
		base := m[1]
		for _, sfx := range []string{"_bucket", "_sum", "_count"} {
			base = strings.TrimSuffix(base, sfx)
		}
		labels := contract[base]
		for _, l := range labelRe.FindAllStringSubmatch(m[2], -1) {
			ok := l[1] == "le" && histograms[base]
			for _, have := range labels {
				ok = ok || have == l[1]
			}
			if !ok {
				t.Errorf("%s: %s has no label %q", where, m[1], l[1])
			}
		}
	}
	return n
}

func TestGrafanaDashboardUsesContractMetrics(t *testing.T) {
	raw, err := os.ReadFile("grafana/pulseforge-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dash struct {
		Templating struct {
			List []struct {
				Name  string `json:"name"`
				Type  string `json:"type"`
				Query any    `json:"query"`
			} `json:"list"`
		} `json:"templating"`
		Panels []struct {
			Title   string `json:"title"`
			Type    string `json:"type"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatal(err)
	}
	vars := map[string]bool{}
	for _, v := range dash.Templating.List {
		vars[v.Name] = true
		if q, ok := v.Query.(map[string]any); ok {
			if s, _ := q["query"].(string); s != "" {
				checkExpr(t, "variable "+v.Name, s)
			}
		}
	}
	for _, want := range []string{"datasource", "run", "scenario", "step", "worker"} {
		if !vars[want] {
			t.Errorf("dashboard lacks variable %s", want)
		}
	}
	seen := map[string]bool{}
	exprs := 0
	for _, p := range dash.Panels {
		if p.Type == "row" {
			continue
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %q has no query", p.Title)
		}
		for _, tg := range p.Targets {
			exprs += checkExpr(t, "panel "+p.Title, tg.Expr)
			for _, n := range metricRe.FindAllString(tg.Expr, -1) {
				seen[n] = true
			}
		}
	}
	if exprs == 0 {
		t.Fatal("no PromQL found")
	}
	// Every contract metric has a panel.
	for name := range contract {
		found := false
		for s := range seen {
			found = found || strings.HasPrefix(s, name)
		}
		if !found {
			t.Errorf("no panel reads %s", name)
		}
	}
	if !strings.Contains(string(raw), `histogram_quantile(0.99, sum by (le, step) (rate(pulseforge_request_duration_seconds_bucket{`) {
		t.Error("latency percentiles are not computed from the duration buckets by step")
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
	raw, err := os.ReadFile("prometheus/pulseforge-rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &plain); err != nil {
		t.Fatal(err)
	}
	var crd struct {
		Kind string `yaml:"kind"`
		Spec struct {
			Groups []group `yaml:"groups"`
		} `yaml:"spec"`
	}
	raw, err = os.ReadFile("k8s/prometheusrule.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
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
