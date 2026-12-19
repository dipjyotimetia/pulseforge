package controller

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
)

// serveMetrics writes the Host's own gauges and, for every run it lists
// (in progress or retained), that run's controller gauges with a run
// label. The label's cardinality is bounded by --max-runs plus
// --retain-finished. It carries counts only, no worker identities or
// tokens, but it names every team's runs, so Handler serves it only to
// the admin token or HostOptions.MetricsToken.
func (h *Host) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	var b strings.Builder
	gauge := func(name, help string, v float64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, help, name, name, v)
	}
	h.mu.Lock()
	byPhase := map[Phase]int{}
	active := 0
	for _, r := range h.runs {
		if r.mgr == nil {
			continue
		}
		if r.finished.IsZero() {
			active++
		}
	}
	memUsed, evUsed, admitted := h.memUsed, h.evUsed, h.admitted
	refused := make(map[string]uint64, len(h.refused))
	maps.Copy(refused, h.refused)
	h.mu.Unlock()
	ids := h.runIDs()
	runs := make([]*hostedRun, 0, len(ids))
	for _, id := range ids {
		if r := h.lookup(id); r != nil {
			runs = append(runs, r)
			byPhase[r.mgr.Progress(h.now()).Phase]++
		}
	}
	gauge("typhon_serve_runs_in_progress", "Runs admitted and not yet finished.", float64(active))
	gauge("typhon_serve_runs_max", "Most runs in progress at once (--max-runs).", float64(h.opts.MaxRuns))
	fmt.Fprintf(&b, "# HELP typhon_serve_runs Listed runs by phase.\n# TYPE typhon_serve_runs gauge\n")
	for _, p := range []Phase{PhaseCreated, PhaseValidated, PhaseRunning, PhasePaused, PhaseFinalizing, PhaseCompleted, PhaseAborted, PhaseFailed} {
		fmt.Fprintf(&b, "typhon_serve_runs{phase=%q} %d\n", p, byPhase[p])
	}
	gauge("typhon_serve_memory_budget_bytes", "Memory budget the runs in progress reserve from (--memory-budget-mib).", float64(h.opts.MemoryBudgetBytes))
	gauge("typhon_serve_memory_reserved_bytes", "Memory reserved by the runs in progress.", float64(memUsed))
	gauge("typhon_serve_evidence_budget_bytes", "Evidence budget of the runs in progress (--evidence-budget-mib; 0 is unlimited).", float64(h.opts.EvidenceBudgetBytes))
	gauge("typhon_serve_evidence_reserved_bytes", "Evidence reserved by the runs in progress (workers times the upload limit).", float64(evUsed))
	fmt.Fprintf(&b, "# HELP typhon_serve_runs_admitted_total Runs admitted since start.\n# TYPE typhon_serve_runs_admitted_total counter\ntyphon_serve_runs_admitted_total %d\n", admitted)
	fmt.Fprintf(&b, "# HELP typhon_serve_runs_refused_total Admissions refused since start, by reason.\n# TYPE typhon_serve_runs_refused_total counter\n")
	for _, reason := range []string{"runs", "memory", "evidence", "workers", "duplicate", "plan", "invalid", "open"} {
		fmt.Fprintf(&b, "typhon_serve_runs_refused_total{reason=%q} %d\n", reason, refused[reason])
	}
	writeRunFamilies(&b, runs)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, b.String())
}

// family is one metric family gathered from several runs' expositions.
type family struct {
	help, typ string
	samples   []string
}

// writeRunFamilies merges the runs' single-run expositions into one: each
// family's HELP and TYPE once, then its samples from every run with a
// run="<id>" label added first, so a family's samples stay together as
// the text format requires.
func writeRunFamilies(b *strings.Builder, runs []*hostedRun) {
	fams := map[string]*family{}
	var order []string
	get := func(name string) *family {
		f := fams[name]
		if f == nil {
			f = &family{}
			fams[name] = f
			order = append(order, name)
		}
		return f
	}
	for _, r := range runs {
		rec := httptest.NewRecorder()
		r.mgr.serveMetrics(rec, nil)
		label := "run=" + quoteLabel(r.id)
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			switch {
			case line == "":
			case strings.HasPrefix(line, "# HELP "):
				name, rest, _ := strings.Cut(strings.TrimPrefix(line, "# HELP "), " ")
				get(name).help = rest
			case strings.HasPrefix(line, "# TYPE "):
				name, rest, _ := strings.Cut(strings.TrimPrefix(line, "# TYPE "), " ")
				get(name).typ = rest
			case strings.HasPrefix(line, "#"):
			default:
				i := strings.IndexAny(line, "{ ")
				if i <= 0 {
					continue
				}
				name := line[:i]
				var sample string
				if line[i] == '{' {
					sample = name + "{" + label + "," + line[i+1:]
				} else {
					sample = name + "{" + label + "}" + line[i:]
				}
				f := get(name)
				f.samples = append(f.samples, sample)
			}
		}
	}
	for _, name := range order {
		f := fams[name]
		if len(f.samples) == 0 {
			continue
		}
		if f.help != "" {
			fmt.Fprintf(b, "# HELP %s %s\n", name, f.help)
		}
		if f.typ != "" {
			fmt.Fprintf(b, "# TYPE %s %s\n", name, f.typ)
		}
		for _, s := range f.samples {
			b.WriteString(s)
			b.WriteByte('\n')
		}
	}
}

// quoteLabel quotes a label value as the Prometheus text format escapes
// it: backslash, double quote and newline.
func quoteLabel(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return `"` + r.Replace(v) + `"`
}
