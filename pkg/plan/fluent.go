package plan

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
)

// Plan is the fluent plan builder: the same plans a scenario YAML file
// describes, built in Go. Build lowers it through the scenario compiler, so
// the result, its checks and its digest are exactly those of the equivalent
// YAML (see YAML).
//
//	p := plan.NewPlan("checkout").HardEnd(time.Minute).AllowHosts("api.shop.test")
//	s := p.Scenario("browse").Workload("constant:20/s").Slots(1)
//	s.HTTP("login", "POST", "https://api.shop.test/login").
//		Header("Content-Type", "application/json").Body(`{"user":"u"}`).
//		CaptureJSON("/token", 0)
//	s.HTTP("items", "GET", "https://api.shop.test/items").Header("Authorization", "Bearer {{0}}")
//	p.Threshold("browse", "items", "p99", "lte", "250ms")
//	built, err := p.Build()
//
// Methods record the first error; Build returns it.
type Plan struct {
	name        string
	seed        uint64
	hardEnd     time.Duration
	allowHosts  []string
	secrets     []string
	dataSources []dataSource
	scenarios   []*Scenario
	metrics     []metric
	thresholds  []threshold
	err         error
}

type dataSource struct{ location, format, selection string }

type metric struct{ scenario, step, measure string }

type threshold struct {
	metric                 string // index as text, or checks / checks.<name>
	stat, cmp, limit, wind string
}

// NewPlan starts a fluent plan named name, with seed 1 and a 60s hard end.
func NewPlan(name string) *Plan {
	return &Plan{name: name, seed: 1, hardEnd: time.Minute}
}

func (p *Plan) fail(format string, args ...any) {
	if p.err == nil {
		p.err = fmt.Errorf("plan: "+format, args...)
	}
}

// Seed sets the run seed.
func (p *Plan) Seed(seed uint64) *Plan { p.seed = seed; return p }

// HardEnd sets when every run of the plan stops.
func (p *Plan) HardEnd(d time.Duration) *Plan {
	if d <= 0 {
		p.fail("hard end must be positive")
	}
	p.hardEnd = d
	return p
}

// AllowHosts adds hosts the plan may reach.
func (p *Plan) AllowHosts(hosts ...string) *Plan {
	p.allowHosts = append(p.allowHosts, hosts...)
	return p
}

// Secret declares a secret:// URI for {{secret.NAME}} in templates.
func (p *Plan) Secret(uri string) *Plan { p.secrets = append(p.secrets, uri); return p }

// DataSource adds a data source (format csv, jsonl or generator; selection
// cycle, sequential, unique or random). Its columns fill slots from 0.
func (p *Plan) DataSource(location, format, selection string) *Plan {
	p.dataSources = append(p.dataSources, dataSource{location, format, selection})
	return p
}

// Metric records a measure (latency_nano, service_nano or ttfb_nano) of a
// step and returns its index for Threshold.
func (p *Plan) Metric(scenario, step, measure string) int {
	if measure == "" {
		measure = "latency_nano"
	}
	for i, m := range p.metrics {
		if m == (metric{scenario, step, measure}) {
			return i
		}
	}
	p.metrics = append(p.metrics, metric{scenario, step, measure})
	return len(p.metrics) - 1
}

// Threshold adds an objective on a step's latency: statistic (p50..p999,
// mean, max, count, errors, error_rate), comparison (lte, lt, gte, gt) and
// a limit such as "250ms", "1%" or "100".
func (p *Plan) Threshold(scenario, step, statistic, comparison, limit string) *Plan {
	i := p.Metric(scenario, step, "latency_nano")
	p.thresholds = append(p.thresholds, threshold{metric: strconv.Itoa(i), stat: statistic, cmp: comparison, limit: limit})
	return p
}

// WindowThreshold is Threshold judged only over a time window ("10s..").
func (p *Plan) WindowThreshold(scenario, step, statistic, comparison, limit, window string) *Plan {
	i := p.Metric(scenario, step, "latency_nano")
	p.thresholds = append(p.thresholds, threshold{metric: strconv.Itoa(i), stat: statistic, cmp: comparison, limit: limit, wind: window})
	return p
}

// ChecksThreshold adds an objective on the soft checks' pass rate: every
// check when name is empty, else the check of that name.
func (p *Plan) ChecksThreshold(name, comparison, limit string) *Plan {
	m := "checks"
	if name != "" {
		m += "." + name
	}
	p.thresholds = append(p.thresholds, threshold{metric: m, stat: "rate", cmp: comparison, limit: limit})
	return p
}

// Scenario adds a scenario and returns it for its settings and steps.
// It starts open loop at constant:1/s with the Drop overload policy.
func (p *Plan) Scenario(name string) *Scenario {
	s := &Scenario{plan: p, name: name, workload: "constant:1/s"}
	p.scenarios = append(p.scenarios, s)
	return s
}

// Scenario is one scenario of a fluent plan.
type Scenario struct {
	plan     *Plan
	name     string
	workload string
	overload string
	slots    uint32
	inFlight uint32
	steps    []*step
}

// Workload sets the load model token: constant:N/s, poisson:N/s,
// ramp:A-B/s, vus:N[,think=DUR][,rampUp=DUR][,iterations=K], closed:N, ...
func (s *Scenario) Workload(token string) *Scenario { s.workload = token; return s }

// Overload sets the overload policy: Drop, Queue or Abort.
func (s *Scenario) Overload(policy string) *Scenario { s.overload = policy; return s }

// Slots sets the number of session slots.
func (s *Scenario) Slots(n uint32) *Scenario { s.slots = n; return s }

// InFlight caps the scenario's concurrent journeys.
func (s *Scenario) InFlight(n uint32) *Scenario { s.inFlight = n; return s }

type step struct {
	name  string
	verb  string // http, assert, check, pause, set
	value string
	req   *Request
}

// Request is an HTTP step of a scenario.
type Request struct {
	s            *Scenario
	method, url  string
	headers      [][2]string
	query, form  [][2]string
	json         string
	body         string
	hasBody      bool
	timeout      time.Duration
	expectStatus []string
	captures     [][3]string
	checks       [][2]string
	onError      string
}

// HTTP adds an HTTP request step. url, header values and body may hold
// {{N}} slot and {{secret.NAME}} substitutions.
func (s *Scenario) HTTP(name, method, url string) *Request {
	r := &Request{s: s, method: strings.ToUpper(method), url: url}
	s.steps = append(s.steps, &step{name: name, verb: "http", req: r})
	return r
}

// Assert adds a step that fails the journey unless expr (CEL over slot0,
// slot1, ...) is true.
func (s *Scenario) Assert(name, expr string) *Scenario {
	s.steps = append(s.steps, &step{name: name, verb: "assert", value: expr})
	return s
}

// Check adds a soft check: counted as pass or fail, never failing the
// journey.
func (s *Scenario) Check(name, expr string) *Scenario {
	s.steps = append(s.steps, &step{name: name, verb: "check", value: expr})
	return s
}

// Pause adds a fixed pause.
func (s *Scenario) Pause(d time.Duration) *Scenario {
	s.steps = append(s.steps, &step{verb: "pause", value: d.String()})
	return s
}

// PauseRange adds a pause drawn uniformly from [lo, hi].
func (s *Scenario) PauseRange(lo, hi time.Duration) *Scenario {
	s.steps = append(s.steps, &step{verb: "pause", value: lo.String() + "-" + hi.String()})
	return s
}

// Set stores a CEL expression's value in a slot.
func (s *Scenario) Set(name string, slot uint32, expr string) *Scenario {
	s.steps = append(s.steps, &step{name: name, verb: "set", value: strconv.FormatUint(uint64(slot), 10) + "\x00" + expr})
	return s
}

// Header sets a request header.
func (r *Request) Header(name, value string) *Request {
	r.headers = append(r.headers, [2]string{name, value})
	return r
}

// Query adds a query parameter. The value may hold substitutions; it is
// URL-encoded after substitution, so a value with "&" or a space stays one
// parameter. Adding a name twice sends it twice.
func (r *Request) Query(name, value string) *Request {
	r.query = append(r.query, [2]string{name, value})
	return r
}

// Form adds a field to an application/x-www-form-urlencoded body, encoded
// like Query. A request has a form or a Body, not both.
func (r *Request) Form(name, value string) *Request {
	r.form = append(r.form, [2]string{name, value})
	return r
}

// JSON sets a JSON body from v (marshalled with encoding/json) and
// Content-Type application/json unless a header sets another. Strings in v
// may hold substitutions; their values are escaped, so a slot holding a
// quote cannot break the document. A request has one of JSON, Form, Body.
func (r *Request) JSON(v any) *Request {
	raw, err := json.Marshal(v)
	if err != nil {
		r.s.plan.fail("json body: %v", err)
		return r
	}
	if len(raw) == 0 || (raw[0] != '{' && raw[0] != '[') {
		r.s.plan.fail("json body must be an object or an array")
		return r
	}
	r.json = string(raw)
	return r
}

// Body sets the request body.
func (r *Request) Body(body string) *Request { r.body, r.hasBody = body, true; return r }

// Timeout bounds the request.
func (r *Request) Timeout(d time.Duration) *Request { r.timeout = d; return r }

// ExpectStatus lists the statuses the request may answer (200, 404, or a
// class like "2xx"); by default a status of 400 or more fails it.
func (r *Request) ExpectStatus(codes ...any) *Request {
	for _, c := range codes {
		r.expectStatus = append(r.expectStatus, fmt.Sprint(c))
	}
	return r
}

// ContinueOnError keeps the journey going when the request fails.
func (r *Request) ContinueOnError() *Request { r.onError = "continue"; return r }

// CaptureJSON stores the value at a JSON pointer of the response body in
// slot.
func (r *Request) CaptureJSON(pointer string, slot uint32) *Request {
	return r.Capture("json_pointer", pointer, slot)
}

// CaptureHeader stores a response header in slot.
func (r *Request) CaptureHeader(name string, slot uint32) *Request {
	return r.Capture("header", name, slot)
}

// Capture stores part of the response in slot: kind is json_pointer,
// header, body or regex.
func (r *Request) Capture(kind, rule string, slot uint32) *Request {
	r.captures = append(r.captures, [3]string{kind, rule, strconv.FormatUint(uint64(slot), 10)})
	return r
}

// Check adds a soft check that runs after the request.
func (r *Request) Check(name, expr string) *Request {
	r.checks = append(r.checks, [2]string{name, expr})
	return r
}

// q writes a YAML scalar: JSON-quoted text is valid YAML.
func q(s string) string { return strconv.Quote(s) }

// YAML renders the plan as scenario YAML.
func (p *Plan) YAML() (string, error) {
	if p == nil || p.name == "" {
		return "", errors.New("plan: name is required")
	}
	if p.err != nil {
		return "", p.err
	}
	if len(p.scenarios) == 0 {
		return "", errors.New("plan: add at least one scenario")
	}
	var b strings.Builder
	p.writeHeader(&b)
	b.WriteString("scenarios:\n")
	for _, s := range p.scenarios {
		writeScenario(&b, s)
	}
	p.writeObjectives(&b)
	return b.String(), nil
}

// writeHeader writes the top-level settings, hosts, secrets and data
// sources.
func (p *Plan) writeHeader(b *strings.Builder) {
	fmt.Fprintf(b, "name: %s\nseed: %d\nhardEnd: %s\n", q(p.name), p.seed, q(p.hardEnd.String()))
	if len(p.allowHosts) > 0 {
		b.WriteString("allowHosts:\n")
		for _, h := range p.allowHosts {
			fmt.Fprintf(b, "  - %s\n", q(h))
		}
	}
	if len(p.secrets) > 0 {
		b.WriteString("secrets:\n")
		for _, s := range p.secrets {
			fmt.Fprintf(b, "  - %s\n", q(s))
		}
	}
	if len(p.dataSources) > 0 {
		b.WriteString("dataSources:\n")
		for _, d := range p.dataSources {
			fmt.Fprintf(b, "  - {location: %s, format: %s", q(d.location), q(d.format))
			if d.selection != "" {
				fmt.Fprintf(b, ", selection: %s", q(d.selection))
			}
			b.WriteString("}\n")
		}
	}
}

// writeScenario writes one scenarios entry, ending its steps with end.
func writeScenario(b *strings.Builder, s *Scenario) {
	fmt.Fprintf(b, "  - name: %s\n    workload: %s\n", q(s.name), q(s.workload))
	if s.overload != "" {
		fmt.Fprintf(b, "    overload: %s\n", q(s.overload))
	}
	if s.slots > 0 {
		fmt.Fprintf(b, "    slots: %d\n", s.slots)
	}
	if s.inFlight > 0 {
		fmt.Fprintf(b, "    inFlight: %d\n", s.inFlight)
	}
	b.WriteString("    steps:\n")
	for _, st := range s.steps {
		b.WriteString("      - ")
		if st.name != "" {
			fmt.Fprintf(b, "name: %s\n        ", q(st.name))
		}
		switch st.verb {
		case "http":
			writeRequest(b, st.req)
		case "set":
			slot, expr, _ := strings.Cut(st.value, "\x00")
			fmt.Fprintf(b, "set: {slot: %s, expr: %s}\n", slot, q(expr))
		default:
			fmt.Fprintf(b, "%s: %s\n", st.verb, q(st.value))
		}
	}
	b.WriteString("      - end: true\n")
}

// writeObjectives writes the metrics and thresholds blocks.
func (p *Plan) writeObjectives(b *strings.Builder) {
	if len(p.metrics) > 0 {
		b.WriteString("metrics:\n")
		for _, m := range p.metrics {
			fmt.Fprintf(b, "  - {scenario: %s, step: %s, measure: %s}\n", q(m.scenario), q(m.step), q(m.measure))
		}
	}
	if len(p.thresholds) > 0 {
		b.WriteString("thresholds:\n")
		for _, t := range p.thresholds {
			m := t.metric
			if _, err := strconv.Atoi(m); err != nil {
				m = q(m)
			}
			fmt.Fprintf(b, "  - {metric: %s, statistic: %s, comparison: %s, limit: %s", m, q(t.stat), q(t.cmp), q(t.limit))
			if t.wind != "" {
				fmt.Fprintf(b, ", window: %s", q(t.wind))
			}
			b.WriteString("}\n")
		}
	}
}

var simpleMethods = map[string]bool{"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true}

// writeParams writes a query or form mapping; a name added more than once
// becomes a list, in the order added.
func writeParams(b *strings.Builder, key string, params [][2]string) {
	if len(params) == 0 {
		return
	}
	byName := map[string][]string{}
	var names []string
	for _, p := range params {
		if _, seen := byName[p[0]]; !seen {
			names = append(names, p[0])
		}
		byName[p[0]] = append(byName[p[0]], p[1])
	}
	slices.Sort(names)
	fmt.Fprintf(b, "        %s:\n", key)
	for _, n := range names {
		vs := byName[n]
		if len(vs) == 1 {
			fmt.Fprintf(b, "          %s: %s\n", q(n), q(vs[0]))
			continue
		}
		parts := make([]string, len(vs))
		for i, v := range vs {
			parts[i] = q(v)
		}
		fmt.Fprintf(b, "          %s: [%s]\n", q(n), strings.Join(parts, ", "))
	}
}

func writeRequest(b *strings.Builder, r *Request) {
	b.WriteString("op: http\n")
	if simpleMethods[r.method] {
		fmt.Fprintf(b, "        kind: %s\n", strings.ToLower(r.method))
	} else {
		fmt.Fprintf(b, "        kind: request\n        method: %s\n", q(r.method))
	}
	fmt.Fprintf(b, "        url: %s\n", q(r.url))
	if len(r.headers) > 0 {
		b.WriteString("        headers:\n")
		hs := append([][2]string(nil), r.headers...)
		slices.SortStableFunc(hs, func(a, b [2]string) int { return strings.Compare(a[0], b[0]) })
		for _, h := range hs {
			fmt.Fprintf(b, "          %s: %s\n", q(h[0]), q(h[1]))
		}
	}
	writeParams(b, "query", r.query)
	writeParams(b, "form", r.form)
	if r.json != "" {
		// JSON is YAML flow syntax.
		fmt.Fprintf(b, "        json: %s\n", r.json)
	}
	if r.hasBody {
		fmt.Fprintf(b, "        body: %s\n", q(r.body))
	}
	if r.timeout > 0 {
		fmt.Fprintf(b, "        timeout: %s\n", q(r.timeout.String()))
	}
	if len(r.expectStatus) > 0 {
		parts := make([]string, len(r.expectStatus))
		for i, s := range r.expectStatus {
			parts[i] = q(s)
		}
		fmt.Fprintf(b, "        expectStatus: [%s]\n", strings.Join(parts, ", "))
	}
	if r.onError != "" {
		fmt.Fprintf(b, "        onError: %s\n", r.onError)
	}
	if len(r.captures) > 0 {
		b.WriteString("        captures:\n")
		for _, c := range r.captures {
			fmt.Fprintf(b, "          - {type: %s, rule: %s, slot: %s}\n", q(c[0]), q(c[1]), c[2])
		}
	}
	if len(r.checks) > 0 {
		b.WriteString("        checks:\n")
		for _, c := range r.checks {
			fmt.Fprintf(b, "          - {name: %s, expr: %s}\n", q(c[0]), q(c[1]))
		}
	}
}

// Build compiles the plan. Diagnostics come back as one error that lists
// them all.
func (p *Plan) Build() (*planv0.Plan, error) {
	doc, err := p.YAML()
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "typhon-sdk-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	// A fixed file name keeps the source map, and so the digest, the same
	// on every build.
	path := filepath.Join(dir, "plan.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		return nil, err
	}
	built, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if len(diags) > 0 {
		msgs := make([]string, len(diags))
		for i, d := range diags {
			msgs[i] = d.Field + ": " + d.Message
		}
		return nil, fmt.Errorf("plan: %s", strings.Join(msgs, "; "))
	}
	if err != nil {
		return nil, err
	}
	return built, nil
}
