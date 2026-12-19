package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/export"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	pfotel "github.com/dipjyotimetia/typhon/internal/engine/otel"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// Observe configures a run's live observability: the Prometheus endpoint's
// lifetime, remote-write, OTLP cadence and tracing, and the raw per-request
// output. See docs/observability.md.
type Observe struct {
	// WorkerID is the worker label; empty is "local".
	WorkerID string
	// Registry receives the live metrics. Nil makes a new one. A worker
	// passes its own so its heartbeat can read the in-flight gauge.
	Registry *export.Registry
	// MetricsLinger keeps /metrics serving this long after the run ends,
	// so a scraper collects the final values.
	MetricsLinger time.Duration
	// RemoteWrite pushes the metrics to a Prometheus remote-write URL.
	RemoteWrite *export.RemoteWriteConfig
	// OTELInterval is the OTLP metric export interval; zero means 5s.
	OTELInterval time.Duration
	// OTELNoMetrics sends only spans to the OTLP endpoint.
	OTELNoMetrics bool
	// Tracing creates journey and request spans and sends W3C traceparent
	// on requests.
	Tracing bool
	// OutRequests writes one row per request to a .csv or .jsonl file.
	OutRequests string
	// SampleRate keeps this fraction of requests in OutRequests (0 or 1: all).
	SampleRate float64
	// Version is the typhon version for typhon_run_info. Empty uses
	// the module version recorded in the binary.
	Version string
}

// observer feeds the live metric sinks from the run's hot path. Every
// method is safe on a nil receiver.
type observer struct {
	reg    *export.Registry
	pipe   *pfotel.Pipeline
	raw    *export.RawWriter
	rw     *export.RemoteWriter
	srv    *export.Server
	status io.Writer
	linger time.Duration
	every  time.Duration
	// otlp is set when an OTLP endpoint receives the per-op instruments;
	// without one they are not recorded, to keep the hot path cheap.
	otlp bool

	scenarios []string
	steps     map[*planv0.Step]stepInfo

	wall0 time.Time
	mono0 int64

	stopLoop chan struct{}
	loopDone chan struct{}
	once     sync.Once
	rwErrs   sync.Once
}

type stepInfo struct {
	name, method, urlTemplate string
}

func newObserver(cfg Config, clock port.Clock) (*observer, error) {
	o := &observer{
		status:   cfg.Status,
		linger:   cfg.Observe.MetricsLinger,
		otlp:     cfg.OTELEndpoint != "",
		every:    cfg.Observe.OTELInterval,
		wall0:    time.Now(),
		stopLoop: make(chan struct{}),
		loopDone: make(chan struct{}),
	}
	if o.every <= 0 {
		o.every = pfotel.DefaultInterval
	}
	if clock != nil {
		o.mono0 = clock.Mono()
	}
	o.scenarios = scenarioNames(cfg.Plan)
	o.steps = stepInfos(cfg.Plan)
	o.reg = cfg.Observe.Registry
	if o.reg == nil {
		o.reg = export.NewRegistry(cfg.RunID, cfg.Observe.WorkerID)
	} else {
		o.reg.SetLabels(cfg.RunID, cfg.Observe.WorkerID)
	}
	start := o.wall0
	if cfg.StartUnixNano > 0 {
		start = time.Unix(0, cfg.StartUnixNano)
	}
	o.reg.SetRunInfo(export.RunInfo{Plan: cfg.Plan.GetHeader().GetName(), Version: cfg.Observe.Version, Start: start})
	o.reg.Declare(o.activeScenarios(cfg)...)
	checks := scenarioChecks(cfg.Plan)
	sidecars := sidecarIDs(cfg.Plan)
	for i, name := range o.scenarios {
		if scenarioActive(cfg.Scenarios, uint32(i)) {
			o.reg.DeclareChecks(name, checks[i]...)
			o.declareSteps(cfg.Plan, i, name, sidecars)
		}
	}
	if cfg.Observe.OutRequests != "" {
		raw, err := export.OpenRaw(cfg.Observe.OutRequests, cfg.Observe.SampleRate)
		if err != nil {
			return nil, fmt.Errorf("run: %w", err)
		}
		o.raw = raw
	}
	if cfg.MetricsListen != "" {
		srv, err := export.Serve(cfg.MetricsListen, o.reg)
		if err != nil {
			o.raw.Close()
			return nil, fmt.Errorf("run: %w", err)
		}
		o.srv = srv
		if cfg.Status != nil {
			fmt.Fprintf(cfg.Status, "metrics: http://%s/metrics\n", srv.Addr())
		}
	}
	if rw := cfg.Observe.RemoteWrite; rw != nil && rw.URL != "" {
		c := *rw
		c.OnError = func(err error) {
			o.rwErrs.Do(func() {
				if o.status != nil {
					fmt.Fprintf(o.status, "warning: %v (further remote-write errors are counted, not printed)\n", err)
				}
			})
		}
		o.rw = export.StartRemoteWrite(o.reg, c)
	}
	return o, nil
}

func (o *observer) activeScenarios(cfg Config) []string {
	var out []string
	for i := range cfg.Plan.GetScenarios() {
		if scenarioActive(cfg.Scenarios, uint32(i)) {
			out = append(out, o.scenarios[i])
		}
	}
	return out
}

// attach starts the periodic OTLP counter push once the pipeline exists.
func (o *observer) attach(pipe *pfotel.Pipeline, rec *record.Recorder) {
	if o == nil {
		return
	}
	o.pipe = pipe
	go func() {
		defer close(o.loopDone)
		t := time.NewTicker(o.every)
		defer t.Stop()
		for {
			select {
			case <-o.stopLoop:
				return
			case <-t.C:
				pipe.RecordCounters(context.Background(), rec.Counters())
			}
		}
	}()
}

func (o *observer) scenario(i uint32) string {
	if o == nil || int(i) >= len(o.scenarios) {
		return "scenario_" + strconv.Itoa(int(i))
	}
	return o.scenarios[i]
}

// journeyStart counts an active virtual user; the returned func ends it.
func (o *observer) journeyStart(scenario uint32) func() {
	if o == nil {
		return func() {}
	}
	name := o.scenario(scenario)
	o.reg.AddVUs(name, 1)
	return func() { o.reg.AddVUs(name, -1) }
}

// userActive moves the closed-loop user gauge of a scenario by delta.
func (o *observer) userActive(scenario uint32, delta int64) {
	if o == nil {
		return
	}
	o.reg.AddUsers(o.scenario(scenario), delta)
}

// journeyAttrs are the journey span's attributes.
func (o *observer) journeyAttrs(scenario uint32, index uint64) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("typhon.scenario", o.scenario(scenario)),
		attribute.Int("typhon.scenario.index", int(scenario)),
		attribute.Int64("typhon.journey.index", int64(index)),
		attribute.String("typhon.run", o.reg.Run()),
		attribute.String("typhon.worker", o.reg.Worker()),
	}
}

// journey counts one journey outcome; nanos is its duration from the
// intended start (0 for an interrupted journey).
func (o *observer) journey(ctx context.Context, scenario uint32, outcome string, nanos int64) {
	if o == nil {
		return
	}
	name := o.scenario(scenario)
	o.reg.Journey(name, outcome)
	if nanos > 0 {
		o.reg.ObserveJourney(name, nanos)
	}
	if o.otlp {
		o.pipe.RecordJourney(ctx, name, outcome)
	}
}

// checks counts a journey's soft check outcomes.
func (o *observer) checks(scenario uint32, checks []interp.CheckSample) {
	if o == nil || len(checks) == 0 {
		return
	}
	name := o.scenario(scenario)
	for _, c := range checks {
		o.reg.Check(name, c.Name, c.Pass)
	}
}

// check counts one soft check outcome as the journey evaluates it.
func (o *observer) check(scenario uint32, c interp.CheckSample) {
	if o == nil {
		return
	}
	o.reg.Check(o.scenario(scenario), c.Name, c.Pass)
}

// op feeds one finished op to the registry, OTLP and the raw output. An op
// the hard end cut off after it was sent arrives with error class cut_off
// and its censored latency, as it is counted in ops.total.
func (o *observer) op(ctx context.Context, scenario uint32, vu int64, op *interp.OpSample) {
	if o == nil {
		return
	}
	scen := o.scenario(scenario)
	step := o.stepName(op.PlanStep)
	status := export.StatusLabel(op.NativeCode, op.OK)
	errClass := ""
	if !op.OK {
		errClass = op.ErrorClass
		if errClass == "" {
			errClass = "error"
		}
	}
	lat := int64(-1)
	if op.Intended > 0 && op.Completed >= op.Intended {
		lat = op.Completed - op.Intended
	}
	req := export.Request{
		Scenario: scen, Step: step, Status: status, ErrorClass: errClass,
		LatencyNanos: lat, BytesSent: op.BytesSent, BytesRecv: op.BytesRecv,
	}
	if lat >= 0 && o.pipe.Tracing() {
		// ctx is the journey span's: its trace is the request span's too.
		if sc := oteltrace.SpanContextFromContext(ctx); sc.HasTraceID() {
			req.TraceID = sc.TraceID()
		}
	}
	o.reg.ObserveRequest(req)
	o.reg.ObservePhases(scen, step, &op.Phases)
	if o.otlp {
		o.pipe.RecordOp(ctx, scen, step, status, errClass, lat)
		o.pipe.RecordPhases(ctx, scen, step, &op.Phases)
	}
	if o.raw != nil {
		ms := -1.0
		if lat >= 0 {
			ms = float64(lat) / 1e6
		}
		o.raw.Write(export.RawRecord{
			TS: o.wallAt(op.Completed), Scenario: scen, Step: step, VU: vu,
			Status: status, ErrorClass: errClass, LatencyMs: ms,
			BytesSent: op.BytesSent, BytesRecv: op.BytesRecv, Worker: o.reg.Worker(),
			Phases: op.Phases,
		})
	}
}

func (o *observer) wallAt(mono int64) time.Time {
	if mono <= 0 || o.mono0 == 0 {
		return time.Now()
	}
	return o.wall0.Add(time.Duration(mono - o.mono0))
}

func (o *observer) stepName(st *planv0.Step) string {
	if info, ok := o.steps[st]; ok {
		return info.name
	}
	return "unknown"
}

// dropped counts an arrival due inside the window that never started.
func (o *observer) dropped(ctx context.Context, scenario uint32) {
	if o == nil {
		return
	}
	o.reg.DroppedArrival(o.scenario(scenario))
	o.journey(ctx, scenario, export.OutcomeMissed, 0)
}

// miss accounts the scheduler's own misses, reported when it returns.
func (o *observer) miss(ctx context.Context, m scheduler.Miss) {
	if o == nil {
		return
	}
	switch m.Cause {
	case scheduler.CausePaused:
		o.journey(ctx, m.Arrival.Scenario, export.OutcomePaused, 0)
	case scheduler.CausePastEnd:
		// Outside the window: never due, not a journey outcome.
	default:
		o.dropped(ctx, m.Arrival.Scenario)
	}
}

func (o *observer) lag(nanos int64) {
	if o == nil {
		return
	}
	o.reg.SchedulerLag(nanos)
}

// request wraps one adapter call: the in-flight gauge and, with tracing on,
// a client span that is a child of the journey span. The traceparent the
// adapter sends names this span.
func (o *observer) request(ctx context.Context, kind string) (context.Context, func(*adapterv0.Outcome, error)) {
	if o == nil {
		return ctx, func(*adapterv0.Outcome, error) {}
	}
	o.reg.AddInFlight(1)
	if !o.pipe.Tracing() {
		return ctx, func(*adapterv0.Outcome, error) { o.reg.AddInFlight(-1) }
	}
	info := o.steps[stepOf(ctx)]
	name := kind
	if info.method != "" || info.urlTemplate != "" {
		name = strings.TrimSpace(info.method + " " + pathOf(info.urlTemplate))
	}
	attrs := []attribute.KeyValue{attribute.String("typhon.step", info.name), attribute.String("typhon.kind", kind)}
	if info.method != "" {
		attrs = append(attrs, attribute.String("http.request.method", info.method))
	}
	if info.urlTemplate != "" {
		attrs = append(attrs, attribute.String("url.template", info.urlTemplate))
	}
	ctx, end := o.pipe.StartRequest(ctx, name, attrs...)
	return ctx, func(out *adapterv0.Outcome, err error) {
		o.reg.AddInFlight(-1)
		ok := err == nil && out.GetStatus() == adapterv0.Status_OK
		class := out.GetErrorClass()
		if err != nil && class == "" {
			class = "adapter"
		}
		end(export.StatusLabel(out.GetNativeCode(), ok), class, ok, pfotel.PhaseAttributes(out.GetPhasesNano())...)
	}
}

func stepOf(ctx context.Context) *planv0.Step {
	if m := opmeta.From(ctx); m != nil {
		return m.Step
	}
	return nil
}

func pathOf(tmpl string) string {
	if u, err := url.Parse(tmpl); err == nil && u.Host != "" {
		if u.Path == "" {
			return "/"
		}
		return u.Path
	}
	return tmpl
}

// finish ends the run's sinks: final OTLP counter push is the caller's; the
// raw output is drained and closed (its drops become the
// requests_out.dropped counter), remote-write makes its final push, and
// /metrics lingers. It returns a channel that closes once /metrics stops.
func (o *observer) finish(ctx context.Context, rec *record.Recorder) <-chan struct{} {
	if o == nil {
		return closedChan()
	}
	var done <-chan struct{}
	o.once.Do(func() {
		o.stopTicker()
		if o.raw != nil {
			if err := o.raw.Close(); err != nil && o.status != nil {
				fmt.Fprintf(o.status, "warning: --out-requests: %v\n", err)
			}
			if n := o.raw.Dropped(); n > 0 {
				rec.Add("requests_out.dropped", n)
				if o.status != nil {
					fmt.Fprintf(o.status, "warning: --out-requests dropped %d rows: the writer fell behind\n", n)
				}
			}
		}
		if o.rw != nil {
			o.rw.Stop(ctx)
			if p, f := o.rw.Stats(); f > 0 && o.status != nil {
				fmt.Fprintf(o.status, "warning: remote-write: %d of %d pushes failed\n", f, p)
			}
		}
		if o.srv != nil {
			o.srv.CloseAfter(context.Background(), o.linger)
			done = o.srv.Done()
		}
	})
	if done == nil {
		return closedChan()
	}
	return done
}

// abort releases everything when the run returns early with an error.
func (o *observer) abort() {
	if o == nil {
		return
	}
	o.once.Do(func() {
		o.stopTicker()
		o.raw.Close()
		if o.rw != nil {
			o.rw.Stop(context.Background())
		}
		o.srv.Close()
	})
}

func (o *observer) stopTicker() {
	select {
	case <-o.stopLoop:
	default:
		close(o.stopLoop)
	}
	if o.pipe != nil {
		<-o.loopDone
	}
}

func closedChan() <-chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}

// declareSteps pre-creates the request series of scenario i's op steps.
//
// A step is declared with HTTP statuses only when the HTTP adapter serves
// it: an HTTP method kind on no plan-declared (sidecar) adapter. A sidecar
// with a get or delete kind reports its own codes, so a "200" series there
// would be a phantom that never moves.
func (o *observer) declareSteps(plan *planv0.Plan, i int, scenario string, sidecars map[uint32]bool) {
	steps := plan.GetSteps()
	begin, end := scenarioRange(plan, i)
	seen := map[string]bool{}
	for k := begin; k < end && k < len(steps); k++ {
		st := steps[k]
		if st.GetOpcode() != planv0.Opcode_OP || st.GetMetricId() == 0 {
			continue
		}
		name := o.stepName(st)
		if seen[name] {
			continue
		}
		seen[name] = true
		http := httpMethods[strings.ToLower(st.GetKind())] && !sidecars[st.GetAdapterId()]
		o.reg.DeclareStep(scenario, name, http)
	}
}

// sidecarIDs are the adapter ids of the plan's declared (sidecar)
// adapters, whose ops never reach the HTTP adapter.
func sidecarIDs(plan *planv0.Plan) map[uint32]bool {
	decl, err := extadapter.FromPlan(plan)
	if err != nil || len(decl) == 0 {
		return nil
	}
	ids := make(map[uint32]bool, len(decl))
	for _, d := range decl {
		ids[d.ID] = true
	}
	return ids
}

// httpMethods are the op kinds the HTTP adapter serves.
var httpMethods = map[string]bool{"get": true, "post": true, "put": true, "patch": true, "delete": true, "head": true, "options": true}

// scenarioRange is the [begin, end) step range of scenario i: from its entry
// step to the next scenario's entry step.
func scenarioRange(plan *planv0.Plan, i int) (begin, end int) {
	scens := plan.GetScenarios()
	begin = int(scens[i].GetEntryStep())
	end = len(plan.GetSteps())
	for j, other := range scens {
		if e := int(other.GetEntryStep()); j != i && e > begin && e < end {
			end = e
		}
	}
	return begin, end
}

// scenarioChecks lists each scenario's soft check names, in step order and
// without repeats, so their counters can be declared before the first
// journey.
func scenarioChecks(plan *planv0.Plan) [][]string {
	steps := plan.GetSteps()
	out := make([][]string, len(plan.GetScenarios()))
	for i := range out {
		begin, end := scenarioRange(plan, i)
		seen := map[string]bool{}
		for k := begin; k < end && k < len(steps); k++ {
			if n, ok := strings.CutPrefix(steps[k].GetKind(), interp.CheckKindPrefix); ok && !seen[n] {
				seen[n] = true
				out[i] = append(out[i], n)
			}
		}
	}
	return out
}

// scenarioNames names each scenario from the plan metrics bound to its
// steps (the plan keeps no scenario names of its own). A scenario's steps
// run from its entry step to the next scenario's; one without a bound
// metric is "scenario_<index>".
func scenarioNames(plan *planv0.Plan) []string {
	scens := plan.GetScenarios()
	steps := plan.GetSteps()
	metrics := plan.GetMetrics()
	out := make([]string, len(scens))
	for i := range scens {
		out[i] = "scenario_" + strconv.Itoa(i)
		begin, end := scenarioRange(plan, i)
		for k := begin; k < end && k < len(steps); k++ {
			id := steps[k].GetMetricId()
			if id > 0 && int(id) <= len(metrics) && metrics[id-1].GetScenario() != "" {
				out[i] = metrics[id-1].GetScenario()
				break
			}
		}
	}
	return out
}

// stepInfos labels every op step: the step name of the plan metric bound
// to it, or step_<index>; and, for spans, the method and URL template from
// its request template with each variable shown as {var}.
func stepInfos(plan *planv0.Plan) map[*planv0.Step]stepInfo {
	out := make(map[*planv0.Step]stepInfo, len(plan.GetSteps()))
	metrics := plan.GetMetrics()
	for i, st := range plan.GetSteps() {
		if st == nil {
			continue
		}
		info := stepInfo{name: "step_" + strconv.Itoa(i)}
		if id := st.GetMetricId(); id > 0 && int(id) <= len(metrics) && metrics[id-1].GetStep() != "" {
			info.name = metrics[id-1].GetStep()
		}
		if tid := int(st.GetTemplateId()); tid < len(plan.GetTemplates()) {
			info.method, info.urlTemplate = templateTarget(plan.GetTemplates()[tid])
		}
		out[st] = info
	}
	return out
}

func templateTarget(t *planv0.Template) (method, urlTemplate string) {
	if t == nil {
		return "", ""
	}
	var b strings.Builder
	for _, seg := range t.GetSegments() {
		switch part := seg.GetPart().(type) {
		case *planv0.TemplateSegment_Literal:
			b.Write(part.Literal)
		case *planv0.TemplateSegment_Slot:
			b.WriteString("{var}")
		}
	}
	var doc struct {
		Method string `json:"method"`
		URL    string `json:"url"`
	}
	if json.Unmarshal([]byte(b.String()), &doc) != nil {
		return "", ""
	}
	return strings.ToUpper(doc.Method), stripURLSecrets(doc.URL)
}

// stripURLSecrets drops the user info, query and fragment of a URL
// template, which may carry credentials, and keeps scheme, host and path.
// It works on the string: a slot in the host makes url.Parse fail.
func stripURLSecrets(s string) string {
	if i := strings.IndexAny(s, "?#"); i >= 0 {
		s = s[:i]
	}
	if i := strings.Index(s, "://"); i >= 0 {
		rest := s[i+3:]
		end := strings.IndexByte(rest, '/')
		if end < 0 {
			end = len(rest)
		}
		if at := strings.LastIndexByte(rest[:end], '@'); at >= 0 {
			s = s[:i+3] + rest[at+1:]
		}
	}
	return s
}

// journeyOutcome names a finished journey's outcome label.
func journeyOutcome(ok, interrupted bool) string {
	switch {
	case ok:
		return export.OutcomeCompleted
	case interrupted:
		return export.OutcomeInterrupted
	}
	return export.OutcomeFailed
}

// writeSummaryJSON adds summary.json (summary/v1) next to the bundle. It is
// derived from the bundle's own files, so it is not listed in the manifest;
// a failure is reported but does not fail the run.
func writeSummaryJSON(dir string, status io.Writer) {
	s, err := summary.FromEvidenceDir(dir)
	if err == nil {
		err = summary.Write(dir, s)
	}
	if err != nil && status != nil {
		fmt.Fprintf(status, "warning: summary.json: %v\n", err)
	}
}
