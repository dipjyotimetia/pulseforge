// Package export is typhon's live metric surface: a lock-light registry
// the run feeds on its hot path, rendered as the Prometheus text exposition
// format at /metrics, pushed with Prometheus remote-write, and mirrored into
// the machine-readable per-request output.
//
// Metric names and labels follow the shared contract (docs/observability.md):
//
//	typhon_requests_total{run,scenario,step,status,error_class,worker}  counter
//	typhon_request_duration_seconds{run,scenario,step,worker}           histogram
//	typhon_request_phase_seconds{run,scenario,step,phase,worker}        histogram
//	typhon_journeys_total{run,scenario,outcome,worker}                  counter
//	typhon_vus{run,scenario,worker}                                     gauge
//	typhon_users{run,scenario,worker}                                   gauge
//	typhon_in_flight{run,worker}                                        gauge
//	typhon_data_sent_bytes_total{run,scenario,worker}                   counter
//	typhon_data_received_bytes_total{run,scenario,worker}               counter
//	typhon_dropped_arrivals_total{run,scenario,worker}                  counter
//	typhon_scheduler_lag_seconds{run,worker}                            histogram
//	typhon_journey_duration_seconds{run,scenario,worker}                histogram
//	typhon_checks_total{run,scenario,check,result,worker}               counter
//	typhon_run_info{run,plan,version,worker}                            gauge (1)
//	typhon_run_start_timestamp_seconds{run,worker}                      gauge
//
// The phase label takes the canonical phase names (engine/opmeta.Phases)
// plus at most opmeta.MaxPhaseNames distinct names in all; the run enforces
// the cap before it feeds the registry. With tracing on, the request
// duration buckets carry trace_id exemplars, exposed only when a scrape
// negotiates OpenMetrics (see Handler).
package export

import (
	"cmp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/syncmap"
)

// DurationBuckets are the request-duration histogram's upper bounds in
// seconds: 250us to 300s, at most about 1.33x apart up to 5s. The 120s
// and 300s bounds hold requests slower than the default 60s op timeout
// (a step's own timeout, a request cut off at the hard end), which would
// otherwise only show in +Inf.
// histogram_quantile interpolates linearly inside a bucket, so its error is
// bounded by the bucket's width: the earlier 1-2.5-5-7.5-10 ladder put a
// true p95 of 12ms anywhere in 10-25ms and was off by 19% on average (up
// to 106%) on lognormal latencies; these bounds are off by 2.5% on average
// (up to 21%, for a very narrow spread near 1ms), at about 2.4 times the
// series (TestDurationBucketsQuantileError). Every earlier bound is kept,
// so queries and Apdex thresholds on them still work.
var DurationBuckets = []float64{
	0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.0025, 0.003, 0.004,
	0.005, 0.006, 0.0075, 0.01, 0.0125, 0.015, 0.02, 0.025, 0.03, 0.04,
	0.05, 0.06, 0.075, 0.1, 0.125, 0.15, 0.2, 0.25, 0.3, 0.4, 0.5, 0.6,
	0.75, 1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10, 15, 20, 30, 60, 120, 300,
}

// PhaseBuckets are the request-phase histogram's upper bounds in seconds.
// Connection setup and pool waits are usually well under a millisecond,
// and a phase reused from a warm connection is 0, so they start at 10us
// before joining DurationBuckets: with a 250us first bound,
// histogram_quantile would put every sub-millisecond p95 near 1ms.
var PhaseBuckets = append([]float64{
	0.00001, 0.000025, 0.00005, 0.0001,
}, DurationBuckets...)

// LagBuckets are the scheduler-lag histogram's upper bounds in seconds.
// Lag is normally well under a millisecond, so they start at 50us. The
// default validity gate is p99 <= 2ms, so 1.5ms, 2ms and 3ms are bounds of
// their own: histogram_quantile interpolates within a bucket, and a bucket
// edge at the gate makes "p99 over 2ms" exact rather than an estimate
// spread over 1-2.5ms.
var LagBuckets = []float64{
	0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0015, 0.002, 0.003, 0.005, 0.01,
	0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// JourneyBuckets are the journey-duration histogram's upper bounds in
// seconds. A journey is several requests plus think time, so they reach
// further than DurationBuckets.
var JourneyBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600,
}

// MaxChecks bounds the distinct check names one registry exports. Check
// names come from the plan, so a real plan stays far below it; past it,
// further names are counted under OverflowCheck.
const MaxChecks = 256

// OverflowCheck is the check label of checks past MaxChecks.
const OverflowCheck = "_other"

// Check results for typhon_checks_total.
const (
	CheckPass = "pass"
	CheckFail = "fail"
)

// Journey outcomes for typhon_journeys_total.
const (
	OutcomeCompleted   = "completed"
	OutcomeFailed      = "failed"
	OutcomeInterrupted = "interrupted"
	OutcomeMissed      = "missed"
	OutcomePaused      = "paused"
)

// Outcomes lists every journey outcome, in exposition order.
var Outcomes = []string{OutcomeCompleted, OutcomeFailed, OutcomeInterrupted, OutcomeMissed, OutcomePaused}

// Metric family names.
const (
	NameRequests      = "typhon_requests_total"
	NameDuration      = "typhon_request_duration_seconds"
	NamePhase         = "typhon_request_phase_seconds"
	NameJourneys      = "typhon_journeys_total"
	NameVUs           = "typhon_vus"
	NameUsers         = "typhon_users"
	NameInFlight      = "typhon_in_flight"
	NameBytesSent     = "typhon_data_sent_bytes_total"
	NameBytesReceived = "typhon_data_received_bytes_total"
	NameDropped       = "typhon_dropped_arrivals_total"
	NameSchedulerLag  = "typhon_scheduler_lag_seconds"
	NameJourneyDur    = "typhon_journey_duration_seconds"
	NameChecks        = "typhon_checks_total"
	NameRunInfo       = "typhon_run_info"
	NameRunStart      = "typhon_run_start_timestamp_seconds"
)

// Names lists every metric family the registry exports, in exposition
// order. Monitoring assets are checked against it.
var Names = []string{
	NameRequests, NameDuration, NamePhase, NameJourneys, NameJourneyDur, NameChecks,
	NameVUs, NameUsers, NameInFlight, NameBytesSent, NameBytesReceived, NameDropped,
	NameSchedulerLag, NameRunInfo, NameRunStart,
}

// Histograms names the families that are histograms (exported as _bucket,
// _sum and _count series).
var Histograms = map[string]bool{NameDuration: true, NamePhase: true, NameJourneyDur: true, NameSchedulerLag: true}

// LocalWorker is the worker label of a standalone run.
const LocalWorker = "local"

// Request is one completed operation as the registry and the raw output see it.
type Request struct {
	Scenario   string
	Step       string
	Status     string // protocol status ("200", "14") or "ok"/"error" when there is none
	ErrorClass string // "" when the op succeeded
	// LatencyNanos is intended-to-completed latency. Negative means the op
	// has no latency (it never completed) and only the counter moves.
	LatencyNanos int64
	BytesSent    int64
	BytesRecv    int64
	// Phases, when not nil, are recorded like ObservePhases. The run's hot
	// path calls ObservePhases instead: a pointer held here makes the
	// caller's value escape to the heap.
	Phases *opmeta.PhaseSet
	// TraceID is the op's trace, kept as the exemplar of its latency
	// bucket. All zero (tracing off) records no exemplar.
	TraceID [16]byte
}

type reqKey struct{ scenario, step, status, errClass string }
type stepKey struct{ scenario, step string }
type journeyKey struct{ scenario, outcome string }
type checkKey struct {
	scenario, check string
	pass            bool
}

// RunInfo describes the run for typhon_run_info and
// typhon_run_start_timestamp_seconds.
type RunInfo struct {
	Plan    string // plan name
	Version string // typhon version; empty uses BuildVersion
	Start   time.Time
}

// BuildVersion is the module version Go recorded in the binary, or "dev".
func BuildVersion() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "dev"
}

// Registry holds one process's live metrics for one run. All methods are
// safe for concurrent use; the hot path is a concurrent map lookup plus atomics.
type Registry struct {
	run, worker string

	requests syncmap.Map[reqKey, *atomic.Uint64]
	duration syncmap.Map[stepKey, *Histogram]
	journeys syncmap.Map[journeyKey, *atomic.Uint64]
	vus      syncmap.Map[string, *atomic.Int64] // by scenario
	users    syncmap.Map[string, *atomic.Int64] // by scenario
	phases   syncmap.Map[stepKey, *stepPhases]
	bytes    syncmap.Map[string, *byteCounters]  // by scenario
	dropped  syncmap.Map[string, *atomic.Uint64] // by scenario
	jdur     syncmap.Map[string, *Histogram]     // by scenario
	checks   syncmap.Map[checkKey, *atomic.Uint64]

	checkMu    sync.Mutex
	checkNames map[string]bool // distinct check names, for MaxChecks

	info atomic.Pointer[RunInfo]

	inFlight atomic.Int64
	sent     atomic.Uint64
	recv     atomic.Uint64
	lag      *Histogram
}

// NewRegistry returns an empty registry. An empty worker means "local".
func NewRegistry(run, worker string) *Registry {
	if worker == "" {
		worker = LocalWorker
	}
	return &Registry{run: run, worker: worker, lag: NewHistogram(LagBuckets), checkNames: map[string]bool{}}
}

// SetRunInfo sets the plan name, version and start time exported as
// typhon_run_info and typhon_run_start_timestamp_seconds.
func (r *Registry) SetRunInfo(info RunInfo) {
	if r == nil {
		return
	}
	if info.Version == "" {
		info.Version = BuildVersion()
	}
	r.info.Store(&info)
}

// Run is the run label.
func (r *Registry) Run() string { return r.run }

// Worker is the worker label.
func (r *Registry) Worker() string { return r.worker }

// SetLabels changes the run and worker labels. Call it before the run starts
// feeding the registry (a worker learns its id only after registering).
func (r *Registry) SetLabels(run, worker string) {
	if r == nil {
		return
	}
	if worker == "" {
		worker = LocalWorker
	}
	r.run, r.worker = run, worker
}

// Declare pre-creates the zero-valued per-scenario series (journeys by
// outcome, vus, dropped arrivals, bytes) so dashboards see them before the
// first event.
func (r *Registry) Declare(scenarios ...string) {
	if r == nil {
		return
	}
	for _, s := range scenarios {
		for _, o := range Outcomes {
			r.journeyCounter(s, o)
		}
		r.vuGauge(s)
		r.userGauge(s)
		r.droppedCounter(s)
		r.byteCounter(s)
	}
}

// DeclaredErrorClasses are the error classes DeclareStep pre-creates for
// every op step, with status "error" (a failure with no protocol status):
// the generic classes the engine and the built-in adapters report.
var DeclaredErrorClasses = []string{"error", "timeout", "transport", "socket", "cancelled", "cut_off"}

// DeclaredHTTPErrorStatuses are the HTTP statuses DeclareStep pre-creates
// for an HTTP step, with error class http_status: the common 5xx, rate
// limiting (429) and the client errors a broken token or route gives
// (401, 403, 404).
var DeclaredHTTPErrorStatuses = []string{"401", "403", "404", "429", "500", "502", "503", "504"}

// DeclareStep pre-creates one op step's typhon_requests_total series at
// zero: success ("200" for an HTTP step, else "ok"), the generic error
// classes, and for an HTTP step the common error statuses. A counter series
// that first appears at 1 is invisible to rate() and increase() for its
// first scrape, so the first error burst of a run would not show on a
// dashboard or fire an alert. That is at most 15 series a step.
func (r *Registry) DeclareStep(scenario, step string, http bool) {
	if r == nil {
		return
	}
	ok := "ok"
	if http {
		ok = "200"
		for _, st := range DeclaredHTTPErrorStatuses {
			loadOr(&r.requests, reqKey{scenario, step, st, "http_status"}, newU64)
		}
	}
	loadOr(&r.requests, reqKey{scenario, step, ok, ""}, newU64)
	for _, c := range DeclaredErrorClasses {
		loadOr(&r.requests, reqKey{scenario, step, "error", c}, newU64)
	}
}

func loadOr[K comparable, V any](m *syncmap.Map[K, *V], k K, mk func() *V) *V {
	if v, ok := m.Load(k); ok {
		return v
	}
	v, _ := m.LoadOrStore(k, mk())
	return v
}

func newU64() *atomic.Uint64     { return new(atomic.Uint64) }
func newJourneyHist() *Histogram { return NewHistogram(JourneyBuckets) }
func newI64() *atomic.Int64      { return new(atomic.Int64) }

func (r *Registry) journeyCounter(scenario, outcome string) *atomic.Uint64 {
	return loadOr(&r.journeys, journeyKey{scenario, outcome}, newU64)
}

func (r *Registry) vuGauge(scenario string) *atomic.Int64 {
	return loadOr(&r.vus, scenario, newI64)
}

func (r *Registry) userGauge(scenario string) *atomic.Int64 {
	return loadOr(&r.users, scenario, newI64)
}

func (r *Registry) droppedCounter(scenario string) *atomic.Uint64 {
	return loadOr(&r.dropped, scenario, newU64)
}

// byteCounters are one scenario's data sent and received.
type byteCounters struct{ sent, recv atomic.Uint64 }

func newByteCounters() *byteCounters { return new(byteCounters) }

func (r *Registry) byteCounter(scenario string) *byteCounters {
	return loadOr(&r.bytes, scenario, newByteCounters)
}

// stepPhases are one step's phase histograms: canonical phases by index,
// created on first use, and extra names in a small locked map.
type stepPhases struct {
	canon [opmeta.NumPhases]atomic.Pointer[Histogram]
	mu    sync.Mutex
	extra map[string]*Histogram
}

func newStepPhases() *stepPhases { return new(stepPhases) }

func (p *stepPhases) observe(ps *opmeta.PhaseSet) {
	for i := range opmeta.NumPhases {
		if !ps.Has(i) {
			continue
		}
		h := p.canon[i].Load()
		if h == nil {
			p.canon[i].CompareAndSwap(nil, NewHistogram(PhaseBuckets))
			h = p.canon[i].Load()
		}
		h.Observe(ps.Nanos[i])
	}
	if len(ps.Extra) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.extra == nil {
		p.extra = map[string]*Histogram{}
	}
	for _, x := range ps.Extra {
		h := p.extra[x.Name]
		if h == nil {
			h = NewHistogram(PhaseBuckets)
			p.extra[x.Name] = h
		}
		h.Observe(x.Nanos)
	}
}

// each calls fn for every phase histogram of the step.
func (p *stepPhases) each(fn func(phase string, h *Histogram)) {
	for i := range opmeta.NumPhases {
		if h := p.canon[i].Load(); h != nil {
			fn(opmeta.Phases[i], h)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for name, h := range p.extra {
		fn(name, h)
	}
}

func newDurationHist() *Histogram { return NewHistogram(DurationBuckets).withExemplars() }

// ObserveRequest counts one operation, records its latency (with its trace
// as the bucket's exemplar) and its bytes.
func (r *Registry) ObserveRequest(q Request) {
	if r == nil {
		return
	}
	loadOr(&r.requests, reqKey{q.Scenario, q.Step, q.Status, q.ErrorClass}, newU64).Add(1)
	if q.LatencyNanos >= 0 {
		h := loadOr(&r.duration, stepKey{q.Scenario, q.Step}, newDurationHist)
		if q.TraceID != ([16]byte{}) {
			h.ObserveExemplar(q.LatencyNanos, q.TraceID, time.Now())
		} else {
			h.Observe(q.LatencyNanos)
		}
	}
	if q.Phases != nil {
		r.ObservePhases(q.Scenario, q.Step, q.Phases)
	}
	r.AddBytes(q.Scenario, q.BytesSent, q.BytesRecv)
}

// ObservePhases records one operation's phases in
// typhon_request_phase_seconds. A nil or empty set records nothing.
func (r *Registry) ObservePhases(scenario, step string, ps *opmeta.PhaseSet) {
	if r == nil || ps == nil || ps.Empty() {
		return
	}
	loadOr(&r.phases, stepKey{scenario, step}, newStepPhases).observe(ps)
}

// AddBytes adds to a scenario's data sent and received counters.
func (r *Registry) AddBytes(scenario string, sent, recv int64) {
	if r == nil || (sent <= 0 && recv <= 0) {
		return
	}
	c := r.byteCounter(scenario)
	if sent > 0 {
		c.sent.Add(uint64(sent))
		r.sent.Add(uint64(sent))
	}
	if recv > 0 {
		c.recv.Add(uint64(recv))
		r.recv.Add(uint64(recv))
	}
}

// Journey counts one journey outcome.
func (r *Registry) Journey(scenario, outcome string) {
	if r == nil {
		return
	}
	r.journeyCounter(scenario, outcome).Add(1)
}

// ObserveJourney records one journey's duration, from its intended start to
// its end, in typhon_journey_duration_seconds.
func (r *Registry) ObserveJourney(scenario string, nanos int64) {
	if r == nil {
		return
	}
	loadOr(&r.jdur, scenario, newJourneyHist).Observe(nanos)
}

// DeclareChecks pre-creates a scenario's check counters at zero, for both
// results, so rate() sees the first failure and dashboards list every check
// from the start.
func (r *Registry) DeclareChecks(scenario string, checks ...string) {
	if r == nil {
		return
	}
	for _, c := range checks {
		c = r.checkName(c)
		loadOr(&r.checks, checkKey{scenario, c, true}, newU64)
		loadOr(&r.checks, checkKey{scenario, c, false}, newU64)
	}
}

// Check counts one soft check outcome.
func (r *Registry) Check(scenario, check string, pass bool) {
	if r == nil {
		return
	}
	k := checkKey{scenario, check, pass}
	if v, ok := r.checks.Load(k); ok {
		v.Add(1)
		return
	}
	k.check = r.checkName(check)
	loadOr(&r.checks, k, newU64).Add(1)
}

// checkName admits a new check name, or maps it to OverflowCheck once
// MaxChecks distinct names are in use.
func (r *Registry) checkName(name string) string {
	r.checkMu.Lock()
	defer r.checkMu.Unlock()
	if r.checkNames[name] {
		return name
	}
	if len(r.checkNames) >= MaxChecks {
		return OverflowCheck
	}
	r.checkNames[name] = true
	return name
}

// AddVUs moves the active virtual-user gauge of a scenario.
func (r *Registry) AddVUs(scenario string, delta int64) {
	if r == nil {
		return
	}
	r.vuGauge(scenario).Add(delta)
}

// AddUsers moves a scenario's closed-loop user gauge: users started and
// within the scenario's user target, think time included. This is the
// summary's "VUs"; AddVUs counts journeys executing.
func (r *Registry) AddUsers(scenario string, delta int64) {
	if r == nil {
		return
	}
	r.userGauge(scenario).Add(delta)
}

// AddInFlight moves the in-flight operation gauge.
func (r *Registry) AddInFlight(delta int64) {
	if r == nil {
		return
	}
	r.inFlight.Add(delta)
}

// InFlight is the number of operations awaiting a response.
func (r *Registry) InFlight() int64 {
	if r == nil {
		return 0
	}
	return r.inFlight.Load()
}

// DroppedArrival counts an arrival the run could not start.
func (r *Registry) DroppedArrival(scenario string) {
	if r == nil {
		return
	}
	r.droppedCounter(scenario).Add(1)
}

// SchedulerLag records how late the scheduler dispatched an arrival.
func (r *Registry) SchedulerLag(nanos int64) {
	if r == nil {
		return
	}
	r.lag.Observe(nanos)
}

// Bytes reports the data sent and received so far, over every scenario.
func (r *Registry) Bytes() (sent, recv uint64) {
	if r == nil {
		return 0, 0
	}
	return r.sent.Load(), r.recv.Load()
}

// Histogram is a classic cumulative-bucket histogram over nanosecond
// observations, exposed in seconds.
type Histogram struct {
	bounds []float64       // upper bounds in seconds, ascending
	nanos  []int64         // bounds in nanoseconds, for the hot path
	counts []atomic.Uint64 // per bucket, not cumulative; last is +Inf
	sum    atomic.Int64    // nanoseconds
	// exemplars holds the latest exemplar of each bucket (same indexing as
	// counts); nil for a histogram that keeps none.
	exemplars []atomic.Pointer[Exemplar]
}

// Exemplar is the trace of one observation, shown next to the bucket it
// fell in when the scrape negotiates OpenMetrics.
type Exemplar struct {
	TraceID [16]byte
	Value   float64 // seconds
	Time    time.Time
}

func (h *Histogram) withExemplars() *Histogram {
	h.exemplars = make([]atomic.Pointer[Exemplar], len(h.counts))
	return h
}

// NewHistogram returns a histogram with the given upper bounds in seconds.
func NewHistogram(bounds []float64) *Histogram {
	h := &Histogram{bounds: bounds, nanos: make([]int64, len(bounds)), counts: make([]atomic.Uint64, len(bounds)+1)}
	for i, b := range bounds {
		h.nanos[i] = int64(b * 1e9)
	}
	return h
}

// Observe records one value in nanoseconds. Negative values count as zero.
func (h *Histogram) Observe(nanos int64) {
	h.observe(nanos)
}

func (h *Histogram) observe(nanos int64) (bucket int, clamped int64) {
	if nanos < 0 {
		nanos = 0
	}
	i, _ := slices.BinarySearch(h.nanos, nanos)
	h.counts[i].Add(1)
	h.sum.Add(nanos)
	return i, nanos
}

// ObserveExemplar records one value like Observe and, on a histogram that
// keeps exemplars, makes traceID the exemplar of its bucket (the latest
// observation wins).
func (h *Histogram) ObserveExemplar(nanos int64, traceID [16]byte, at time.Time) {
	i, v := h.observe(nanos)
	if h.exemplars == nil {
		return
	}
	h.exemplars[i].Store(&Exemplar{TraceID: traceID, Value: float64(v) / 1e9, Time: at})
}

// HistSnapshot is a consistent-enough read of a histogram: Cumulative[i]
// counts observations <= Bounds[i]; Count is the +Inf bucket.
type HistSnapshot struct {
	Bounds     []float64
	Cumulative []uint64
	Count      uint64
	Sum        float64 // seconds
	// Exemplars, when not nil, has one entry per bucket (the last one is
	// +Inf); an entry is nil when its bucket has none.
	Exemplars []*Exemplar
}

// Snapshot reads the histogram. Count is derived from the buckets so the
// +Inf bucket always equals _count.
func (h *Histogram) Snapshot() HistSnapshot {
	s := HistSnapshot{Bounds: h.bounds, Cumulative: make([]uint64, len(h.bounds))}
	var acc uint64
	for i := range h.bounds {
		acc += h.counts[i].Load()
		s.Cumulative[i] = acc
	}
	acc += h.counts[len(h.bounds)].Load()
	s.Count = acc
	s.Sum = float64(h.sum.Load()) / 1e9
	if h.exemplars != nil {
		s.Exemplars = make([]*Exemplar, len(h.exemplars))
		for i := range h.exemplars {
			s.Exemplars[i] = h.exemplars[i].Load()
		}
	}
	return s
}

// Label is one label pair.
type Label struct{ Name, Value string }

// Sample is one counter or gauge series.
type Sample struct {
	Labels []Label
	Value  float64
}

// HistSample is one histogram series.
type HistSample struct {
	Labels []Label
	HistSnapshot
}

// Family is a metric family: one name, help text, type and its series.
type Family struct {
	Name    string
	Help    string
	Type    string // counter, gauge or histogram
	Samples []Sample
	Hists   []HistSample
}

// Gather reads every family in a fixed order with series sorted by labels.
func (r *Registry) Gather() []Family {
	if r == nil {
		return nil
	}
	base := func(extra ...Label) []Label {
		out := make([]Label, 0, len(extra)+2)
		out = append(out, Label{"run", r.run})
		out = append(out, extra...)
		out = append(out, Label{"worker", r.worker})
		return out
	}
	var fams []Family

	req := Family{Name: NameRequests, Type: "counter", Help: "Operations sent, by scenario, step, protocol status and error class."}
	r.requests.Range(func(key reqKey, v *atomic.Uint64) bool {
		req.Samples = append(req.Samples, Sample{
			Labels: base(Label{"scenario", key.scenario}, Label{"step", key.step}, Label{"status", key.status}, Label{"error_class", key.errClass}),
			Value:  float64(v.Load()),
		})
		return true
	})
	sortSamples(req.Samples)
	fams = append(fams, req)

	dur := Family{Name: NameDuration, Type: "histogram", Help: "Intended-to-completed operation latency in seconds (coordinated-omission corrected)."}
	r.duration.Range(func(key stepKey, v *Histogram) bool {
		dur.Hists = append(dur.Hists, HistSample{
			Labels:       base(Label{"scenario", key.scenario}, Label{"step", key.step}),
			HistSnapshot: v.Snapshot(),
		})
		return true
	})
	slices.SortFunc(dur.Hists, func(a, b HistSample) int { return labelsCompare(a.Labels, b.Labels) })
	fams = append(fams, dur)

	ph := Family{Name: NamePhase, Type: "histogram", Help: "Time an operation spent in each phase (blocked, dns, connect, tls, sending, waiting, receiving, or a protocol-specific name), in seconds, as reported by the adapter."}
	r.phases.Range(func(key stepKey, v *stepPhases) bool {
		v.each(func(phase string, h *Histogram) {
			ph.Hists = append(ph.Hists, HistSample{
				Labels:       base(Label{"scenario", key.scenario}, Label{"step", key.step}, Label{"phase", phase}),
				HistSnapshot: h.Snapshot(),
			})
		})
		return true
	})
	slices.SortFunc(ph.Hists, func(a, b HistSample) int { return labelsCompare(a.Labels, b.Labels) })
	fams = append(fams, ph)

	jr := Family{Name: NameJourneys, Type: "counter", Help: "Journeys by outcome: completed, failed, interrupted (cut by the hard end), missed (never started), paused (skipped while paused)."}
	r.journeys.Range(func(key journeyKey, v *atomic.Uint64) bool {
		jr.Samples = append(jr.Samples, Sample{Labels: base(Label{"scenario", key.scenario}, Label{"outcome", key.outcome}), Value: float64(v.Load())})
		return true
	})
	sortSamples(jr.Samples)
	fams = append(fams, jr)

	jd := Family{Name: NameJourneyDur, Type: "histogram", Help: "Journey (iteration) duration from its intended start to its end, in seconds, for completed and failed journeys."}
	r.jdur.Range(func(k string, v *Histogram) bool {
		jd.Hists = append(jd.Hists, HistSample{Labels: base(Label{"scenario", k}), HistSnapshot: v.Snapshot()})
		return true
	})
	slices.SortFunc(jd.Hists, func(a, b HistSample) int { return labelsCompare(a.Labels, b.Labels) })
	fams = append(fams, jd)

	ck := Family{Name: NameChecks, Type: "counter", Help: "Soft check outcomes by scenario, check name and result (pass or fail)."}
	r.checks.Range(func(key checkKey, v *atomic.Uint64) bool {
		res := CheckFail
		if key.pass {
			res = CheckPass
		}
		ck.Samples = append(ck.Samples, Sample{Labels: base(Label{"scenario", key.scenario}, Label{"check", key.check}, Label{"result", res}), Value: float64(v.Load())})
		return true
	})
	sortSamples(ck.Samples)
	fams = append(fams, ck)

	vu := Family{Name: NameVUs, Type: "gauge", Help: "Virtual users (journeys) executing now, by scenario."}
	r.vus.Range(func(k string, v *atomic.Int64) bool {
		vu.Samples = append(vu.Samples, Sample{Labels: base(Label{"scenario", k}), Value: float64(v.Load())})
		return true
	})
	sortSamples(vu.Samples)
	fams = append(fams, vu)

	us := Family{Name: NameUsers, Type: "gauge", Help: "Closed-loop virtual users active now (started and within the user target, think time included), by scenario. Open-loop scenarios have none."}
	r.users.Range(func(k string, v *atomic.Int64) bool {
		us.Samples = append(us.Samples, Sample{Labels: base(Label{"scenario", k}), Value: float64(v.Load())})
		return true
	})
	sortSamples(us.Samples)
	fams = append(fams, us)

	fams = append(fams, Family{Name: NameInFlight, Type: "gauge", Help: "Operations sent and awaiting a response.", Samples: []Sample{{Labels: base(), Value: float64(r.inFlight.Load())}}})
	bs := Family{Name: NameBytesSent, Type: "counter", Help: "Request bytes sent (headers and body, as reported by the adapter), by scenario."}
	br := Family{Name: NameBytesReceived, Type: "counter", Help: "Response bytes received (headers and body, as reported by the adapter), by scenario."}
	r.bytes.Range(func(k string, c *byteCounters) bool {
		bs.Samples = append(bs.Samples, Sample{Labels: base(Label{"scenario", k}), Value: float64(c.sent.Load())})
		br.Samples = append(br.Samples, Sample{Labels: base(Label{"scenario", k}), Value: float64(c.recv.Load())})
		return true
	})
	sortSamples(bs.Samples)
	sortSamples(br.Samples)
	fams = append(fams, bs, br)

	dr := Family{Name: NameDropped, Type: "counter", Help: "Arrivals due inside the window that were never started (queue full, in-flight ceiling, cancelled)."}
	r.dropped.Range(func(k string, v *atomic.Uint64) bool {
		dr.Samples = append(dr.Samples, Sample{Labels: base(Label{"scenario", k}), Value: float64(v.Load())})
		return true
	})
	sortSamples(dr.Samples)
	fams = append(fams, dr)

	fams = append(fams, Family{Name: NameSchedulerLag, Type: "histogram", Help: "How late the scheduler dispatched each open-loop arrival, in seconds.",
		Hists: []HistSample{{Labels: base(), HistSnapshot: r.lag.Snapshot()}}})

	info := RunInfo{Version: BuildVersion()}
	if p := r.info.Load(); p != nil {
		info = *p
	}
	fams = append(fams, Family{Name: NameRunInfo, Type: "gauge", Help: "Always 1; labels name the run's plan and the typhon version.",
		Samples: []Sample{{Labels: base(Label{"plan", info.Plan}, Label{"version", info.Version}), Value: 1}}})
	if !info.Start.IsZero() {
		fams = append(fams, Family{Name: NameRunStart, Type: "gauge", Help: "When the run started, in seconds since the Unix epoch.",
			Samples: []Sample{{Labels: base(), Value: float64(info.Start.UnixNano()) / 1e9}}})
	}
	return fams
}

func sortSamples(s []Sample) {
	slices.SortFunc(s, func(a, b Sample) int { return labelsCompare(a.Labels, b.Labels) })
}

func labelsCompare(a, b []Label) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if c := strings.Compare(a[i].Value, b[i].Value); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

// StatusLabel is the status label for an op: its protocol code when it has
// one, otherwise "ok" or "error".
func StatusLabel(code int32, ok bool) string {
	if code != 0 {
		return strconv.Itoa(int(code))
	}
	if ok {
		return "ok"
	}
	return "error"
}
