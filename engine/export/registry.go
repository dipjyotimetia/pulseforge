// Package export is pulseforge's live metric surface: a lock-light registry
// the run feeds on its hot path, rendered as the Prometheus text exposition
// format at /metrics, pushed with Prometheus remote-write, and mirrored into
// the machine-readable per-request output.
//
// Metric names and labels follow the shared contract (docs/observability.md):
//
//	pulseforge_requests_total{run,scenario,step,status,error_class,worker}  counter
//	pulseforge_request_duration_seconds{run,scenario,step,worker}           histogram
//	pulseforge_journeys_total{run,scenario,outcome,worker}                  counter
//	pulseforge_vus{run,scenario,worker}                                     gauge
//	pulseforge_in_flight{run,worker}                                        gauge
//	pulseforge_data_sent_bytes_total{run,worker}                            counter
//	pulseforge_data_received_bytes_total{run,worker}                        counter
//	pulseforge_dropped_arrivals_total{run,scenario,worker}                  counter
//	pulseforge_scheduler_lag_seconds{run,worker}                            histogram
//	pulseforge_journey_duration_seconds{run,scenario,worker}                histogram
//	pulseforge_checks_total{run,scenario,check,result,worker}               counter
//	pulseforge_run_info{run,plan,version,worker}                            gauge (1)
//	pulseforge_run_start_timestamp_seconds{run,worker}                      gauge
package export

import (
	"runtime/debug"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// DurationBuckets are the request-duration histogram's upper bounds in
// seconds: roughly exponential from 1ms to 60s.
var DurationBuckets = []float64{
	0.001, 0.0025, 0.005, 0.0075, 0.01, 0.025, 0.05, 0.075,
	0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10, 30, 60,
}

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

// Check results for pulseforge_checks_total.
const (
	CheckPass = "pass"
	CheckFail = "fail"
)

// Journey outcomes for pulseforge_journeys_total.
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
	NameRequests      = "pulseforge_requests_total"
	NameDuration      = "pulseforge_request_duration_seconds"
	NameJourneys      = "pulseforge_journeys_total"
	NameVUs           = "pulseforge_vus"
	NameInFlight      = "pulseforge_in_flight"
	NameBytesSent     = "pulseforge_data_sent_bytes_total"
	NameBytesReceived = "pulseforge_data_received_bytes_total"
	NameDropped       = "pulseforge_dropped_arrivals_total"
	NameSchedulerLag  = "pulseforge_scheduler_lag_seconds"
	NameJourneyDur    = "pulseforge_journey_duration_seconds"
	NameChecks        = "pulseforge_checks_total"
	NameRunInfo       = "pulseforge_run_info"
	NameRunStart      = "pulseforge_run_start_timestamp_seconds"
)

// Names lists every metric family the registry exports, in exposition
// order. Monitoring assets are checked against it.
var Names = []string{
	NameRequests, NameDuration, NameJourneys, NameJourneyDur, NameChecks,
	NameVUs, NameInFlight, NameBytesSent, NameBytesReceived, NameDropped,
	NameSchedulerLag, NameRunInfo, NameRunStart,
}

// Histograms names the families that are histograms (exported as _bucket,
// _sum and _count series).
var Histograms = map[string]bool{NameDuration: true, NameJourneyDur: true, NameSchedulerLag: true}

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
}

type reqKey struct{ scenario, step, status, errClass string }
type stepKey struct{ scenario, step string }
type journeyKey struct{ scenario, outcome string }
type checkKey struct {
	scenario, check string
	pass            bool
}

// RunInfo describes the run for pulseforge_run_info and
// pulseforge_run_start_timestamp_seconds.
type RunInfo struct {
	Plan    string // plan name
	Version string // pulseforge version; empty uses BuildVersion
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
// safe for concurrent use; the hot path is a sync.Map lookup plus atomics.
type Registry struct {
	run, worker string

	requests sync.Map // reqKey -> *atomic.Uint64
	duration sync.Map // stepKey -> *Histogram
	journeys sync.Map // journeyKey -> *atomic.Uint64
	vus      sync.Map // scenario -> *atomic.Int64
	dropped  sync.Map // scenario -> *atomic.Uint64
	jdur     sync.Map // scenario -> *Histogram
	checks   sync.Map // checkKey -> *atomic.Uint64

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
// pulseforge_run_info and pulseforge_run_start_timestamp_seconds.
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
// outcome, vus, dropped arrivals) so dashboards see them before the first
// event.
func (r *Registry) Declare(scenarios ...string) {
	if r == nil {
		return
	}
	for _, s := range scenarios {
		for _, o := range Outcomes {
			r.journeyCounter(s, o)
		}
		r.vuGauge(s)
		r.droppedCounter(s)
	}
}

func loadOr[K comparable, V any](m *sync.Map, k K, mk func() *V) *V {
	if v, ok := m.Load(k); ok {
		return v.(*V)
	}
	v, _ := m.LoadOrStore(k, mk())
	return v.(*V)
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

func (r *Registry) droppedCounter(scenario string) *atomic.Uint64 {
	return loadOr(&r.dropped, scenario, newU64)
}

// ObserveRequest counts one operation, records its latency and its bytes.
func (r *Registry) ObserveRequest(q Request) {
	if r == nil {
		return
	}
	loadOr(&r.requests, reqKey{q.Scenario, q.Step, q.Status, q.ErrorClass}, newU64).Add(1)
	if q.LatencyNanos >= 0 {
		loadOr(&r.duration, stepKey{q.Scenario, q.Step}, func() *Histogram { return NewHistogram(DurationBuckets) }).Observe(q.LatencyNanos)
	}
	r.AddBytes(q.BytesSent, q.BytesRecv)
}

// AddBytes adds to the data sent and received counters.
func (r *Registry) AddBytes(sent, recv int64) {
	if r == nil {
		return
	}
	if sent > 0 {
		r.sent.Add(uint64(sent))
	}
	if recv > 0 {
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
// its end, in pulseforge_journey_duration_seconds.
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
		v.(*atomic.Uint64).Add(1)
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

// Bytes reports the data sent and received so far.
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
	if nanos < 0 {
		nanos = 0
	}
	i := sort.Search(len(h.nanos), func(i int) bool { return h.nanos[i] >= nanos })
	h.counts[i].Add(1)
	h.sum.Add(nanos)
}

// HistSnapshot is a consistent-enough read of a histogram: Cumulative[i]
// counts observations <= Bounds[i]; Count is the +Inf bucket.
type HistSnapshot struct {
	Bounds     []float64
	Cumulative []uint64
	Count      uint64
	Sum        float64 // seconds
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
	r.requests.Range(func(k, v any) bool {
		key := k.(reqKey)
		req.Samples = append(req.Samples, Sample{
			Labels: base(Label{"scenario", key.scenario}, Label{"step", key.step}, Label{"status", key.status}, Label{"error_class", key.errClass}),
			Value:  float64(v.(*atomic.Uint64).Load()),
		})
		return true
	})
	sortSamples(req.Samples)
	fams = append(fams, req)

	dur := Family{Name: NameDuration, Type: "histogram", Help: "Intended-to-completed operation latency in seconds (coordinated-omission corrected)."}
	r.duration.Range(func(k, v any) bool {
		key := k.(stepKey)
		dur.Hists = append(dur.Hists, HistSample{
			Labels:       base(Label{"scenario", key.scenario}, Label{"step", key.step}),
			HistSnapshot: v.(*Histogram).Snapshot(),
		})
		return true
	})
	sort.Slice(dur.Hists, func(i, j int) bool { return labelsLess(dur.Hists[i].Labels, dur.Hists[j].Labels) })
	fams = append(fams, dur)

	jr := Family{Name: NameJourneys, Type: "counter", Help: "Journeys by outcome: completed, failed, interrupted (cut by the hard end), missed (never started), paused (skipped while paused)."}
	r.journeys.Range(func(k, v any) bool {
		key := k.(journeyKey)
		jr.Samples = append(jr.Samples, Sample{Labels: base(Label{"scenario", key.scenario}, Label{"outcome", key.outcome}), Value: float64(v.(*atomic.Uint64).Load())})
		return true
	})
	sortSamples(jr.Samples)
	fams = append(fams, jr)

	jd := Family{Name: NameJourneyDur, Type: "histogram", Help: "Journey (iteration) duration from its intended start to its end, in seconds, for completed and failed journeys."}
	r.jdur.Range(func(k, v any) bool {
		jd.Hists = append(jd.Hists, HistSample{Labels: base(Label{"scenario", k.(string)}), HistSnapshot: v.(*Histogram).Snapshot()})
		return true
	})
	sort.Slice(jd.Hists, func(i, j int) bool { return labelsLess(jd.Hists[i].Labels, jd.Hists[j].Labels) })
	fams = append(fams, jd)

	ck := Family{Name: NameChecks, Type: "counter", Help: "Soft check outcomes by scenario, check name and result (pass or fail)."}
	r.checks.Range(func(k, v any) bool {
		key := k.(checkKey)
		res := CheckFail
		if key.pass {
			res = CheckPass
		}
		ck.Samples = append(ck.Samples, Sample{Labels: base(Label{"scenario", key.scenario}, Label{"check", key.check}, Label{"result", res}), Value: float64(v.(*atomic.Uint64).Load())})
		return true
	})
	sortSamples(ck.Samples)
	fams = append(fams, ck)

	vu := Family{Name: NameVUs, Type: "gauge", Help: "Virtual users (journeys) executing now, by scenario."}
	r.vus.Range(func(k, v any) bool {
		vu.Samples = append(vu.Samples, Sample{Labels: base(Label{"scenario", k.(string)}), Value: float64(v.(*atomic.Int64).Load())})
		return true
	})
	sortSamples(vu.Samples)
	fams = append(fams, vu)

	fams = append(fams,
		Family{Name: NameInFlight, Type: "gauge", Help: "Operations sent and awaiting a response.", Samples: []Sample{{Labels: base(), Value: float64(r.inFlight.Load())}}},
		Family{Name: NameBytesSent, Type: "counter", Help: "Request bytes sent (headers and body, as reported by the adapter).", Samples: []Sample{{Labels: base(), Value: float64(r.sent.Load())}}},
		Family{Name: NameBytesReceived, Type: "counter", Help: "Response bytes received (headers and body, as reported by the adapter).", Samples: []Sample{{Labels: base(), Value: float64(r.recv.Load())}}},
	)

	dr := Family{Name: NameDropped, Type: "counter", Help: "Arrivals due inside the window that were never started (queue full, in-flight ceiling, cancelled)."}
	r.dropped.Range(func(k, v any) bool {
		dr.Samples = append(dr.Samples, Sample{Labels: base(Label{"scenario", k.(string)}), Value: float64(v.(*atomic.Uint64).Load())})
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
	fams = append(fams, Family{Name: NameRunInfo, Type: "gauge", Help: "Always 1; labels name the run's plan and the pulseforge version.",
		Samples: []Sample{{Labels: base(Label{"plan", info.Plan}, Label{"version", info.Version}), Value: 1}}})
	if !info.Start.IsZero() {
		fams = append(fams, Family{Name: NameRunStart, Type: "gauge", Help: "When the run started, in seconds since the Unix epoch.",
			Samples: []Sample{{Labels: base(), Value: float64(info.Start.UnixNano()) / 1e9}}})
	}
	return fams
}

func sortSamples(s []Sample) {
	sort.Slice(s, func(i, j int) bool { return labelsLess(s[i].Labels, s[j].Labels) })
}

func labelsLess(a, b []Label) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i].Value != b[i].Value {
			return a[i].Value < b[i].Value
		}
	}
	return len(a) < len(b)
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
