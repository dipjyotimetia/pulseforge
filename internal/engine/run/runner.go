package run

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/driver"
	grpcadapter "github.com/dipjyotimetia/typhon/internal/adapters/grpc"
	grpcstream "github.com/dipjyotimetia/typhon/internal/adapters/grpcstream"
	httpadapter "github.com/dipjyotimetia/typhon/internal/adapters/http"
	"github.com/dipjyotimetia/typhon/internal/adapters/ws"
	"github.com/dipjyotimetia/typhon/internal/engine/correlator"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	pfotel "github.com/dipjyotimetia/typhon/internal/engine/otel"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// runner holds one Execute call's state. Execute builds it phase by phase:
// setup (hooks, data, secrets, recorder, adapters, telemetry), the
// timeline, the executors and closed-loop users, the status loop, the
// scheduler, and finally the verdict and the evidence bundle.
type runner struct {
	cfg    Config
	budget arrivalBudget
	allow  map[string]struct{}

	// parent is the caller's context: when it ends before the hard end
	// (SIGINT/SIGTERM, or a distributed abort) the run is cut short and
	// judged invalid, but its evidence is still written.
	parent context.Context
	// ctx is the hard cancellation, at hard+grace; schedCtx ends with the
	// schedule at hard: no new arrival or closed-loop iteration starts
	// after it.
	ctx      context.Context
	cancel   context.CancelFunc
	schedCtx context.Context
	// adapterTimeouts holds each capability's defaultTimeout, by adapter id.
	adapterTimeouts []time.Duration
	// sidecarEvidence describes the plan's declared adapters for
	// adapters.json: binary, digest, socket and the kinds they offered.
	sidecarEvidence map[string]any

	wallStart   time.Time
	hard        time.Duration
	hardEndUnix int64
	grace       time.Duration
	// sendEndUnix ends the send window (finish sets it); drainNano is how
	// long journeys in flight ran on after it.
	sendEndUnix int64
	drainNano   int64
	// setupCtx bounds setup hooks when the clock starts after setup;
	// setupNano is how long setup took.
	setupCtx  context.Context
	setupNano int64

	hooks   data.Lifecycle
	tables  *data.Set
	secrets map[string]string
	rec     *record.Recorder
	// sched is the scheduler timing thread's lane of rec: dispatch and
	// miss counts and scheduler lag are recorded there, so the timing
	// thread never waits behind the executors for the recorder's lock.
	sched *record.Recorder
	// lanes are the lanes of rec that executors and closed-loop users
	// record journeys into, shared round robin (see lane).
	lanes []*record.Recorder
	clock port.System
	// teardownErr is what the plan's teardown hooks returned; Execute
	// copies it into the Summary after the closers have run.
	teardownErr error
	obs         *observer
	pipe        *pfotel.Pipeline
	adapter     *markingPort
	// closeJourney ends a journey's adapter sessions (HTTP cookie jar,
	// WebSocket connections).
	closeJourney func(key string)
	correlator   *correlator.Engine
	pressure     creditWaits
	keys         metricRouter
	// opKeys are each op step's phase and byte evidence keys; phaseNames
	// caps the distinct phase names of the run.
	opKeys     *opKeyTable
	phaseNames opmeta.PhaseNames
	// labels bounds the error classes and native codes adapters report.
	labels   *labelBounds
	pool     *interp.Pool
	queueCap int
	jobs     chan queuedArrival
	// execs is the executor pool (startExecutors).
	execs *executorPool
	// pause broadcasts Config.Pause to closed-loop users.
	pause *pauseGate
	// gen samples the generator's own health into each interval.
	gen *genSampler
	// releaseFiles lets go of the descriptors held back for the bundle.
	releaseFiles func()

	timeline
	tally

	live *liveWindow
	// abortOn holds the plan's abortOnFail thresholds, nil without any.
	abortOn   *planv0.Plan
	scenNames []string
	// jkeys are each scenario's precomputed journey keys.
	jkeys []journeyKeys
	// active counts journeys in progress per scenario.
	active []atomic.Int64

	// Status loop state: the console line, the last OnProgress tick, and
	// the interval snapshots. The status goroutine owns them until it
	// stops; finish reads them after.
	con       *console
	lastTick  time.Time
	intervals []*evidencev0.IntervalSnapshot
	lastSnap  int64
	// partial streams interval snapshots to disk as they are cut.
	partial *partialWriter

	// closers run in reverse order when Execute returns, with the
	// teardown context (see close).
	closers []func(context.Context)
}

// timeline is the run's schedule on the monotonic clock.
type timeline struct {
	// start is the run's time zero; a late joiner's start is backdated to
	// the fleet's scheduled start.
	start int64
	// skipBefore drops arrivals due before it (a late joiner's backlog).
	skipBefore int64
	// endMono is when the schedule ends.
	endMono int64
	// deadlineMono is the hard cancellation, or zero without a deadline.
	deadlineMono int64
	// finalWindowMono starts the window interrupted_journey_rate is
	// judged over (journeys started within the last op timeout plus
	// graceful stop before the hard end); zero judges every journey.
	finalWindowMono int64
	// cutMono is when the run's context ended (hard end or cancel), so a
	// journey that failed before then is a real failure, not a casualty
	// of the cut. Zero until it ends.
	cutMono atomic.Int64
}

// tally counts journeys and misses as the run goes.
type tally struct {
	started     atomic.Uint64
	done        atomic.Uint64
	failed      atomic.Uint64
	interrupted atomic.Uint64
	missed      atomic.Uint64
	aborted     atomic.Bool
	// thresholdAbort is why an abortOnFail threshold stopped the run, or
	// empty while none has (abort.go).
	thresholdAbort atomic.Pointer[string]
	// misses counts scheduler misses; only the timing thread writes it.
	misses int

	mu     sync.Mutex
	traces []interp.StepTrace
}

func newRunner(parent context.Context, cfg Config, b arrivalBudget, allow map[string]struct{}) *runner {
	return &runner{cfg: cfg, budget: b, allow: allow, parent: parent}
}

// onClose registers f to run when Execute returns, after every function
// registered later: the order defer statements would give.
func (r *runner) onClose(f func()) {
	r.closers = append(r.closers, func(context.Context) { f() })
}

// onTeardown is onClose for a closer that takes the teardown context.
func (r *runner) onTeardown(f func(ctx context.Context)) { r.closers = append(r.closers, f) }

// minTeardown is the least time teardown gets, for a run whose graceful
// stop is zero (an absolute deadline): sidecar shutdown RPCs, the OTLP
// flush and teardown hooks still need a moment.
const minTeardown = 10 * time.Second

// close runs the registered closers, last registered first. They share one
// teardown context: the caller's values without its cancellation (a run
// cut short by SIGINT still shuts its adapters down and runs its teardown
// hooks), bounded by the graceful stop or minTeardown, whichever is
// longer. Each closer used to get a bare context.Background(), so one that
// hung (a sidecar that never answered Shutdown, an unreachable OTLP
// collector, a hook) held Execute open for ever.
func (r *runner) close() {
	if len(r.closers) == 0 {
		return
	}
	parent := r.parent
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), max(r.grace, minTeardown))
	defer cancel()
	for _, v := range slices.Backward(r.closers) {
		v(ctx)
	}
	r.closers = nil
}

// startClock fixes the run's deadline and derives its contexts. The hard
// end was sized before the allow-list prompt, so the time spent there
// comes out of the run.
func (r *runner) startClock() {
	r.wallStart = time.Now()
	r.hard, r.hardEndUnix = runDeadline(r.cfg, r.budget.hard, r.wallStart)
	// The schedule ends at hard; journeys still in flight then get the
	// graceful stop to finish before ctx (the hard cancellation) ends.
	// With an absolute deadline the graceful window cannot pass it.
	r.grace = graceFor(r.cfg)
	var schedCancel context.CancelFunc
	r.ctx, r.cancel = context.WithTimeout(r.parent, r.hard+r.grace)
	r.onClose(r.cancel)
	r.schedCtx, schedCancel = context.WithTimeout(r.ctx, r.hard)
	r.onClose(schedCancel)
}

// setupBound is the context setup's handshakes and calls run under: the
// setup bound (the run's length, hard end plus graceful stop) when the
// clock starts after setup or the run is a fleet worker's, else the run's
// own context, which has that deadline already. Nothing opened under it
// may keep it: processes, connections and servers live on the run's
// context and are closed by the run's closers.
func (r *runner) setupBound() context.Context {
	if r.setupCtx != nil {
		return r.setupCtx
	}
	return r.ctx
}

// setup runs the plan's setup hooks and loads everything a journey needs:
// data, secrets, the recorder, the observer, the adapters and telemetry.
// Every failure here is a configuration error (exit 3).
func (r *runner) setup() error {
	cfg := r.cfg
	r.hooks = hooksFrom(cfg.Plan, cfg.Hook)
	if err := r.hooks.SetupAll(r.setupBound()); err != nil {
		return err
	}
	r.onTeardown(func(ctx context.Context) { r.teardownErr = r.hooks.TeardownAll(ctx) })

	dataID, dataCount := cfg.ShardID, cfg.ShardCount
	if cfg.DataShardCount > 0 {
		dataID, dataCount = cfg.DataShardID, cfg.DataShardCount
	}
	tables, err := data.Load(cfg.Plan, cfg.BaseDir, dataID, dataCount, cfg.Plan.GetHeader().GetSeed())
	if err != nil {
		return err
	}
	r.tables = tables
	warnAll(cfg.Status, tables.Warnings())
	r.onClose(func() { tables.Close() })

	if r.secrets, err = resolveSecrets(r.setupBound(), cfg); err != nil {
		return err
	}

	r.rec = record.New()
	// abortOnFail is judged by a single-process run. A fleet worker sees
	// only its shard, so a distributed run judges those thresholds at the
	// end, like any other.
	if r.cfg.AwaitStart == nil {
		r.abortOn = abortPlan(r.cfg.Plan)
	}
	r.sched = r.rec.Lane()
	r.lanes = r.rec.Lanes(recorderLanes())
	if r.budget.truncatedShard > 0 {
		// An explicit budget below the profile: record how much of the
		// designed load was never scheduled, so the bundle shows it.
		r.rec.Add("arrivals.truncated", r.budget.truncatedShard)
	}

	r.clock = port.NewSystem()
	if r.obs, err = newObserver(cfg, r.clock); err != nil {
		return err
	}
	r.onClose(r.obs.abort)
	if err := r.startAdapters(); err != nil {
		return err
	}
	if err := r.startTelemetry(); err != nil {
		return err
	}

	r.correlator = cfg.Correlator
	if r.correlator == nil {
		r.correlator = correlator.New()
	}
	r.keys = newMetricRouter(cfg.Plan)
	r.queueCap = cfg.QueueCap
	if r.queueCap <= 0 {
		r.queueCap = 64
	}
	// One shared queue feeds every executor, so a slow journey never strands
	// arrivals behind it while other executors sit idle. The scheduler still
	// bounds admission per lane (QueueCap) and per scenario (in-flight
	// ceiling), so the queue never holds more than Executors*QueueCap.
	r.jobs = make(chan queuedArrival, cfg.Executors*r.queueCap)
	// Sessions are preallocated for the start-up concurrency only; the
	// pool grows with use.
	r.pool = interp.NewPool(min(r.concurrency(), initialExecutors), sessionSlots(cfg.Plan), 0)
	r.live = newLiveWindow()
	if cfg.OnProgress != nil {
		r.live.win = make(map[int]uint64)
	}
	if cfg.LiveStepLatency && cfg.OnProgress != nil {
		r.live.steps = make(map[uint32]map[int]uint64)
	}
	r.gen = newGenSampler()
	r.releaseFiles = holdFiles(fdReserve)
	r.onClose(r.releaseFiles)
	r.scenNames = scenarioNames(cfg.Plan)
	r.jkeys = newJourneyKeys(cfg.RunID, r.scenNames)
	r.opKeys = newOpKeyTable(cfg.Plan, r.scenNames)
	r.labels = newLabelBounds()
	r.adapterTimeouts = adapterOpTimeouts(cfg.Plan)
	r.active = make([]atomic.Int64, len(r.scenNames))
	return nil
}

// maxSidecarConcurrency caps the concurrency a sidecar's credit window is
// sized for: a sidecar is another process with its own limits.
const maxSidecarConcurrency = 4096

// concurrency is how many journeys this shard can have in flight at once:
// the executor pool's ceiling plus its closed-loop users at their peak.
func (r *runner) concurrency() int {
	return max(r.cfg.Executors, r.cfg.executorMax) + plannedVUs(r.cfg)
}

// maxRecorderLanes caps the recorder lanes the executors and users share.
// A lane holds only its current interval's histograms, sparse (a few KB a
// series), and the run totals exist once in the recorder; lanes beyond the
// point where the lock stops being contended still cost a little memory
// and a merge at every snapshot.
const maxRecorderLanes = 8

// recorderLanes is how many lanes executors and users spread their
// journeys over: one per CPU the runtime schedules on, up to
// maxRecorderLanes. Every executor and user on one recorder queued up to
// 4,096 goroutines for a single lock; with a lane per CPU, at most a few
// goroutines run on one at a time.
func recorderLanes() int {
	return min(runtime.GOMAXPROCS(0), maxRecorderLanes)
}

// lane is the recorder lane for the i-th executor or user.
func (r *runner) lane(i int) *record.Recorder {
	if len(r.lanes) == 0 {
		return r.rec
	}
	return r.lanes[i%len(r.lanes)]
}

// adapterNames are the in-process adapters every run registers, in the
// order their ports are looked up.
var adapterNames = []string{"http", "grpc", "grpcstream", "websocket", "driver"}

// startAdapters registers the adapters on an in-process host, starts Kafka
// when the plan produces or consumes, prepares every adapter with the
// run's settings, and builds the marking port journeys send through.
func (r *runner) startAdapters() error {
	cfg := r.cfg
	rec := r.rec
	h := host.New(host.Options{
		// The credit window bounds sidecars only (built-ins run inline).
		// Each executor or user can have an op in flight per adapter, and
		// forks add more: the window must not be the run's concurrency
		// limit.
		CreditWindow:   max(256, 4*min(r.concurrency(), maxSidecarConcurrency)),
		ChildEnv:       sidecarEnv(),
		Clock:          r.clock,
		OnCreditResume: func() { r.pressure.change(-1, r.clock.Mono) },
		OnCreditStarve: func() { r.pressure.change(1, r.clock.Mono); rec.NoteCreditStarvation() },
	})
	httpAd := httpadapter.New()
	setHTTPDebug(httpAd, cfg, r.secrets)
	httpAd.SetClock(r.clock)
	h.RegisterInline("http", httpAd)
	h.RegisterInline("grpc", grpcadapter.New())
	h.RegisterInline("grpcstream", grpcstream.New())
	h.RegisterInline("websocket", ws.New())
	kinds := planKinds(cfg.Plan)
	if err := refuseMovedKinds(kinds); err != nil {
		return err
	}
	h.RegisterInline("driver", driver.New(func(context.Context, string, string) (string, error) {
		return "", errors.New("driver: no step handler configured")
	}))
	// Shut the host down before the in-process Kafka server stops, so the
	// Shutdown RPC reaches it and its broker clients close.
	var stopKafka func()
	sidecars := &sidecarSet{cleanup: func() {}}
	r.onTeardown(func(ctx context.Context) {
		_ = h.Shutdown(ctx)
		if stopKafka != nil {
			stopKafka()
		}
		sidecars.cleanup()
	})

	ports := make(map[string]port.AdapterPort, len(adapterNames)+1)
	for _, name := range adapterNames {
		p, err := h.Port(name)
		if err != nil {
			return err
		}
		ports[name] = p
	}
	if cfg.replacePorts != nil {
		cfg.replacePorts(ports)
	}
	// Adapters the plan declares (adapters.<name>.sidecar), started before
	// any load so a missing binary or kind stops the run up front.
	started, err := startSidecars(r.setupBound(), cfg, h)
	if err != nil {
		return err
	}
	sidecars = started
	r.sidecarEvidence = sidecars.evidence
	prep := map[string]string{
		"allow_hosts": strings.Join(allowList(r.allow), ","),
		"lab":         fmt.Sprintf("%t", cfg.Lab),
		"synthetic":   "true",
		// Keep an idle connection per journey that can be in flight
		// (executors and this shard's users) so connections are reused,
		// not closed and redialled; adapters.http.maxIdleConnsPerHost
		// overrides it.
		"max_idle_per_host": strconv.Itoa(max(r.concurrency(), 32)),
	}
	extraPrep := map[string]map[string]string{}
	var kafkaPort port.AdapterPort
	if usesAny(kinds, "produce", "consume") {
		// Kafka runs in this process behind the adapter contract; without
		// it produce would fall through to the HTTP adapter.
		kp, kprep, stop, kerr := startKafka(r.setupBound(), cfg, h, r.allow, cfg.Status)
		if kerr != nil {
			return kerr
		}
		stopKafka = stop
		kafkaPort = kp
		extraPrep["kafka"] = kprep
	}
	r.adapter = newMarkingPort(cfg.RunID, ports, kafkaPort)
	r.adapter.byAdapter = sidecars.byID
	r.adapter.unbound = unboundOutcomes(cfg.Plan)
	// A journey's per-session state ends with the journey: the HTTP
	// adapter's cookie jar and any WebSocket connections. Without this the
	// HTTP adapter kept one cookie jar per journey for the life of the run,
	// which grew without bound in a long run.
	var closers []port.AdapterPort
	if p := ports["http"]; p != nil {
		closers = append(closers, p)
	}
	if kinds["ws_connect"] {
		closers = append(closers, ports["websocket"])
	}
	r.closeJourney = func(key string) {
		for _, p := range closers {
			_ = p.CloseSession(context.Background(), key)
		}
	}
	// Each adapter gets the run's settings plus the plan's adapters.<name>
	// options (TLS, HTTP/2, timeouts, limits, brokers).
	ports["kafka"] = kafkaPort
	maps.Copy(ports, sidecars.ports)
	return prepareAdapters(r.setupBound(), cfg, ports, prep, extraPrep)
}

// newMarkingPort routes each op kind to its adapter: HTTP and gRPC by
// default, the rest by kind. kafka may be nil when the plan uses none.
func newMarkingPort(runID string, ports map[string]port.AdapterPort, kafka port.AdapterPort) *markingPort {
	stream, wsPort := ports["grpcstream"], ports["websocket"]
	m := &markingPort{
		inner: ports["http"],
		grpc:  ports["grpc"],
		runID: runID,
		nonce: newNonce(),
		byKind: map[string]port.AdapterPort{
			"bidi":       stream,
			"websocket":  wsPort,
			"ws_connect": wsPort,
			"ws_send":    wsPort,
			"ws_receive": wsPort,
			"ws_close":   wsPort,
			"step":       ports["driver"],
		},
	}
	if kafka != nil {
		m.byKind["produce"] = kafka
		m.byKind["consume"] = kafka
	}
	return m
}

// startTelemetry starts the OTel pipeline and attaches the observer to it.
func (r *runner) startTelemetry() error {
	cfg := r.cfg
	pipe, err := pfotel.NewPipeline(r.setupBound(), pfotel.Config{
		ServiceName: "typhon",
		Endpoint:    cfg.OTELEndpoint,
		Insecure:    cfg.OTELInsecure,
		Interval:    cfg.Observe.OTELInterval,
		Tracing:     cfg.Observe.Tracing,
		// Only spans go out when metrics are not wanted over OTLP.
		NoMetricExport: cfg.Observe.OTELNoMetrics,
	})
	if err != nil {
		return err
	}
	r.pipe = pipe
	r.onTeardown(func(ctx context.Context) {
		// Shutdown flushes the last export interval; a collector that is
		// down or slow loses it, which the run must say rather than drop.
		if err := pipe.Shutdown(ctx); err != nil && cfg.Status != nil {
			fmt.Fprintf(cfg.Status, "warning: OTLP: the final export failed, the last interval of metrics and spans did not reach the collector: %v\n", err)
		}
	})
	r.obs.attach(pipe, r.rec)
	r.adapter.obs = r.obs
	return nil
}

// startTimeline fixes the run's schedule on the monotonic clock.
func (r *runner) startTimeline() {
	// GC pauses during setup are not the load's.
	r.gen.baseline()
	now := r.clock.Mono()
	r.start = now
	// A fleet worker's timeline starts at the run's scheduled start, where
	// the other workers' does, whenever it begins: the hard end is
	// absolute, so a timeline anchored later would plan arrivals past it
	// that are never offered or counted. A worker a little late (setup
	// overran the start lead) sends the arrivals already due at once, each
	// with its lag from its intended time measured. One that joins more
	// than lateJoin late (a failover replacement) picks the profile up
	// where the fleet is: the arrivals already due are skipped, not fired
	// in a burst, and the skipped span is counted
	// (late_join_skipped_nano), which the controller reports.
	if r.cfg.StartUnixNano > 0 {
		late := time.Since(time.Unix(0, r.cfg.StartUnixNano))
		if late > 0 {
			r.start = now - int64(late)
		}
		if late > lateJoin {
			r.skipBefore = now
			r.rec.Add("late_join_skipped_nano", uint64(late))
		}
	}
	clock := r.clock
	stopCut := context.AfterFunc(r.ctx, func() { r.cutMono.CompareAndSwap(0, clock.Mono()) })
	r.onClose(func() { stopCut() })
	// The hard end on the monotonic clock, for when a journey is classified
	// before the AfterFunc above has run.
	if d, ok := r.ctx.Deadline(); ok {
		r.deadlineMono = now + int64(time.Until(d))
	}
	// With an absolute deadline (or a fleet worker's window) the hard end
	// was fixed before setup hooks, data loading and adapter start-up, so
	// the time they took comes out of the schedule: planning
	// a full hard end from here would plan arrivals past the deadline that
	// are then never offered or counted.
	r.endMono = now + int64(r.hard)
	// A fleet worker's schedule is the shared window exactly, measured
	// from the anchored start: two clock readings a few microseconds
	// apart must not let the arrival due at the hard end in.
	if r.cfg.StartUnixNano > 0 && r.cfg.HardEndUnix > r.cfg.StartUnixNano {
		r.endMono = min(r.endMono, r.start+(r.cfg.HardEndUnix-r.cfg.StartUnixNano))
	}
	if d, ok := r.schedCtx.Deadline(); ok {
		if schedMono := now + int64(time.Until(d)); schedMono < r.endMono {
			r.endMono = schedMono
		}
	}
	r.finalWindowMono = finalWindowStart(r.cfg, r.adapterTimeouts, r.start, r.endMono, r.grace)
	r.recordBeyondEnd()
}

// finalWindowStart is where the interrupted-journey window starts: the
// op timeout plus the graceful stop before the schedule's end. Only a
// journey started after it can still be in flight when the run is cut,
// so interrupted_journey_rate is judged over those journeys rather than
// over every journey of a long run, which would hide a target that left
// many of its last requests hanging. It is zero (every journey) without
// a graceful stop, where every journey in flight at the hard end is cut
// as an edge effect, and when ops have no timeout.
func finalWindowStart(cfg Config, adapterTimeouts []time.Duration, start, endMono int64, grace time.Duration) int64 {
	if grace <= 0 || cfg.OpTimeout < 0 {
		return 0
	}
	span := interp.DefaultOpTimeout
	if cfg.OpTimeout > 0 {
		span = cfg.OpTimeout
	}
	for _, d := range adapterTimeouts {
		span = max(span, d)
	}
	for _, st := range cfg.Plan.GetSteps() {
		span = max(span, time.Duration(st.GetTimeoutNano()))
	}
	from := endMono - int64(span+grace)
	if from <= start {
		return 0
	}
	return from
}

// recordBeyondEnd counts the arrivals of a stages: profile designed after
// the schedule's end, which are never scheduled. It uses the timeline the
// profile really gets (setup time comes out of the schedule of a run
// with an absolute deadline), so scheduled, past_end and beyond_end account for every
// designed arrival once. Each shard records its own share, so a fleet's
// merged counter is the whole cut.
func (r *runner) recordBeyondEnd() {
	if r.cfg.Debug || r.endMono <= r.start {
		return
	}
	n, err := beyondEnd(r.cfg.Plan, time.Duration(r.endMono-r.start), r.cfg.Scenarios, r.cfg.ShardID, r.cfg.ShardCount)
	if err == nil && n > 0 {
		r.rec.Add("arrivals.beyond_end", n)
	}
}

// cutAt is when the run's context ended, on the monotonic clock: the
// AfterFunc's reading, else now capped at the deadline.
func (r *runner) cutAt() int64 {
	if c := r.cutMono.Load(); c != 0 {
		return c
	}
	c := r.clock.Mono()
	if r.deadlineMono > 0 && r.deadlineMono < c {
		c = r.deadlineMono
	}
	r.cutMono.CompareAndSwap(0, c)
	return r.cutMono.Load()
}

// sampleGauges reads the concurrency gauges that each interval snapshot
// stores: journeys in progress per scenario and in total, and live
// closed-loop users.
func (r *runner) sampleGauges() map[string]uint64 {
	g := map[string]uint64{
		"in_flight":      uint64(max(r.live.inFlight.Load(), 0)),
		"vus":            uint64(max(r.live.vus.Load(), 0)),
		iev.InFlightPeak: takePeak(&r.live.inFlight, &r.live.inFlightPeak),
		iev.VUsPeak:      takePeak(&r.live.vus, &r.live.vusPeak),
	}
	for i := range r.active {
		g["active."+r.scenNames[i]] = uint64(max(r.active[i].Load(), 0))
	}
	r.gen.sample(g)
	return g
}

// creditWaits measures the union of blocked intervals across all adapters.
// Only contended requests take this lock. Read the clock inside it so that
// concurrent transitions cannot be recorded out of order.
type creditWaits struct {
	mu      sync.Mutex
	pending int
	since   int64
	elapsed uint64
}

func (w *creditWaits) change(delta int, now func() int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pending == 0 {
		w.since = now()
	}
	w.pending += delta
	if w.pending == 0 {
		w.elapsed += uint64(now() - w.since)
	}
}
