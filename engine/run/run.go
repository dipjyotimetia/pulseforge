// Package run is the standalone M1 controller: scheduler, interpreter,
// in-process HTTP adapter, recorder, and evidence writer in one process.
package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/pulseforge/adapters/driver"
	grpcadapter "github.com/dipjyotimetia/pulseforge/adapters/grpc"
	grpcstream "github.com/dipjyotimetia/pulseforge/adapters/grpcstream"
	"github.com/dipjyotimetia/pulseforge/adapters/http"
	"github.com/dipjyotimetia/pulseforge/adapters/pubsub"
	"github.com/dipjyotimetia/pulseforge/adapters/temporal"
	"github.com/dipjyotimetia/pulseforge/adapters/ws"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/engine/correlator"
	"github.com/dipjyotimetia/pulseforge/engine/data"
	"github.com/dipjyotimetia/pulseforge/engine/host"
	"github.com/dipjyotimetia/pulseforge/engine/interp"
	pfotel "github.com/dipjyotimetia/pulseforge/engine/otel"
	"github.com/dipjyotimetia/pulseforge/engine/port"
	"github.com/dipjyotimetia/pulseforge/engine/record"
	"github.com/dipjyotimetia/pulseforge/engine/scheduler"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
)

const defaultHardEnd = 30 * time.Second

// lateJoin is how far past the run's scheduled start a worker must be to
// count as a late joiner. Workers that start on time are a few
// milliseconds late at most; their first arrivals are sent, with the lag
// measured, rather than skipped.
const lateJoin = time.Second

// defaultInterval is how often the bundle's interval snapshots are cut.
const defaultInterval = 10 * time.Second

// perScenarioCap is each scenario's arrivals under a budget of limit.
func perScenarioCap(plan *planv0.Plan, window time.Duration, only []uint32, limit uint64) []uint64 {
	var out []uint64
	for i := range plan.GetScenarios() {
		_, n, err := scheduler.ExpectedArrivals(&planv0.Plan{Scenarios: plan.GetScenarios()[i : i+1]}, window, nil)
		if err != nil || !scenarioSelected(only, uint32(i)) {
			continue
		}
		out = append(out, min(n, limit))
	}
	return out
}

func scenarioSelected(only []uint32, i uint32) bool {
	if len(only) == 0 {
		return true
	}
	for _, id := range only {
		if id == i {
			return true
		}
	}
	return false
}

// SafetyCap is the arrival count above which a run needs an explicit
// high-load opt-in.
const SafetyCap = safetyCap

const safetyCap = 10_000

// Config is one standalone run.
type Config struct {
	Plan       *planv0.Plan
	AllowHosts []string
	Lab        bool
	// StartUnixNano is the run's scheduled start, for a worker of a
	// distributed run. A worker that begins more than a second after it
	// (a failover replacement) continues the profile from that point.
	StartUnixNano int64
	// Interval is how often a counter and latency snapshot is cut for the
	// bundle's time series. Zero means 10s.
	Interval time.Duration
	// Executors is how many journeys may run at once. Non-positive sizes the
	// pool from the active scenarios' in-flight ceilings (see DefaultExecutors).
	Executors   int
	MaxArrivals uint64
	HardEnd     time.Duration
	OutDir      string
	RunID       string
	BaseDir     string
	// SecretsDir is where secret://file/NAME reads NAME from. Empty uses
	// $PULSEFORGE_SECRETS_DIR, then BaseDir.
	SecretsDir string
	Debug      bool
	ShardID    uint32
	ShardCount uint32
	// Scenarios limits execution to these scenario indexes.
	// Empty runs every scenario in the plan.
	Scenarios []uint32
	// QueueCap is the per-executor admission queue. Non-positive selects 64.
	QueueCap int
	// Hold runs on the executor after lag is recorded and before the journey.
	// Tests use it to keep the admission queue full.
	Hold          func(context.Context)
	AllowHighLoad bool
	Gates         map[string]verdict.Gate
	Status        io.Writer
	// Prompt is asked once per statically known host that is not allowlisted.
	// A nil Prompt fails closed. A true answer adds the host for this run.
	Prompt func(host string) (bool, error)
	// AllowFile receives hosts the prompt accepted, one per line.
	AllowFile string
	// Pause holds the scheduler while it reports true. Arrivals intended while
	// paused are skipped and counted as "paused", not as scheduled or missed.
	Pause func() bool
	// HardEndUnix is the absolute wall deadline. Zero derives it from HardEnd.
	HardEndUnix int64
	// GracefulStop is how long journeys still in flight when the schedule
	// ends (HardEnd) may run on before they are cancelled and counted as
	// interrupted. Zero takes the largest gracefulStop the active
	// scenarios set, else DefaultGracefulStop; negative disables it. An
	// absolute deadline (HardEndUnix, or an absolute plan hard end) is a
	// safety bound the graceful window never extends past.
	GracefulStop time.Duration
	// OpTimeout bounds every op step that sets no timeout of its own. Zero
	// selects interp.DefaultOpTimeout (60s); negative leaves them unbounded.
	OpTimeout time.Duration
	// OTELEndpoint is an OTLP HTTP host:port. Empty keeps metrics in-process.
	OTELEndpoint string
	OTELInsecure bool
	// HTTPDebug, when set, receives the first HTTPDebugN HTTP exchanges,
	// secrets redacted (httpdebug.go).
	HTTPDebug  io.Writer
	HTTPDebugN int
	// MetricsListen serves live Prometheus metrics at http://<addr>/metrics
	// for the length of the run (plus Observe.MetricsLinger). Empty disables it.
	MetricsListen string
	// Observe configures live metrics, remote-write, tracing and the raw
	// per-request output (observe.go).
	Observe Observe
	// Correlator is the process-wide mailbox. Nil selects a new engine.
	Correlator *correlator.Engine
	// Hook runs a plan hook command. Nil records the command and succeeds.
	// Commands are not executed as a shell.
	Hook func(ctx context.Context, command string) error
	// NoProgress suppresses the live progress line on Status (--quiet).
	NoProgress bool
	// OnProgress, when set, receives a live Progress about once a second.
	OnProgress func(Progress)
}

// Summary is the verdict plus enough debug detail to point at a source line.
type Summary struct {
	ExitCode   int
	Report     verdict.Report
	BundleDir  string
	Dispatched uint64
	Misses     int
	Failed     uint64
	// Completed counts journeys that finished with every op OK.
	Completed uint64
	// Interrupted counts journeys the hard end cut off.
	Interrupted uint64
	// Counters is the run's counter table, as written to the bundle.
	Counters map[string]uint64
	// Histograms are the run-total latency series, as written to the bundle.
	Histograms map[string]*hdr.Histogram
	// Duration is the collection window, start to end.
	Duration time.Duration
	RunID    string
	Trace    []interp.StepTrace
	// StartedAt is when collection began.
	StartedAt time.Time
	// MetricsDone closes once /metrics has stopped serving (after
	// Observe.MetricsLinger). It is closed already when nothing serves.
	MetricsDone <-chan struct{}
}

// Execute runs the plan to a hard end and writes an evidence bundle.
func Execute(ctx context.Context, cfg Config) (Summary, error) {
	if cfg.Plan == nil {
		return Summary{ExitCode: 3}, fmt.Errorf("run: nil plan")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Executors <= 0 {
		cfg.Executors = DefaultExecutors(cfg.Plan, cfg.Scenarios)
	}
	if cfg.RunID == "" {
		cfg.RunID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	if cfg.OutDir == "" {
		cfg.OutDir = "evidence"
	}
	hard := cfg.HardEnd
	if raw := cfg.Plan.GetHeader().GetHardEndUnixNano(); hard <= 0 && raw > 0 {
		// The plan's hard end is either a duration or an absolute Unix
		// deadline; an absolute one sizes the budget by the time left.
		if raw >= unixDeadlineFloor {
			hard = time.Until(time.Unix(0, raw))
		} else {
			hard = time.Duration(raw)
		}
	}
	if hard <= 0 {
		hard = defaultHardEnd
	}
	// The arrival budget follows the profile: every open-loop scenario gets
	// what it schedules over the window, so a run is never cut short
	// silently. The safety cap guards the total the profile would send.
	window := hard
	if cfg.HardEndUnix > 0 {
		if remain := time.Until(time.Unix(0, cfg.HardEndUnix)); remain < window {
			window = remain
		}
		// A distributed worker's arrival indexes count from the run's
		// scheduled start, and a late joiner skips the ones already due
		// (see skipBefore below). Those skipped indexes use up the budget
		// too, so size it over the whole scheduled window, not over what
		// is left, or a failover replacement sends almost nothing.
		if cfg.StartUnixNano > 0 && cfg.HardEndUnix > cfg.StartUnixNano {
			if full := time.Duration(cfg.HardEndUnix - cfg.StartUnixNano); full > window {
				window = full
			}
		}
	}
	expectTotal, expectPer, err := scheduler.ExpectedArrivals(cfg.Plan, window, cfg.Scenarios)
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	maxArrivals := cfg.MaxArrivals
	explicitBudget := maxArrivals > 0
	if !explicitBudget {
		maxArrivals = expectPer
		if maxArrivals == 0 {
			maxArrivals = 1
		}
	}
	if cfg.Debug {
		maxArrivals = 1
		cfg.Executors = 1
		explicitBudget = true
	}
	planned := expectTotal
	if explicitBudget && maxArrivals < expectPer {
		planned = 0
		for _, n := range perScenarioCap(cfg.Plan, window, cfg.Scenarios, maxArrivals) {
			planned += n
		}
	}
	if (maxArrivals > safetyCap || planned > safetyCap) && !cfg.AllowHighLoad {
		return Summary{ExitCode: 3}, fmt.Errorf("run: this profile schedules about %d arrivals over %s, above the local safety cap of %d; pass --allow-high-load to run it", max(planned, maxArrivals), window.Round(time.Millisecond), safetyCap)
	}
	if (maxArrivals > safetyCap || planned > safetyCap) && cfg.AllowHighLoad && cfg.Status != nil {
		fmt.Fprintf(cfg.Status, "warning: --allow-high-load is set; local safety cap of %d arrivals is bypassed\n", safetyCap)
	}
	truncated := uint64(0)
	if explicitBudget && !cfg.Debug && maxArrivals < expectPer {
		truncated = expectTotal - planned
		if cfg.Status != nil {
			fmt.Fprintf(cfg.Status, "warning: --max-arrivals %d stops a scenario early: the profile schedules about %d arrivals over %s, so about %d are never sent\n", maxArrivals, expectPer, window.Round(time.Millisecond), truncated)
		}
	}

	allow := allowSet(cfg.Plan, cfg.AllowHosts)
	if err := resolveAllow(cfg, allow); err != nil {
		return Summary{ExitCode: 3}, err
	}

	wallStart := time.Now()
	var hardEndUnix int64
	if cfg.HardEndUnix > 0 {
		hardEndUnix = cfg.HardEndUnix
		if remain := time.Until(time.Unix(0, hardEndUnix)); remain < hard {
			hard = remain
		}
	} else if raw := cfg.Plan.GetHeader().GetHardEndUnixNano(); raw >= unixDeadlineFloor {
		hardEndUnix = raw
		hard = time.Until(time.Unix(0, raw))
	} else {
		hardEndUnix = wallStart.Add(hard).UnixNano()
	}
	if hard <= 0 {
		hard = time.Millisecond
	}

	// parent is the caller's context: when it ends before the hard end
	// (SIGINT/SIGTERM, or a distributed abort) the run is cut short and
	// judged invalid, but its evidence is still written.
	parent := ctx
	// The schedule ends at hard; journeys still in flight then get the
	// graceful stop to finish before ctx (the hard cancellation) ends.
	// With an absolute deadline the graceful window cannot pass it.
	grace := gracefulStop(cfg)
	absoluteEnd := cfg.HardEndUnix > 0 || cfg.Plan.GetHeader().GetHardEndUnixNano() >= unixDeadlineFloor
	if absoluteEnd {
		grace = 0
	}
	ctx, cancel := context.WithTimeout(ctx, hard+grace)
	defer cancel()
	// schedCtx ends with the schedule: no new arrival or closed-loop
	// iteration starts after it.
	schedCtx, schedCancel := context.WithTimeout(ctx, hard)
	defer schedCancel()

	hooks := hooksFrom(cfg.Plan, cfg.Hook)
	if err := hooks.SetupAll(ctx); err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer func() { _ = hooks.TeardownAll(context.Background()) }()

	tables, err := data.Load(cfg.Plan, cfg.BaseDir, cfg.ShardID, cfg.ShardCount, cfg.Plan.GetHeader().GetSeed())
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	if cfg.Status != nil {
		for _, w := range tables.Warnings() {
			fmt.Fprintf(cfg.Status, "warning: %s\n", w)
		}
	}
	defer tables.Close()

	secrets, err := resolveSecrets(ctx, cfg)
	if err != nil {
		return Summary{ExitCode: 3}, err
	}

	rec := record.New()
	if truncated > 0 {
		// An explicit budget below the profile: record how much of the
		// designed load was never scheduled, so the bundle shows it.
		rec.Add("arrivals.truncated", truncated)
	}
	clock := port.NewSystem()
	obs, err := newObserver(cfg, clock)
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer obs.abort()
	h := host.New(host.Options{
		// Each executor can have an op in flight per adapter, and forks add
		// more: the credit window must not be the run's concurrency limit.
		CreditWindow:   max(256, 4*cfg.Executors),
		Clock:          clock,
		OnCreditStarve: func() { rec.NoteCreditStarvation() },
	})
	httpAd := httpadapter.New()
	setHTTPDebug(httpAd, cfg, secrets)
	httpAd.SetClock(clock)
	h.Register("http", httpAd)
	h.Register("grpc", grpcadapter.New())
	h.Register("grpcstream", grpcstream.New())
	h.Register("websocket", ws.New())
	kinds := planKinds(cfg.Plan)
	ps, tc, err := realBackends(allow, kinds, cfg.Lab, cfg.Status)
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	h.Register("pubsub", ps)
	h.Register("temporal", tc)
	h.Register("driver", driver.New(func(context.Context, string, string) (string, error) {
		return "", errors.New("driver: no step handler configured")
	}))
	defer func() { _ = h.Shutdown(context.Background()) }()

	portOf := func(name string) (port.AdapterPort, error) {
		return h.Port(name)
	}
	adapterPort, err := portOf("http")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	grpcPort, err := portOf("grpc")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	streamPort, err := portOf("grpcstream")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	wsPort, err := portOf("websocket")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	pubsubPort, err := portOf("pubsub")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	temporalPort, err := portOf("temporal")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	driverPort, err := portOf("driver")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	prep := map[string]string{
		"allow_hosts": strings.Join(allowList(allow), ","),
		"lab":         fmt.Sprintf("%t", cfg.Lab),
		"synthetic":   "true",
		// Keep an idle connection per executor so connections are reused.
		"max_idle_per_host": strconv.Itoa(max(cfg.Executors, 32)),
	}
	extraPrep := map[string]map[string]string{}
	var kafkaPort port.AdapterPort
	if usesAny(kinds, "produce", "consume") {
		// Kafka runs in this process behind the adapter contract; without
		// it produce would fall through to the HTTP adapter.
		kp, kprep, stopKafka, kerr := startKafka(ctx, cfg, h, allow, cfg.Status)
		if kerr != nil {
			return Summary{ExitCode: 3}, kerr
		}
		defer stopKafka()
		kafkaPort = kp
		extraPrep["kafka"] = kprep
	}
	wrapped := &markingPort{
		inner: adapterPort,
		grpc:  grpcPort,
		runID: cfg.RunID,
		nonce: newNonce(),
		byKind: map[string]port.AdapterPort{
			"bidi":           streamPort,
			"websocket":      wsPort,
			"ws_connect":     wsPort,
			"ws_send":        wsPort,
			"ws_receive":     wsPort,
			"ws_close":       wsPort,
			"publish":        pubsubPort,
			"pull":           pubsubPort,
			"start_workflow": temporalPort,
			"signal":         temporalPort,
			"query":          temporalPort,
			"step":           driverPort,
		},
	}
	if kafkaPort != nil {
		wrapped.byKind["produce"] = kafkaPort
		wrapped.byKind["consume"] = kafkaPort
	}
	// A journey's WebSocket connections end with the journey.
	var closeJourney func(key string)
	if kinds["ws_connect"] {
		closeJourney = func(key string) { _ = wsPort.CloseSession(context.Background(), key) }
	}
	// Each adapter gets the run's settings plus the plan's adapters.<name>
	// options (TLS, HTTP/2, timeouts, limits, brokers).
	if err := prepareAdapters(ctx, cfg, map[string]port.AdapterPort{
		"http": adapterPort, "grpc": grpcPort, "grpcstream": streamPort, "websocket": wsPort,
		"pubsub": pubsubPort, "temporal": temporalPort, "driver": driverPort, "kafka": kafkaPort,
	}, prep, extraPrep); err != nil {
		return Summary{ExitCode: 3}, err
	}

	pipe, err := pfotel.NewPipeline(ctx, pfotel.Config{
		ServiceName: "pulseforge",
		Endpoint:    cfg.OTELEndpoint,
		Insecure:    cfg.OTELInsecure,
		Interval:    cfg.Observe.OTELInterval,
		Tracing:     cfg.Observe.Tracing,
	})
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer func() { _ = pipe.Shutdown(context.Background()) }()
	obs.attach(pipe, rec)
	wrapped.obs = obs

	engine := cfg.Correlator
	if engine == nil {
		engine = correlator.New()
	}

	keys := newMetricRouter(cfg.Plan)
	var (
		mu     sync.Mutex
		traces []interp.StepTrace
		failed atomic.Uint64
		// interruptedN counts journeys the hard end cut off.
		interruptedN atomic.Uint64
		started      atomic.Uint64
		doneN        atomic.Uint64
		missN        atomic.Uint64
	)
	var aborted atomic.Bool

	queueCap := cfg.QueueCap
	if queueCap <= 0 {
		queueCap = 64
	}
	// One shared queue feeds every executor, so a slow journey never strands
	// arrivals behind it while other executors sit idle. The scheduler still
	// bounds admission per lane (QueueCap) and per scenario (in-flight
	// ceiling), so the queue never holds more than Executors*QueueCap.
	jobs := make(chan queuedArrival, cfg.Executors*queueCap)
	pool := interp.NewPool(cfg.Executors, sessionSlots(cfg.Plan), 0)
	now := clock.Mono()
	start := now
	// A worker that joins a distributed run late (a failover replacement)
	// picks the profile up where the fleet is: its timeline starts at the
	// run's scheduled start, and the arrivals already due are skipped, not
	// fired in a burst or replayed from the beginning.
	var skipBefore int64
	if cfg.StartUnixNano > 0 {
		if late := time.Since(time.Unix(0, cfg.StartUnixNano)); late > lateJoin {
			start = now - int64(late)
			skipBefore = now
			rec.Add("late_join_skipped_nano", uint64(late))
		}
	}
	// cutMono is when the run's context ended (hard end or cancel), so a
	// journey that failed before then is a real failure, not a casualty of
	// the cut. Zero until it ends.
	var cutMono atomic.Int64
	stopCut := context.AfterFunc(ctx, func() { cutMono.CompareAndSwap(0, clock.Mono()) })
	defer stopCut()
	// The hard end on the monotonic clock, for when a journey is classified
	// before the AfterFunc above has run.
	deadlineMono := int64(0)
	if d, ok := ctx.Deadline(); ok {
		deadlineMono = now + int64(time.Until(d))
	}
	// The hard end was fixed before setup hooks, data loading and adapter
	// start-up, so the time they took comes out of the schedule: planning
	// a full hard end from here would plan arrivals past the deadline that
	// are then never offered or counted.
	endMono := now + int64(hard)
	if d, ok := schedCtx.Deadline(); ok {
		if schedMono := now + int64(time.Until(d)); schedMono < endMono {
			endMono = schedMono
		}
	}
	cutAt := func() int64 {
		if c := cutMono.Load(); c != 0 {
			return c
		}
		c := clock.Mono()
		if deadlineMono > 0 && deadlineMono < c {
			c = deadlineMono
		}
		cutMono.CompareAndSwap(0, c)
		return cutMono.Load()
	}

	// runJourney runs one session of scenario. openLoop journeys come from
	// the arrival scheduler and feed the scheduler-lag series; closed-loop
	// (vus) iterations start when the user is ready, so they have no lag.
	live := newLiveWindow()
	scenNames := scenarioNames(cfg.Plan)
	active := make([]atomic.Int64, len(scenNames))
	// sampleGauges reads the concurrency gauges that each interval snapshot
	// stores: journeys in progress per scenario and in total, and live
	// closed-loop users.
	sampleGauges := func() map[string]uint64 {
		g := map[string]uint64{
			"in_flight": uint64(max(live.inFlight.Load(), 0)),
			"vus":       uint64(max(live.vus.Load(), 0)),
		}
		for i := range active {
			g["active."+scenNames[i]] = uint64(max(active[i].Load(), 0))
		}
		return g
	}
	runJourney := func(scenario uint32, index uint64, intended int64, openLoop bool) {
		live.inFlight.Add(1)
		defer live.inFlight.Add(-1)
		if int(scenario) < len(active) {
			active[scenario].Add(1)
			defer active[scenario].Add(-1)
		}
		defer obs.journeyStart(scenario)()
		if cfg.Hold != nil {
			cfg.Hold(ctx)
		}
		_ = hooks.SessionAll(ctx)
		slots, derr := rowSlots(tables)
		if derr != nil {
			// A sequential or unique source ran out: the journey cannot
			// run with the data it was written for. Count it as failed
			// rather than send requests with empty values.
			started.Add(1)
			rec.Add("started", 1)
			failed.Add(1)
			rec.Add("ops.errors", 1)
			rec.Add("data_exhausted", 1)
			rec.Add(FailureCounter("data_exhausted", ""), 1)
			rec.Add("journeys."+scenNames[scenario]+"."+journeyOutcome(false, false), 1)
			obs.journey(ctx, scenario, journeyOutcome(false, false), 0)
			return
		}
		sctx, endSpan := pipe.StartSession(ctx, "journey", obs.journeyAttrs(scenario, index)...)
		defer endSpan()
		if closeJourney != nil {
			defer closeJourney(fmt.Sprintf("%s-%d-%d", cfg.RunID, scenario, index))
		}
		res, err := interp.Execute(sctx, interp.Request{
			Plan:         cfg.Plan,
			Scenario:     scenario,
			Seed:         int64(cfg.Plan.GetHeader().GetSeed()),
			Shard:        int64(cfg.ShardID),
			ArrivalIndex: int64(index),
			SessionKey:   fmt.Sprintf("%s-%d-%d", cfg.RunID, scenario, index),
			Clock:        clock,
			Adapter:      wrapped,
			Correlator:   engine,
			Debug:        cfg.Debug,
			InitialSlots: slots,
			IntendedMono: intended,
			Pool:         pool,
			Secrets:      secrets,
			OpTimeout:    cfg.OpTimeout,
		})
		started.Add(1)
		rec.Add("started", 1)
		ok := err == nil && res.Status == interp.StatusCompleted
		for _, op := range res.Ops {
			if !op.OK && !op.Tolerated {
				ok = false
			}
		}
		// A journey cut off by the hard end (or a cancelled run)
		// is interrupted, not failed: the target did nothing
		// wrong. Its unfinished ops carry no latency.
		interrupted := false
		if !ok && ctx.Err() != nil {
			// Cut off, unless an op had already failed before the cut: that
			// failure is the target's, whatever the cut did afterwards.
			cut := cutAt()
			interrupted = true
			for _, op := range res.Ops {
				if !op.OK && op.Completed > 0 && op.Completed < cut {
					interrupted = false
				}
			}
		}
		switch {
		case ok:
			doneN.Add(1)
			rec.Add("ops.completed", 1)
			rec.Add("completed", 1)
		case interrupted:
			interruptedN.Add(1)
			rec.Add("interrupted", 1)
		default:
			failed.Add(1)
			rec.Add("ops.errors", 1)
			recordFailure(rec, cfg.Plan, res, err)
		}
		outcome := journeyOutcome(ok, interrupted)
		var journeyNanos int64
		if !interrupted {
			journeyNanos = max(clock.Mono()-intended, 0)
		}
		name := scenNames[scenario]
		rec.Update(func(tx record.Tx) {
			tx.Add("journeys."+name+"."+outcome, 1)
			if !interrupted {
				tx.Observe("journey_nano:"+name, journeyNanos)
			}
		})
		obs.journey(ctx, scenario, outcome, journeyNanos)
		obs.checks(scenario, res.Checks)
		recordChecks(rec, res.Checks)
		for _, op := range res.Ops {
			obs.op(sctx, scenario, int64(index), op, interrupted)
			// Per-op counters: requests sent, failures by class and by
			// protocol status. An op cut off by the hard end is not
			// counted as a failure of the target.
			if !(interrupted && !op.OK) {
				// One lock round trip per op, with prebuilt keys.
				rec.Update(func(tx record.Tx) {
					tx.Add("ops.total", 1)
					if op.BytesSent > 0 {
						tx.Add("bytes.sent", uint64(op.BytesSent))
					}
					if op.BytesRecv > 0 {
						tx.Add("bytes.received", uint64(op.BytesRecv))
					}
					if !op.OK {
						tx.Add("ops.failed", 1)
						tx.Add(failedKey(op.ErrorClass), 1)
					}
					if op.NativeCode != 0 {
						tx.Add(statusKey(op.NativeCode), 1)
					}
					for _, m := range keys.forOp(op.MetricID) {
						m.count(tx, m.keys, op.OK)
						for _, w := range m.windows {
							if w.win.Contains(time.Duration(op.Intended - start)) {
								m.count(tx, w.keys, op.OK)
							}
						}
					}
				})
			}
			if op.Intended <= 0 || op.Completed < op.Intended {
				continue
			}
			if interrupted && !op.OK {
				continue
			}
			live.observe(op.Completed-op.Intended, op.OK)
			ms := keys.forOp(op.MetricID)
			if len(ms) > 0 {
				rec.Update(func(tx record.Tx) {
					for _, m := range ms {
						v, ok := m.value(op)
						if !ok {
							continue
						}
						m.observe(tx, m.key, v)
						for _, w := range m.windows {
							if w.win.Contains(time.Duration(op.Intended - start)) {
								m.observe(tx, w.series, v)
							}
						}
					}
				})
			}
			for _, m := range ms {
				if v, ok := m.value(op); ok {
					pipe.RecordLatency(sctx, m.key, v)
				}
			}
			// Scheduler lag is taken where the scheduler hands the
			// arrival over (see the dispatch callback), not here: the
			// op's dispatch time also holds the executor queue wait,
			// hooks, data and rendering.
		}
		if cfg.Debug && len(res.Trace) > 0 {
			mu.Lock()
			traces = append(traces, res.Trace...)
			mu.Unlock()
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Executors; i++ {
		wg.Add(1)
		go func(ch <-chan queuedArrival) {
			defer wg.Done()
			for q := range ch {
				func() {
					d := q.d
					defer d.Done()
					if ctx.Err() != nil {
						// Still queued at the hard end: it was due but
						// never started, so it is missed, not a journey.
						rec.Update(func(tx record.Tx) {
							tx.Add("missed", 1)
							tx.NoteMiss("hard_end")
						})
						missN.Add(1)
						return
					}
					rec.Observe(queueWaitSeries, max(clock.Mono()-q.sent, 0))
					runJourney(d.Arrival.Scenario, d.Arrival.Index, d.Arrival.IntendedMono, true)
				}()
			}
		}(jobs)
	}

	// Closed-loop scenarios: each virtual user runs the journey back to back
	// (with its think time between iterations) until the hard end.
	var vuWG sync.WaitGroup
	shards := uint64(cfg.ShardCount)
	if shards == 0 {
		shards = 1
	}
	for si, sc := range cfg.Plan.GetScenarios() {
		if !scenarioActive(cfg.Scenarios, uint32(si)) {
			continue
		}
		vus, ok, verr := scheduler.ParseVUs(sc.GetWorkloadModel())
		if !ok || verr != nil {
			continue
		}
		users := scheduler.ShardUsers(vus.Users, cfg.ShardID, cfg.ShardCount)
		if users == 0 {
			continue
		}
		stride := uint64(users)
		for u := 0; u < users; u++ {
			vuWG.Add(1)
			go func(scenario uint32, user uint64, vus scheduler.VUs) {
				defer vuWG.Done()
				// The user's number across shards; the ramp starts users in
				// this order.
				global := int(user*shards + uint64(cfg.ShardID))
				// activeVU tracks whether this user counts toward the live
				// VU gauge: it is inside the target, not waiting for it.
				activeVU := false
				setActive := func(on bool) {
					if on != activeVU {
						activeVU = on
						if on {
							live.vus.Add(1)
						} else {
							live.vus.Add(-1)
						}
					}
				}
				defer setActive(false)
				// Users stop starting iterations when the schedule ends; an
				// iteration in flight then has the graceful stop to finish.
				for iter := uint64(0); schedCtx.Err() == nil; {
					if cfg.Pause != nil && cfg.Pause() {
						if clock.Sleep(schedCtx, 10*time.Millisecond) != nil {
							return
						}
						continue
					}
					elapsed := time.Duration(clock.Mono() - start)
					if !(float64(global) < vus.Target(elapsed)) {
						setActive(false)
						next, ok := vus.NextActive(global, elapsed)
						if !ok {
							return
						}
						// Wake at least every second so a pause or the end
						// of the run is noticed while waiting.
						wait := min(max(next-elapsed, time.Millisecond), time.Second)
						if clock.Sleep(schedCtx, wait) != nil {
							return
						}
						continue
					}
					setActive(true)
					// Unique per scenario across users and shards.
					index := (iter*stride+user)*shards + uint64(cfg.ShardID)
					iter++
					rec.Add("vu_iterations", 1)
					runJourney(scenario, index, clock.Mono(), false)
					if cfg.Debug {
						// --debug traces one journey per user, not an
						// unbounded stream of them.
						return
					}
					// think may be a range: a seeded uniform draw per
					// user and iteration.
					if th := vus.ThinkFor(cfg.Plan.GetHeader().GetSeed(), scenario, uint64(global), iter); th > 0 && clock.Sleep(schedCtx, th) != nil {
						return
					}
				}
			}(uint32(si), uint64(u), vus)
		}
	}

	// The live progress line and OnProgress: requests and errors so far,
	// rate and p95 over the last window, in-flight journeys, active users
	// and missed arrivals.
	var con *console
	if !cfg.NoProgress {
		con = newConsole(cfg.Status, wallStart)
	}
	lastTick := wallStart
	progress := func(now time.Time, final bool) {
		c := rec.Counters()
		p := Progress{
			Elapsed:  min(now.Sub(wallStart), hard),
			Total:    hard,
			Requests: c["ops.total"],
			Errors:   c["ops.failed"],
			Missed:   missN.Load(),
			InFlight: live.inFlight.Load(),
			VUs:      live.vus.Load(),
		}
		if cfg.OnProgress != nil {
			q := p
			q.WindowRequests, q.WindowErrors, q.WindowP95 = live.take(winTick)
			q.Window = now.Sub(lastTick)
			lastTick = now
			cfg.OnProgress(q)
		}
		if con != nil && (final || con.due(now)) {
			p.WindowRequests, p.WindowErrors, p.WindowP95 = live.take(winPrint)
			p.Window = now.Sub(con.last)
			con.print(now, p, final)
		}
	}
	stopStatus := make(chan struct{})
	statusDone := make(chan struct{})
	// Interval snapshots give the bundle a time series: counters and
	// latency per interval, not only run totals.
	every := cfg.Interval
	if every <= 0 {
		every = IntervalFor(hard)
	}
	var intervals []*evidencev0.IntervalSnapshot
	lastSnap := time.Now().UnixNano()
	go func() {
		defer close(statusDone)
		t := time.NewTicker(time.Second)
		defer t.Stop()
		snap := time.NewTicker(every)
		defer snap.Stop()
		for {
			select {
			case <-stopStatus:
				return
			case <-t.C:
				progress(time.Now(), false)
			case <-snap.C:
				now := time.Now().UnixNano()
				intervals = append(intervals, rec.SnapshotWith(lastSnap, now, sampleGauges()))
				lastSnap = now
			}
		}
	}()

	// noteMiss counts one scheduler miss as it happens (on the timing
	// thread), so the run never holds a list of every dropped arrival and
	// the interval snapshots see misses when they occur.
	var missCount int
	noteMiss := func(m scheduler.Miss) {
		missCount++
		obs.miss(context.Background(), m)
		switch m.Cause {
		case scheduler.CausePaused:
			// Never offered: kept out of scheduled and missed so a pause
			// does not count against the arrival-rate gate.
			rec.Add("paused", 1)
		case scheduler.CausePastEnd:
			// Intended at or after the end: outside the window, so it was
			// never due. It is neither scheduled nor missed.
			rec.Add("past_end", 1)
		case scheduler.CauseInFlightCeiling, scheduler.CauseQueueBlocked:
			// Intended inside the window, so like any drop it counts as
			// scheduled (TIMING.md) and keeps the missed rate at or below 1.
			if m.Cause == scheduler.CauseInFlightCeiling {
				rec.Add("in_flight_ceiling_hit", 1)
			}
			rec.Add("scheduled", 1)
			rec.Add("missed", 1)
			missN.Add(1)
			rec.NoteMiss(string(m.Cause))
		default:
			rec.Add("scheduled", 1)
			rec.Add("dropped", 1)
			rec.Add("missed", 1)
			missN.Add(1)
			rec.NoteMiss(string(m.Cause))
		}
	}
	_, err = scheduler.Run(ctx, cfg.Plan, scheduler.Config{
		Seed:           cfg.Plan.GetHeader().GetSeed(),
		ShardID:        cfg.ShardID,
		ShardCount:     cfg.ShardCount,
		ExecutorCount:  cfg.Executors,
		QueueCap:       queueCap,
		MaxArrivals:    maxArrivals,
		StartMono:      start,
		SkipBeforeMono: skipBefore,
		EndMono:        endMono,
		OnlyScenarios:  cfg.Scenarios,
		Paused:         cfg.Pause,
		OnMiss:         noteMiss,
		OnCeilingWait: func(scheduler.Arrival) {
			// Queue policy: the arrival waits for the in-flight ceiling
			// and goes out late. Not a miss, but the designed rate was
			// not held, which the in_flight_ceiling_hit gate judges.
			rec.Add("in_flight_ceiling_hit", 1)
		},
	}, clock, func(d scheduler.Dispatch) {
		// Scheduler lag is the generator's: from the arrival's intended
		// time to its hand-over to the executor queue. The wait for an
		// executor is its own series (queue_wait_nano).
		sent := clock.Mono()
		lag := max(sent-d.Arrival.IntendedMono, 0)
		select {
		case jobs <- queuedArrival{d: d, sent: sent}:
			rec.Update(func(tx record.Tx) {
				tx.Add("scheduled", 1)
				tx.Add("dispatched", 1)
				tx.NoteLag(lag)
			})
			obs.lag(lag)
		case <-ctx.Done():
			d.Done()
			rec.Add("scheduled", 1)
			rec.Add("missed", 1)
			missN.Add(1)
			rec.NoteMiss("cancelled")
			obs.dropped(context.Background(), d.Arrival.Scenario)
		default:
			// The executor queue is full: the arrival is dropped. A drop is
			// a missed arrival for the open-loop gate; "dropped" keeps the
			// breakdown.
			d.Done()
			rec.Add("scheduled", 1)
			rec.Add("dropped", 1)
			rec.Add("missed", 1)
			missN.Add(1)
			rec.NoteMiss("queue_full")
			obs.dropped(context.Background(), d.Arrival.Scenario)
		}
	})
	if errors.Is(err, scheduler.ErrAborted) {
		aborted.Store(true)
		cancel()
		err = nil
	}
	close(jobs)
	wg.Wait()
	vuWG.Wait()
	close(stopStatus)
	<-statusDone

	rec.SampleCPU()
	metricsDone := obs.finish(context.Background(), rec)
	mu.Lock()
	traceCopy := append([]interp.StepTrace(nil), traces...)
	mu.Unlock()
	// Latency samples went to OTel as they were observed; only the
	// counters are pushed at the end.
	pipe.RecordCounters(ctx, rec.Counters())
	progress(time.Now(), true)
	if err != nil && started.Load() == 0 && !aborted.Load() && parent.Err() == nil {
		return Summary{ExitCode: 3}, err
	}

	gates := cfg.Gates
	if gates == nil {
		gates = verdict.DefaultGates()
	}
	report := verdict.Evaluate(verdict.Input{
		Plan:       cfg.Plan,
		Counters:   rec.Counters(),
		Histograms: rec.Histograms(),
		Gates:      gates,
	})
	if aborted.Load() {
		report.Invalid = true
		report.ExitCode = 2
		report.Validity = append(report.Validity, evidencev0.ValidityRecord{
			Signal:     "overload_abort",
			Observed:   1,
			Limit:      0,
			Comparison: "eq",
			Passed:     false,
		})
	} else if report.ExitCode == 0 && failed.Load() > 0 {
		report.ExitCode = 1
		report.ObjectiveFail = true
	}
	if parent.Err() != nil {
		// Interrupted (a signal, an operator abort): the plan's load was
		// not all sent, so the run cannot pass.
		report.Invalid = true
		report.ExitCode = 2
		report.ObjectiveFail = false
		report.Validity = append(report.Validity, evidencev0.ValidityRecord{
			Signal:     "run_interrupted",
			Observed:   1,
			Limit:      0,
			Comparison: "eq",
			Passed:     false,
		})
	}

	journeys := &evidencev0.JourneyOutcomes{
		JourneysStarted:     started.Load(),
		JourneysCompleted:   doneN.Load(),
		JourneysFailed:      failed.Load(),
		JourneysInterrupted: interruptedN.Load(),
	}
	endUnix := time.Now().UnixNano()
	if endUnix > hardEndUnix {
		endUnix = hardEndUnix
	}
	if endUnix < lastSnap {
		endUnix = lastSnap
	}
	intervals = append(intervals, rec.SnapshotWith(lastSnap, endUnix, sampleGauges()))
	if werr := bundle.Write(cfg.OutDir, bundle.Files{
		RunID:         cfg.RunID,
		Plan:          cfg.Plan,
		StartUnixNano: wallStart.UnixNano(),
		EndUnixNano:   endUnix,
		Intervals:     intervals,
		RunInfo: map[string]any{
			"exit_code":            report.ExitCode,
			"hard_end_unix_nano":   hardEndUnix,
			"graceful_stop_nano":   int64(grace),
			"journeys_started":     started.Load(),
			"journeys_completed":   doneN.Load(),
			"journeys_failed":      failed.Load(),
			"journeys_interrupted": interruptedN.Load(),
			"pulseforge_version":   cfg.Observe.Version,
		},
		WorkerIDs:   []string{"local"},
		Counters:    rec.Counters(),
		Histograms:  rec.Histograms(),
		Journeys:    journeys,
		Validity:    report.Validity,
		Objectives:  report.Objectives,
		Environment: map[string]any{"go": "standalone", "hard_end_unix_nano": hardEndUnix},
		Shards:      map[string]any{"shard": cfg.ShardID, "count": cfg.ShardCount},
		Adapters:    map[string]any{"http": "builtin", "grpc": "builtin"},
		Samples:     []string{},
		Ambiguous:   []string{},
	}); werr != nil {
		return Summary{ExitCode: 3, Report: report, Trace: traceCopy}, werr
	}
	writeSummaryJSON(cfg.OutDir, cfg.Status)
	return Summary{
		RunID:       cfg.RunID,
		Histograms:  rec.Histograms(),
		Duration:    time.Duration(endUnix - wallStart.UnixNano()),
		Counters:    rec.Counters(),
		ExitCode:    report.ExitCode,
		Report:      report,
		BundleDir:   cfg.OutDir,
		Dispatched:  started.Load(),
		Misses:      missCount,
		Failed:      failed.Load(),
		Interrupted: interruptedN.Load(),
		Completed:   doneN.Load(),
		Trace:       traceCopy,
		StartedAt:   wallStart,
		MetricsDone: metricsDone,
	}, nil
}

// Executor pool bounds for DefaultExecutors.
const (
	// unboundedScenarioExecutors sizes a scenario that sets no in-flight
	// ceiling.
	unboundedScenarioExecutors = 256
	maxDefaultExecutors        = 4096
)

// DefaultExecutors sizes the executor pool so every active scenario can
// reach its in-flight ceiling: the sum of the ceilings, with 256 for a
// scenario that sets none, capped at 4096. Only listed scenarios count when
// only is non-empty. Closed-loop (vus) scenarios do not use the pool.
func DefaultExecutors(plan *planv0.Plan, only []uint32) int {
	want := make(map[uint32]bool, len(only))
	for _, s := range only {
		want[s] = true
	}
	n := 0
	for i, sc := range plan.GetScenarios() {
		if sc == nil || (len(want) > 0 && !want[uint32(i)]) {
			continue
		}
		// Closed-loop users run on their own goroutines.
		if _, vu, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); vu {
			continue
		}
		c := int(sc.GetInFlightCeiling())
		if c <= 0 {
			c = unboundedScenarioExecutors
		}
		n += c
		if n >= maxDefaultExecutors {
			return maxDefaultExecutors
		}
	}
	if n < 1 {
		n = 1
	}
	return n
}

func scenarioActive(only []uint32, index uint32) bool {
	if len(only) == 0 {
		return true
	}
	for _, s := range only {
		if s == index {
			return true
		}
	}
	return false
}

func sessionSlots(plan *planv0.Plan) int {
	n := 8
	for _, sc := range plan.GetScenarios() {
		if sc != nil && int(sc.GetVariableSlotCount()) > n {
			n = int(sc.GetVariableSlotCount())
		}
	}
	return n
}

const unixDeadlineFloor int64 = 1_000_000_000_000_000_000

func resolveAllow(cfg Config, allow map[string]struct{}) error {
	missing := unlisted(cfg.Plan, allow)
	if len(missing) == 0 {
		return nil
	}
	if cfg.Prompt == nil {
		return fmt.Errorf("run: targets not allowlisted: %s (use --allow HOST or add it to allowHosts)", strings.Join(missing, ", "))
	}
	var still []string
	for _, host := range missing {
		ok, err := cfg.Prompt(host)
		if err != nil {
			return err
		}
		if !ok {
			still = append(still, host)
			continue
		}
		allow[host] = struct{}{}
		if cfg.AllowFile != "" {
			if err := appendAllow(cfg.AllowFile, host); err != nil {
				return err
			}
		}
	}
	if len(still) > 0 {
		return fmt.Errorf("run: targets not allowlisted: %s (use --allow HOST or add it to allowHosts)", strings.Join(still, ", "))
	}
	return nil
}

func appendAllow(path, host string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s\n", host)
	return err
}

// rowSlots fills the first slots from one row of every data source: the
// first source's columns in file order, then the second source's, and so on.
// It fails when a sequential or unique source has no rows left.
func rowSlots(set *data.Set) ([]string, error) {
	if set == nil || set.Len() == 0 {
		return nil, nil
	}
	var out []string
	for i := 0; i < set.Len(); i++ {
		row, err := set.Next(i)
		if err != nil {
			return nil, err
		}
		cols := set.Columns(i)
		if len(cols) == 0 {
			for k := range row {
				cols = append(cols, k)
			}
			sort.Strings(cols)
		}
		for _, c := range cols {
			out = append(out, row[c])
		}
	}
	return out, nil
}

// metricRouter maps an operation to the metric series it feeds.
//
// The compiler binds each metric to the step it names through the step's
// 1-based metric_id. An op feeds every metric that names the same scenario
// and step as its step's metric (one step can carry several measures).
// Plans with metrics but no bound step (compiled before binding existed, or
// built by hand) fall back to recording every op into every metric, which
// is only correct for single-metric plans.
type metricRouter struct {
	all    []*metricSeries
	byStep map[uint32][]*metricSeries
	legacy bool
}

// metricSeries is one plan metric: its key, what it measures and the time
// windows its thresholds read.
type metricSeries struct {
	key     string
	keys    countKeys
	measure string
	windows []windowSeries
}

type windowSeries struct {
	series string
	keys   countKeys
	win    verdict.Window
}

// countKeys are a series' prebuilt counter names, so the hot path does not
// build strings per op.
type countKeys struct {
	total, errors string
}

func countKeysFor(series string) countKeys {
	return countKeys{total: series + ".total", errors: series + ".errors"}
}

// value is what the metric measures for one op, in nanoseconds.
func (m *metricSeries) value(op interp.OpSample) (int64, bool) {
	switch m.measure {
	case "service_nano":
		if op.Dispatched <= 0 || op.Completed < op.Dispatched {
			return 0, false
		}
		return op.Completed - op.Dispatched, true
	case "ttfb_nano":
		if op.Dispatched <= 0 || op.FirstByte < op.Dispatched {
			return 0, false
		}
		return op.FirstByte - op.Dispatched, true
	default:
		return op.Completed - op.Intended, true
	}
}

func (m *metricSeries) observe(tx record.Tx, series string, v int64) {
	tx.Add(series, 1)
	tx.Observe(series, v)
}

// count tallies every op of the metric's step, so error_rate can be judged.
func (m *metricSeries) count(tx record.Tx, keys countKeys, ok bool) {
	tx.Add(keys.total, 1)
	if !ok {
		tx.Add(keys.errors, 1)
	}
}

func newMetricRouter(plan *planv0.Plan) metricRouter {
	r := metricRouter{byStep: map[uint32][]*metricSeries{}}
	metrics := plan.GetMetrics()
	series := make([]*metricSeries, len(metrics))
	for i, m := range metrics {
		if m == nil || m.GetMeasure() == CheckMeasure {
			// Check metrics are fed by recordChecks, not by ops.
			continue
		}
		series[i] = &metricSeries{key: metricKey(m), keys: countKeysFor(metricKey(m)), measure: m.GetMeasure()}
		r.all = append(r.all, series[i])
	}
	for _, th := range plan.GetThresholds() {
		id := th.GetMetricId()
		if th.GetWindow() == "" || int(id) >= len(series) || series[id] == nil {
			continue
		}
		w, err := verdict.ParseWindow(th.GetWindow())
		if err != nil {
			continue
		}
		ms := series[id]
		name := verdict.SeriesName(ms.key, th.GetWindow())
		dup := false
		for _, have := range ms.windows {
			dup = dup || have.series == name
		}
		if !dup {
			ms.windows = append(ms.windows, windowSeries{series: name, keys: countKeysFor(name), win: w})
		}
	}
	bound := false
	for _, st := range plan.GetSteps() {
		id := st.GetMetricId()
		if id == 0 || int(id) > len(metrics) || metrics[id-1] == nil {
			continue
		}
		bound = true
		if _, done := r.byStep[id]; done {
			continue
		}
		head := metrics[id-1]
		for i, m := range metrics {
			if m != nil && m.GetScenario() == head.GetScenario() && m.GetStep() == head.GetStep() {
				r.byStep[id] = append(r.byStep[id], series[i])
			}
		}
	}
	r.legacy = !bound && len(r.all) > 0
	return r
}

func (r metricRouter) forOp(metricID uint32) []*metricSeries {
	if r.legacy {
		return r.all
	}
	return r.byStep[metricID]
}

func metricKey(m *planv0.MetricDef) string {
	return m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure()
}

func allowSet(plan *planv0.Plan, extra []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, ds := range plan.GetDataSources() {
		if ds.GetFormat() == "allow" && ds.GetLocation() != "" {
			out[strings.ToLower(ds.GetLocation())] = struct{}{}
		}
	}
	for _, h := range extra {
		h = strings.ToLower(strings.TrimSpace(h))
		if h != "" {
			out[h] = struct{}{}
		}
	}
	return out
}

func allowList(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for h := range set {
		out = append(out, h)
	}
	sort.Strings(out)
	return out
}

func unlisted(plan *planv0.Plan, allow map[string]struct{}) []string {
	seen := map[string]struct{}{}
	var missing []string
	for _, tmpl := range plan.GetTemplates() {
		var b strings.Builder
		for _, seg := range tmpl.GetSegments() {
			if lit := seg.GetLiteral(); len(lit) > 0 {
				b.Write(lit)
			}
		}
		u, err := url.Parse(b.String())
		if err != nil || u.Hostname() == "" {
			continue
		}
		host := strings.ToLower(u.Hostname())
		if _, ok := allow[host]; ok {
			continue
		}
		if _, dup := seen[host]; dup {
			continue
		}
		seen[host] = struct{}{}
		missing = append(missing, host)
	}
	sort.Strings(missing)
	return missing
}

func hooksFrom(plan *planv0.Plan, fn func(context.Context, string) error) data.Lifecycle {
	if fn == nil {
		fn = func(context.Context, string) error { return nil }
	}
	var life data.Lifecycle
	for _, ds := range plan.GetDataSources() {
		if ds.GetFormat() != "hook" {
			continue
		}
		cmd := strings.TrimPrefix(ds.GetLocation(), ds.GetSelectionMode()+":")
		hook := data.Hook{Name: cmd, Fn: func(ctx context.Context) error {
			return fn(ctx, cmd)
		}}
		switch ds.GetSelectionMode() {
		case "teardown":
			life.Teardown = append(life.Teardown, hook)
		case "session_init":
			life.SessionInit = append(life.SessionInit, hook)
		default:
			life.Setup = append(life.Setup, hook)
		}
	}
	return life
}

// LoadSummary reads a bundle's verdict files.
func LoadSummary(dir string) (verdict.Report, error) {
	var rep verdict.Report
	v, err := os.ReadFile(dir + "/validity.json")
	if err != nil {
		return rep, err
	}
	o, err := os.ReadFile(dir + "/objectives.json")
	if err != nil {
		return rep, err
	}
	if err := json.Unmarshal(v, &rep.Validity); err != nil {
		return rep, err
	}
	if err := json.Unmarshal(o, &rep.Objectives); err != nil {
		return rep, err
	}
	for i := range rep.Validity {
		if !rep.Validity[i].GetPassed() {
			rep.Invalid = true
		}
	}
	for i := range rep.Objectives {
		if !rep.Objectives[i].GetPassed() {
			rep.ObjectiveFail = true
		}
	}
	switch {
	case rep.Invalid:
		rep.ExitCode = 2
	case rep.ObjectiveFail:
		rep.ExitCode = 1
	default:
		rep.ExitCode = 0
	}
	// The run's own exit code also covers what the records do not show:
	// failed journeys (1) and tool errors (3). Bundles written before it
	// was recorded fall back to the records.
	if raw, err := os.ReadFile(dir + "/run.json"); err == nil {
		var info struct {
			ExitCode *int `json:"exit_code"`
		}
		if json.Unmarshal(raw, &info) == nil && info.ExitCode != nil && *info.ExitCode > rep.ExitCode {
			rep.ExitCode = *info.ExitCode
			if rep.ExitCode == 1 {
				rep.ObjectiveFail = true
			}
		}
	}
	return rep, nil
}

// realBackends picks the Pub/Sub and Temporal backends. With
// PULSEFORGE_PUBSUB_PROJECT or PULSEFORGE_TEMPORAL_HTTP set the adapters talk
// to the real service, whose host must be allowlisted like any target. A
// plan that uses one without it set fails, unless the run is a lab run,
// which uses the in-memory stand-in and says so.
func realBackends(allow map[string]struct{}, kinds map[string]bool, lab bool, warn io.Writer) (*pubsub.Adapter, *temporal.Adapter, error) {
	ps := pubsub.New()
	gcp, err := pubsub.FromEnv()
	if err != nil {
		return nil, nil, err
	}
	if err := requireRealBackend("pubsub", pubsub.EnvProject, usesAny(kinds, "publish", "pull"), gcp != nil, lab, warn); err != nil {
		return nil, nil, err
	}
	if gcp != nil {
		if _, ok := allow[strings.ToLower(gcp.Host())]; !ok {
			return nil, nil, fmt.Errorf("run: Pub/Sub host %s is not allowlisted", gcp.Host())
		}
		ps.SetBackend(gcp)
	}
	tc, err := temporal.FromEnv()
	if err != nil {
		return nil, nil, err
	}
	if err := requireRealBackend("temporal", temporal.EnvHTTP, usesAny(kinds, "start_workflow", "signal", "query"), tc != nil, lab, warn); err != nil {
		return nil, nil, err
	}
	if tc == nil {
		return ps, temporal.New(nil), nil
	}
	if _, ok := allow[strings.ToLower(tc.Host())]; !ok {
		return nil, nil, fmt.Errorf("run: Temporal host %s is not allowlisted", tc.Host())
	}
	return ps, temporal.New(tc), nil
}

// resolveSecrets reads every secret the plan's templates reference, once,
// before any load: secret://env/NAME from the environment and
// secret://file/NAME from SecretsDir. A secret that cannot be read stops
// the run, rather than sending requests without it.
func resolveSecrets(ctx context.Context, cfg Config) (map[string]string, error) {
	refs := interp.SecretRefs(cfg.Plan)
	if len(refs) == 0 {
		return nil, nil
	}
	dir := cfg.SecretsDir
	if dir == "" {
		dir = os.Getenv("PULSEFORGE_SECRETS_DIR")
	}
	if dir == "" {
		dir = cfg.BaseDir
	}
	if dir == "" {
		dir = "."
	}
	out := make(map[string]string, len(refs))
	for _, uri := range refs {
		provider, _, err := data.ParseSecretURI(uri)
		if err != nil {
			return nil, fmt.Errorf("run: %w", err)
		}
		var r data.Resolver
		switch provider {
		case "env":
			r = data.EnvResolver{}
		case "file":
			r = data.FileResolver{Dir: dir}
		default:
			return nil, fmt.Errorf("run: secret %s: unknown provider %q", uri, provider)
		}
		v, err := r.Resolve(ctx, uri)
		if err != nil {
			return nil, fmt.Errorf("run: secret %s: %w", uri, err)
		}
		out[uri] = v
	}
	return out, nil
}
