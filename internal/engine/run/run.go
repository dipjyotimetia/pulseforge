// Package run is the standalone M1 controller: scheduler, interpreter,
// in-process HTTP adapter, recorder, and evidence writer in one process.
package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/envvar"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/correlator"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/sysres"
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
	return slices.Contains(only, i)
}

// SafetyCap is the arrival count above which a run needs an explicit
// high-load opt-in. It guards against typos (a rate or a run length with
// a few zeros too many), not against load a plan means: 100 million is
// about 17 minutes at 100,000/s, or a day at 1,000/s. It was 1,000,000,
// which refused a one-hour soak at 300/s and ten seconds at 100,000/s.
const SafetyCap = safetyCap

const safetyCap = 100_000_000

// Config is one standalone run.
type Config struct {
	Plan       *planv0.Plan
	AllowHosts []string
	Lab        bool
	// StartUnixNano is the run's scheduled start, for a worker of a
	// distributed run. A worker that begins more than a second after it
	// (a failover replacement) continues the profile from that point.
	StartUnixNano int64
	// AwaitStart runs after setup but before any journey or scheduler starts.
	// Strict workers use it to acknowledge setup and wait for the controller.
	// The caller supplies a bounded context for preparation and the wait.
	AwaitStart func(context.Context) (StartWindow, error)
	// Interval is how often a counter and latency snapshot is cut for the
	// bundle's time series. Zero means 10s.
	Interval time.Duration
	// Executors is how many journeys may run at once: a fixed pool. Non-
	// positive makes the pool elastic: it starts at DefaultExecutors and
	// grows while arrivals queue, up to ExecutorCeiling, and shrinks when
	// executors sit idle.
	Executors int
	// executorMax is an elastic pool's ceiling (withDefaults sets it); 0
	// is a fixed pool of Executors.
	executorMax int
	MaxArrivals uint64
	HardEnd     time.Duration
	OutDir      string
	RunID       string
	BaseDir     string
	// SecretsDir is where secret://file/NAME reads NAME from. Empty uses
	// $TYPHON_SECRETS_DIR, then BaseDir.
	SecretsDir string
	Debug      bool
	ShardID    uint32
	ShardCount uint32
	// VUShardID and VUShardCount shard closed-loop (vus) scenarios on their own,
	// so the controller can spread every closed-loop scenario's users over the
	// whole fleet while open-loop scenarios keep their weighted assignment.
	// A zero VUShardCount means use ShardID and ShardCount.
	VUShardID, VUShardCount uint32
	// DataShardID and DataShardCount partition the plan's data rows on
	// their own: a distributed worker's slot across the whole fleet, so
	// `selection: unique` rows stay disjoint between workers that run
	// different scenarios. A zero DataShardCount means use ShardID and
	// ShardCount.
	DataShardID, DataShardCount uint32
	// Scenarios limits execution to these scenario indexes.
	// Empty runs every scenario in the plan.
	Scenarios []uint32
	// QueueCap is the per-executor admission queue. Non-positive selects 64.
	QueueCap int
	// Hold runs on the executor after lag is recorded and before the journey.
	// Tests use it to keep the admission queue full.
	Hold          func(context.Context)
	AllowHighLoad bool
	// AllowLowFDLimit runs a plan whose connections certainly do not fit
	// under the process's open-files limit, instead of refusing it before
	// the load. Requests that hit the limit are generator faults and make
	// the run invalid.
	AllowLowFDLimit bool
	Gates           map[string]verdict.Gate
	Status          io.Writer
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
	// GraceAfterHardEnd makes HardEndUnix the end of the schedule rather
	// than a safety bound: journeys in flight then still get the graceful
	// stop. Distributed workers set it, because their controller allows for
	// the plan's graceful stop after the fleet's hard end before it expects
	// uploads. Without it a worker cut every journey in flight at the hard
	// end, so the slowest ops of a run were dropped from its latency.
	GraceAfterHardEnd bool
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
	// LiveStepLatency makes OnProgress also carry each step's latency over
	// the window (Progress.StepLatency), for a fleet worker whose
	// controller shows live per-step percentiles. Off, nothing per step is
	// kept.
	LiveStepLatency bool

	// replacePorts, when set, may swap adapter ports (by adapter name)
	// before they are prepared. Tests use it to put a fake adapter behind
	// the run's real wrapper, observer and recorder.
	replacePorts func(map[string]port.AdapterPort)
}

// Summary is the verdict plus enough debug detail to point at a source line.
type Summary struct {
	ExitCode   int
	Report     verdict.Report
	BundleDir  string
	Dispatched uint64
	Misses     int
	// ExecutorsPeak is the most executors the pool ran at once.
	ExecutorsPeak int
	Failed        uint64
	// Completed counts journeys that finished with every op OK.
	Completed uint64
	// Interrupted counts journeys the hard end cut off.
	Interrupted uint64
	// Counters is the run's counter table, as written to the bundle.
	Counters map[string]uint64
	// Histograms are the run-total latency series, as written to the
	// bundle, except the per-step phase series
	// (phase_nano:<phase>:<scenario>.<step>): read those from the bundle
	// (BundleDir), where every series is.
	Histograms map[string]*hdr.Histogram
	// Duration is the send window: the run's start to its hard end, or to
	// its natural finish before it. Rates are computed over it.
	Duration time.Duration
	// Drain is how long journeys in flight at the hard end ran on after
	// it (the graceful stop actually used).
	Drain time.Duration
	// CollectionWindow is set when Duration is the collection window
	// (start to end, the graceful drain included) because no send
	// window is known, as for a fleet whose merge recorded none.
	CollectionWindow bool
	RunID            string
	Trace            []interp.StepTrace
	// StartedAt is when collection began.
	StartedAt time.Time
	// MetricsDone closes once /metrics has stopped serving (after
	// Observe.MetricsLinger). It is closed already when nothing serves.
	MetricsDone <-chan struct{}
	// TeardownErr joins the errors of the plan's teardown hooks that
	// failed. Every teardown hook runs whatever an earlier one did. The
	// verdict and the evidence bundle, written before teardown, do not
	// depend on it; the caller decides what a failed teardown means.
	TeardownErr error
}

// StartWindow is the controller-authorized run window in the local clock.
type StartWindow struct {
	StartUnixNano   int64
	HardEndUnixNano int64
}

// Execute runs the plan to a hard end and writes an evidence bundle.
//
// The run goes in phases: size the arrival budget, resolve the allow-list,
// fix the deadline, set up hooks, data, adapters and telemetry, then run
// the executors, the closed-loop users and the status loop alongside the
// arrival scheduler, and finally judge the run and write its evidence.
func Execute(ctx context.Context, cfg Config) (sum Summary, err error) {
	if cfg.Plan == nil {
		return Summary{ExitCode: 3}, fmt.Errorf("run: nil plan")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg = withDefaults(cfg)
	budget, err := planBudget(cfg, time.Now())
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	if err := budget.check(cfg); err != nil {
		return Summary{ExitCode: 3}, err
	}
	if err := preflightResources(cfg); err != nil {
		return Summary{ExitCode: 3}, err
	}
	allow := allowSet(cfg.Plan, cfg.AllowHosts)
	if err := resolveAllow(ctx, cfg, allow); err != nil {
		return Summary{ExitCode: 3}, err
	}
	// Cancelled before the run started: nothing ran, so no bundle.
	if err := ctx.Err(); err != nil {
		return Summary{ExitCode: 3}, fmt.Errorf("run: cancelled before start: %w", err)
	}

	r := newRunner(ctx, cfg, budget, allow)
	defer func() {
		r.close()
		sum.TeardownErr = r.teardownErr
	}()
	// A standalone run with a relative hard end starts its clock after
	// setup, so setup hooks and data loading do not eat into the load
	// (ADR-022). A run with an absolute deadline, or a fleet worker that
	// was given its window, keeps the clock it was given.
	clockAfterSetup := cfg.AwaitStart == nil && relativeDeadline(cfg)
	setupStart := time.Now()
	switch {
	case clockAfterSetup:
		// Setup gets the run's length (hard end plus graceful stop) as
		// its own bound, as it did when it came out of the run; the
		// resources it opens live for the run, not for that bound.
		r.ctx = ctx
		r.grace = graceFor(cfg)
		setupCtx, cancel := context.WithTimeout(ctx, r.budget.hard+r.grace)
		r.setupCtx = setupCtx
		r.onClose(cancel)
	case cfg.AwaitStart == nil:
		r.startClock()
	default:
		// Resources opened during preparation use the worker lifetime;
		// do not cancel them when the schedule clock starts. Setup's
		// handshakes are still bounded by the run's length.
		r.ctx = ctx
		r.grace = graceFor(cfg)
		setupCtx, cancel := context.WithTimeout(ctx, r.budget.hard+r.grace)
		r.setupCtx = setupCtx
		r.onClose(cancel)
	}
	r.onClose(holdGCFloor())
	if err := r.setup(); err != nil {
		return Summary{ExitCode: 3}, err
	}
	r.setupNano = int64(time.Since(setupStart))
	if clockAfterSetup {
		if err := ctx.Err(); err != nil {
			return Summary{ExitCode: 3}, fmt.Errorf("run: cancelled during setup: %w", err)
		}
		r.startClock()
	}
	if cfg.AwaitStart != nil {
		window, err := cfg.AwaitStart(ctx)
		if err != nil {
			return Summary{ExitCode: 3}, fmt.Errorf("run: prepared start: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return Summary{ExitCode: 3}, fmt.Errorf("run: cancelled before prepared start: %w", err)
		}
		if window.StartUnixNano <= 0 || window.HardEndUnixNano <= window.StartUnixNano || window.HardEndUnixNano <= time.Now().UnixNano() {
			return Summary{ExitCode: 3}, fmt.Errorf("run: invalid prepared start window")
		}
		r.cfg.StartUnixNano, r.cfg.HardEndUnix = window.StartUnixNano, window.HardEndUnixNano
		r.startClock()
	}
	r.startTimeline()

	executors := r.startExecutors()
	users := r.startVUs()
	stopStatus := r.startStatus()
	schedErr := r.schedule()
	close(r.jobs)
	r.execs.close()
	executors.Wait()
	users.Wait()
	stopStatus()
	return r.finish(schedErr)
}

// relativeDeadline reports whether the run's hard end is a length from
// its start rather than a fixed wall-clock deadline (a worker's
// HardEndUnix, a late joiner's scheduled start, an absolute plan
// hardEnd).
func relativeDeadline(cfg Config) bool {
	return cfg.HardEndUnix == 0 && cfg.StartUnixNano == 0 && !PlanHasAbsoluteHardEnd(cfg.Plan)
}

// Executor pool bounds.
const (
	// initialExecutors is how many executors an elastic pool starts with
	// (fewer when the plan's ceilings need fewer); it grows from there.
	initialExecutors = 256
	// defaultExecutorLimit bounds an elastic pool for a scenario with no
	// in-flight ceiling when no memory limit is known.
	defaultExecutorLimit = 100_000
	// minExecutorLimit is the floor of a memory-derived limit.
	minExecutorLimit = 1024
	// journeyMemory is the memory one journey in flight is budgeted:
	// its goroutine stack, session, and a connection's buffers.
	journeyMemory = 64 << 10
)

// DefaultExecutors is how many executors a run's pool starts with when
// --executors is not set: enough for every active scenario's in-flight
// ceiling, 256 for a scenario without one, at most 256 in all. The pool
// then grows on demand up to ExecutorCeiling. Only listed scenarios count
// when only is non-empty. Closed-loop (vus) scenarios do not use the pool.
func DefaultExecutors(plan *planv0.Plan, only []uint32) int {
	return min(ExecutorCeiling(plan, only), initialExecutors)
}

// ExecutorCeiling is how far an elastic executor pool may grow: the sum of
// the active open-loop scenarios' in-flight ceilings, plus, when any sets
// none, a limit derived from the memory the process may use (the Go
// runtime's soft limit, 64 KiB a journey, between 1,024 and 100,000), or
// 100,000 when none is known. At least 1.
func ExecutorCeiling(plan *planv0.Plan, only []uint32) int {
	want := make(map[uint32]bool, len(only))
	for _, s := range only {
		want[s] = true
	}
	n, unbounded := 0, false
	for i, sc := range plan.GetScenarios() {
		if sc == nil || (len(want) > 0 && !want[uint32(i)]) {
			continue
		}
		// Closed-loop users run on their own goroutines.
		if _, vu, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); vu {
			continue
		}
		if c := int(sc.GetInFlightCeiling()); c > 0 {
			n += c
		} else {
			unbounded = true
		}
	}
	if unbounded {
		n += memoryExecutorLimit()
	}
	return max(n, 1)
}

// memoryExecutorLimit is how many journeys the process's memory limit
// allows in flight, between minExecutorLimit and defaultExecutorLimit.
func memoryExecutorLimit() int {
	lim, ok := sysres.MemoryLimit()
	if !ok {
		return defaultExecutorLimit
	}
	return int(min(max(lim/journeyMemory, minExecutorLimit), defaultExecutorLimit))
}

func scenarioActive(only []uint32, index uint32) bool {
	if len(only) == 0 {
		return true
	}
	return slices.Contains(only, index)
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

// promptHost asks prompt about host but returns as soon as ctx ends: a
// terminal read does not watch ctx, and the CLI swallows the first SIGINT.
// An abandoned prompt's answer is discarded.
func promptHost(ctx context.Context, prompt func(string) (bool, error), host string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("run: allow-list prompt cancelled: %w", err)
	}
	type answer struct {
		ok  bool
		err error
	}
	ch := make(chan answer, 1)
	go func() {
		ok, err := prompt(host)
		ch <- answer{ok, err}
	}()
	select {
	case a := <-ch:
		return a.ok, a.err
	case <-ctx.Done():
		return false, fmt.Errorf("run: allow-list prompt cancelled: %w", ctx.Err())
	}
}

func resolveAllow(ctx context.Context, cfg Config, allow map[string]struct{}) error {
	missing := unlisted(cfg.Plan, allow)
	if len(missing) == 0 {
		return nil
	}
	if cfg.Prompt == nil {
		return fmt.Errorf("run: targets not allowlisted: %s (use --allow HOST or add it to allowHosts)", strings.Join(missing, ", "))
	}
	var still []string
	for _, host := range missing {
		ok, err := promptHost(ctx, cfg.Prompt, host)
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
		var err error
		if out, err = set.AppendNext(out, i); err != nil {
			return nil, err
		}
	}
	return out, nil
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
	slices.Sort(out)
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
	slices.Sort(missing)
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
		// No Name: the Hook callback's error names the command already
		// (the CLI's shellHook does), so a name would print it twice.
		hook := data.Hook{Fn: func(ctx context.Context) error {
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
	// The run's own exit code also covers what the records do not show:
	// failed journeys (1) and tool errors (3). Bundles written before it
	// was recorded fall back to the records.
	var recorded *int
	if raw, err := os.ReadFile(dir + "/run.json"); err == nil {
		var info struct {
			ExitCode *int `json:"exit_code"`
		}
		if json.Unmarshal(raw, &info) == nil {
			recorded = info.ExitCode
		}
	}
	return verdict.FromRecords(rep.Validity, rep.Objectives, recorded), nil
}

// movedKinds are the kinds of the Pub/Sub and Temporal adapters, which
// moved out of the engine into sidecars (extensions/pubsub,
// extensions/temporal). An op of one of these kinds on no declared adapter
// would otherwise fall through to the HTTP adapter.
var movedKinds = map[string]string{
	"publish": "pubsub", "pull": "pubsub",
	"start_workflow": "temporal", "signal": "temporal", "query": "temporal",
}

func refuseMovedKinds(kinds map[string]bool) error {
	for _, k := range slices.Sorted(maps.Keys(kinds)) {
		if name, ok := movedKinds[k]; ok {
			return fmt.Errorf("run: kind %s belongs to the %s adapter, which is now a sidecar: declare adapters.%s.sidecar with typhon-%s (see docs/adapters.md)", k, name, name, name)
		}
	}
	return nil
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
		dir = envvar.Get("TYPHON_SECRETS_DIR")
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
