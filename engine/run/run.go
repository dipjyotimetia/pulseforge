// Package run is the standalone M1 controller: scheduler, interpreter,
// in-process HTTP adapter, recorder, and evidence writer in one process.
package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	grpcadapter "github.com/dipjyotimetia/pulseforge/adapters/grpc"
	"github.com/dipjyotimetia/pulseforge/adapters/http"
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

const (
	defaultHardEnd     = 30 * time.Second
	defaultMaxArrivals = 10_000
	safetyCap          = 10_000
)

// Config is one standalone run.
type Config struct {
	Plan        *planv0.Plan
	AllowHosts  []string
	Lab         bool
	Executors   int
	MaxArrivals uint64
	HardEnd     time.Duration
	OutDir      string
	RunID       string
	BaseDir     string
	Debug       bool
	ShardID     uint32
	ShardCount  uint32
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
	// OTELEndpoint is an OTLP HTTP host:port. Empty keeps metrics in-process.
	OTELEndpoint string
	OTELInsecure bool
	// Correlator is the process-wide mailbox. Nil selects a new engine.
	Correlator *correlator.Engine
	// Hook runs a plan hook command. Nil records the command and succeeds.
	// Commands are not executed as a shell.
	Hook func(ctx context.Context, command string) error
}

// Summary is the verdict plus enough debug detail to point at a source line.
type Summary struct {
	ExitCode   int
	Report     verdict.Report
	BundleDir  string
	Dispatched uint64
	Misses     int
	Failed     uint64
	Trace      []interp.StepTrace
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
		cfg.Executors = 1
	}
	if cfg.RunID == "" {
		cfg.RunID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	if cfg.OutDir == "" {
		cfg.OutDir = "evidence"
	}
	hard := cfg.HardEnd
	if hard <= 0 && cfg.Plan.GetHeader().GetHardEndUnixNano() > 0 {
		hard = time.Duration(cfg.Plan.GetHeader().GetHardEndUnixNano())
	}
	if hard <= 0 {
		hard = defaultHardEnd
	}
	maxArrivals := cfg.MaxArrivals
	if maxArrivals == 0 {
		maxArrivals = defaultMaxArrivals
	}
	if cfg.Debug {
		maxArrivals = 1
		cfg.Executors = 1
	}
	if maxArrivals > safetyCap && !cfg.AllowHighLoad {
		return Summary{ExitCode: 3}, fmt.Errorf("run: max arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, safetyCap)
	}

	allow := allowSet(cfg.Plan, cfg.AllowHosts)
	if missing := unlisted(cfg.Plan, allow); len(missing) > 0 {
		return Summary{ExitCode: 3}, fmt.Errorf("run: targets not allowlisted: %s", strings.Join(missing, ", "))
	}

	ctx, cancel := context.WithTimeout(ctx, hard)
	defer cancel()

	hooks := hooksFrom(cfg.Plan, cfg.Hook)
	if err := hooks.SetupAll(ctx); err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer func() { _ = hooks.TeardownAll(context.Background()) }()

	tables, err := data.Load(cfg.Plan, cfg.BaseDir, cfg.ShardID, cfg.ShardCount, cfg.Plan.GetHeader().GetSeed())
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer tables.Close()

	rec := record.New()
	h := host.New(host.Options{OnCreditStarve: func() { rec.NoteCreditStarvation() }})
	h.Register("http", httpadapter.New())
	h.Register("grpc", grpcadapter.New())
	defer func() { _ = h.Shutdown(context.Background()) }()

	adapterPort, err := h.Port("http")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	grpcPort, err := h.Port("grpc")
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	prep := map[string]string{
		"allow_hosts": strings.Join(allowList(allow), ","),
		"lab":         fmt.Sprintf("%t", cfg.Lab),
		"synthetic":   "true",
	}
	if err := adapterPort.Prepare(ctx, nil, prep); err != nil {
		return Summary{ExitCode: 3}, err
	}
	if err := grpcPort.Prepare(ctx, nil, prep); err != nil {
		return Summary{ExitCode: 3}, err
	}
	wrapped := &markingPort{inner: adapterPort, grpc: grpcPort, runID: cfg.RunID}

	pipe, err := pfotel.NewPipeline(ctx, pfotel.Config{
		ServiceName: "pulseforge",
		Endpoint:    cfg.OTELEndpoint,
		Insecure:    cfg.OTELInsecure,
	})
	if err != nil {
		return Summary{ExitCode: 3}, err
	}
	defer func() { _ = pipe.Shutdown(context.Background()) }()

	engine := cfg.Correlator
	if engine == nil {
		engine = correlator.New()
	}

	keys := metricKeys(cfg.Plan)
	var (
		mu      sync.Mutex
		failed  uint64
		started uint64
		done    uint64
		traces  []interp.StepTrace
		lag     []int64
	)
	var admitMisses atomic.Int64
	var aborted atomic.Bool
	runCtx, abortRun := context.WithCancel(ctx)
	defer abortRun()

	queueCap := cfg.QueueCap
	if queueCap <= 0 {
		queueCap = 64
	}
	queues := make([]chan scheduler.Dispatch, cfg.Executors)
	for i := range queues {
		queues[i] = make(chan scheduler.Dispatch, queueCap)
	}
	pool := interp.NewPool(cfg.Executors, sessionSlots(cfg.Plan), 0)
	clock := port.NewSystem()
	start := clock.Mono()
	wallStart := time.Now()

	var wg sync.WaitGroup
	worker := func(q <-chan scheduler.Dispatch) {
		defer wg.Done()
		for d := range q {
			now := clock.Mono()
			delta := now - d.Arrival.IntendedMono
			if delta < 0 {
				delta = 0
			}
			rec.NoteLag(delta)
			mu.Lock()
			lag = append(lag, delta)
			mu.Unlock()
			if cfg.Hold != nil {
				cfg.Hold(runCtx)
			}
			_ = hooks.SessionAll(runCtx)
			slots := rowSlots(tables)
			startedAt := time.Now()
			sctx, endSpan := pipe.StartSession(runCtx, "session")
			res, err := interp.Execute(sctx, interp.Request{
				Plan:         cfg.Plan,
				Scenario:     d.Arrival.Scenario,
				Seed:         int64(cfg.Plan.GetHeader().GetSeed()),
				Shard:        int64(cfg.ShardID),
				ArrivalIndex: int64(d.Arrival.Index),
				SessionKey:   fmt.Sprintf("%s-%d-%d", cfg.RunID, d.Arrival.Scenario, d.Arrival.Index),
				Clock:        port.NewSystem(),
				Adapter:      wrapped,
				Correlator:   engine,
				Debug:        cfg.Debug,
				InitialSlots: slots,
				Pool:         pool,
			})
			endSpan()
			latency := time.Since(startedAt).Nanoseconds()
			if latency < 1000 {
				latency = 1000
			}
			mu.Lock()
			started++
			if err != nil || res.Status != interp.StatusCompleted {
				failed++
				rec.Add("ops.errors", 1)
			} else {
				done++
				rec.Add("ops.completed", 1)
			}
			for _, key := range keys {
				rec.Add(key, 1)
				rec.Observe(key, latency)
			}
			if cfg.Debug && len(res.Trace) > 0 {
				traces = append(traces, res.Trace...)
			}
			mu.Unlock()
		}
	}
	for i := 0; i < cfg.Executors; i++ {
		wg.Add(1)
		go worker(queues[i])
	}

	misses, err := scheduler.Run(runCtx, cfg.Plan, scheduler.Config{
		Seed:          cfg.Plan.GetHeader().GetSeed(),
		ShardID:       cfg.ShardID,
		ShardCount:    cfg.ShardCount,
		ExecutorCount: cfg.Executors,
		MaxArrivals:   maxArrivals,
		StartMono:     start,
		EndMono:       start + int64(hard),
		OnlyScenarios: cfg.Scenarios,
	}, clock, func(d scheduler.Dispatch) {
		ex := d.Executor
		if ex < 0 || ex >= len(queues) {
			ex = 0
		}
		select {
		case queues[ex] <- d:
		default:
			admitMisses.Add(1)
			switch scenarioPolicy(cfg.Plan, d.Arrival.Scenario) {
			case "Drop":
				rec.NoteMiss(string(scheduler.CauseDropPolicy))
			case "Abort":
				rec.NoteMiss("abort")
				aborted.Store(true)
				abortRun()
			default:
				rec.NoteMiss(string(scheduler.CauseQueueFull))
			}
		}
	})
	for i := range queues {
		close(queues[i])
	}
	wg.Wait()

	for _, m := range misses {
		rec.NoteMiss(string(m.Cause))
	}
	rec.SampleCPU()
	pipe.RecordCounters(ctx, rec.Counters())
	for series, hist := range rec.Histograms() {
		pipe.RecordLatency(ctx, series, histogramP99(hist))
	}
	totalMisses := len(misses) + int(admitMisses.Load())
	writeStatus(cfg.Status, started, done, failed, totalMisses, lag)
	if err != nil && started == 0 && !aborted.Load() {
		return Summary{ExitCode: 3}, err
	}

	report := verdict.Evaluate(verdict.Input{
		Plan:       cfg.Plan,
		Counters:   rec.Counters(),
		Histograms: rec.Histograms(),
		Gates:      cfg.Gates,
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
	} else if report.ExitCode == 0 && failed > 0 {
		report.ExitCode = 1
		report.ObjectiveFail = true
	}

	journeys := &evidencev0.JourneyOutcomes{
		JourneysStarted:   started,
		JourneysCompleted: done,
		JourneysFailed:    failed,
	}
	if werr := bundle.Write(cfg.OutDir, bundle.Files{
		RunID:         cfg.RunID,
		Plan:          cfg.Plan,
		StartUnixNano: wallStart.UnixNano(),
		EndUnixNano:   time.Now().UnixNano(),
		WorkerIDs:     []string{"local"},
		Counters:      rec.Counters(),
		Histograms:    rec.Histograms(),
		Journeys:      journeys,
		Validity:      report.Validity,
		Objectives:    report.Objectives,
		Environment:   map[string]any{"go": "standalone"},
		Shards:        map[string]any{"shard": cfg.ShardID, "count": cfg.ShardCount},
		Adapters:      map[string]any{"http": "builtin", "grpc": "builtin"},
		Samples:       []string{},
		Ambiguous:     []string{},
	}); werr != nil {
		return Summary{ExitCode: 3, Report: report, Trace: traces}, werr
	}
	return Summary{
		ExitCode:   report.ExitCode,
		Report:     report,
		BundleDir:  cfg.OutDir,
		Dispatched: started,
		Misses:     totalMisses,
		Failed:     failed,
		Trace:      traces,
	}, nil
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

func scenarioPolicy(plan *planv0.Plan, scenario uint32) string {
	if plan == nil || int(scenario) >= len(plan.GetScenarios()) || plan.Scenarios[scenario] == nil {
		return "Queue"
	}
	switch plan.Scenarios[scenario].GetOverloadPolicy() {
	case "Drop", "Queue", "Abort":
		return plan.Scenarios[scenario].GetOverloadPolicy()
	default:
		return "Queue"
	}
}

func histogramP99(h *hdr.Histogram) int64 {
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	return h.ValueAtQuantile(99)
}

func writeStatus(w io.Writer, started, done, failed uint64, misses int, lag []int64) {
	if w == nil {
		return
	}
	p99 := scheduler.P99(lag)
	fmt.Fprintf(w, "arrivals %d completed %d failed %d missed %d p99_sched_lag_ns %d\n",
		started, done, failed, misses, p99)
}

func rowSlots(set *data.Set) []string {
	if set == nil {
		return nil
	}
	row, err := set.Next(0)
	if err != nil || len(row) == 0 {
		return nil
	}
	keys := make([]string, 0, len(row))
	for k := range row {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = row[k]
	}
	return out
}

func metricKeys(plan *planv0.Plan) []string {
	var keys []string
	for _, m := range plan.GetMetrics() {
		if m == nil {
			continue
		}
		keys = append(keys, m.GetScenario()+"."+m.GetStep()+"."+m.GetMeasure())
	}
	return keys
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
	return rep, nil
}
