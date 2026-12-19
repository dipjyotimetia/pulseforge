package run

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

func TestWithDefaults(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{InFlightCeiling: 7}}}
	tests := []struct {
		name      string
		in        Config
		executors int
		outDir    string
	}{
		{"pool from ceilings", Config{Plan: plan}, 7, "evidence"},
		{"explicit pool kept", Config{Plan: plan, Executors: 3, OutDir: "x"}, 3, "x"},
		{"debug forces one executor", Config{Plan: plan, Executors: 3, Debug: true}, 1, "evidence"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := withDefaults(tc.in)
			if got.Executors != tc.executors || got.OutDir != tc.outDir {
				t.Fatalf("executors %d out %q, want %d %q", got.Executors, got.OutDir, tc.executors, tc.outDir)
			}
			if !strings.HasPrefix(got.RunID, "run-") && tc.in.RunID == "" {
				t.Fatalf("run id %q", got.RunID)
			}
		})
	}
}

func TestPlanHardEnd(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	abs := now.Add(5 * time.Second).UnixNano()
	tests := []struct {
		name string
		cfg  Config
		want time.Duration
	}{
		{"default", Config{Plan: &planv0.Plan{}}, defaultHardEnd},
		{"config wins", Config{Plan: withHardEnd(int64(time.Minute)), HardEnd: 2 * time.Second}, 2 * time.Second},
		{"plan duration", Config{Plan: withHardEnd(int64(3 * time.Second))}, 3 * time.Second},
		{"plan deadline is time left", Config{Plan: withHardEnd(abs)}, 5 * time.Second},
		{"past deadline falls back", Config{Plan: withHardEnd(now.Add(-time.Second).UnixNano())}, defaultHardEnd},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := planHardEnd(tc.cfg, now); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func withHardEnd(raw int64) *planv0.Plan {
	return &planv0.Plan{Header: &planv0.Header{HardEndUnixNano: raw}}
}

func TestBudgetWindow(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	tests := []struct {
		name string
		cfg  Config
		hard time.Duration
		want time.Duration
	}{
		{"standalone is hard", Config{}, 10 * time.Second, 10 * time.Second},
		{"deadline shortens", Config{HardEndUnix: now.Add(4 * time.Second).UnixNano()}, 10 * time.Second, 4 * time.Second},
		{"late joiner sized over whole schedule", Config{
			StartUnixNano: now.Add(-6 * time.Second).UnixNano(),
			HardEndUnix:   now.Add(4 * time.Second).UnixNano(),
		}, 10 * time.Second, 10 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := budgetWindow(tc.cfg, tc.hard, now); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestRunDeadline(t *testing.T) {
	start := time.Unix(2_000_000_000, 0)
	tests := []struct {
		name     string
		cfg      Config
		hard     time.Duration
		wantHard time.Duration
		wantEnd  int64
	}{
		{"relative", Config{Plan: &planv0.Plan{}}, 3 * time.Second, 3 * time.Second, start.Add(3 * time.Second).UnixNano()},
		{"worker deadline shortens", Config{Plan: &planv0.Plan{}, HardEndUnix: start.Add(time.Second).UnixNano()}, 3 * time.Second, time.Second, start.Add(time.Second).UnixNano()},
		{"plan deadline", Config{Plan: withHardEnd(start.Add(2 * time.Second).UnixNano())}, 9 * time.Second, 2 * time.Second, start.Add(2 * time.Second).UnixNano()},
		{"passed deadline keeps a millisecond", Config{Plan: &planv0.Plan{}, HardEndUnix: start.Add(-time.Second).UnixNano()}, time.Second, time.Millisecond, start.Add(-time.Second).UnixNano()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hard, end := runDeadline(tc.cfg, tc.hard, start)
			if hard != tc.wantHard || end != tc.wantEnd {
				t.Fatalf("got %v %d want %v %d", hard, end, tc.wantHard, tc.wantEnd)
			}
		})
	}
}

func TestGraceFor(t *testing.T) {
	plan := &planv0.Plan{}
	if got := graceFor(Config{Plan: plan, GracefulStop: time.Second}); got != time.Second {
		t.Fatalf("relative run: %v", got)
	}
	if got := graceFor(Config{Plan: plan, GracefulStop: time.Second, HardEndUnix: 1}); got != 0 {
		t.Fatalf("absolute deadline: %v", got)
	}
}

func TestArrivalBudgetCheck(t *testing.T) {
	tests := []struct {
		name    string
		b       arrivalBudget
		high    bool
		wantErr bool
		warn    string
	}{
		{"under cap", arrivalBudget{maxArrivals: 10, planned: 10}, false, false, ""},
		{"over cap refused", arrivalBudget{maxArrivals: safetyCap + 1, planned: 5}, false, true, ""},
		{"over cap allowed warns", arrivalBudget{planned: safetyCap + 1}, true, false, "--allow-high-load is set"},
		{"truncation warns", arrivalBudget{maxArrivals: 5, expectPer: 10, truncated: 5}, false, false, "--max-arrivals 5 stops a scenario early"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var w strings.Builder
			err := tc.b.check(Config{AllowHighLoad: tc.high, Status: &w})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err %v", err)
			}
			if tc.warn == "" && w.Len() > 0 || tc.warn != "" && !strings.Contains(w.String(), tc.warn) {
				t.Fatalf("status %q, want %q", w.String(), tc.warn)
			}
		})
	}
}

func TestClassifyJourney(t *testing.T) {
	ok := interp.OpSample{OK: true, Completed: 10}
	failedEarly := interp.OpSample{OK: false, Completed: 50}
	failedLate := interp.OpSample{OK: false, Completed: 200}
	unfinished := interp.OpSample{OK: false}
	tolerated := interp.OpSample{OK: false, Tolerated: true, Completed: 10}
	done := interp.StatusCompleted
	tests := []struct {
		name        string
		res         interp.Result
		err         error
		cancelled   bool
		ok, interr  bool
		wantCutCall bool
	}{
		{"completed", interp.Result{Status: done, Ops: []interp.OpSample{ok}}, nil, false, true, false, false},
		{"tolerated failure still ok", interp.Result{Status: done, Ops: []interp.OpSample{tolerated}}, nil, false, true, false, false},
		{"failed op", interp.Result{Status: done, Ops: []interp.OpSample{failedEarly}}, nil, false, false, false, false},
		{"error", interp.Result{Status: done}, errors.New("x"), false, false, false, false},
		{"cut off", interp.Result{Ops: []interp.OpSample{ok, unfinished}}, nil, true, false, true, true},
		{"failed before cut", interp.Result{Ops: []interp.OpSample{failedEarly}}, nil, true, false, false, true},
		{"failed after cut", interp.Result{Ops: []interp.OpSample{failedLate}}, nil, true, false, true, true},
		{"tolerated failure then cut", interp.Result{Ops: []interp.OpSample{tolerated, unfinished}}, nil, true, false, true, true},
		{"ok despite cancel", interp.Result{Status: done, Ops: []interp.OpSample{ok}}, nil, true, true, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			gotOK, gotInt := classifyJourney(tc.res, tc.err, tc.cancelled, func() int64 { called = true; return 100 })
			if gotOK != tc.ok || gotInt != tc.interr || called != tc.wantCutCall {
				t.Fatalf("ok %v interrupted %v cutAt called %v", gotOK, gotInt, called)
			}
		})
	}
}

func TestMissCounters(t *testing.T) {
	tests := []struct {
		cause scheduler.Cause
		want  []string
	}{
		{scheduler.CausePaused, []string{"paused"}},
		{scheduler.CausePastEnd, []string{"past_end"}},
		{scheduler.CauseInFlightCeiling, []string{"in_flight_ceiling_hit", "scheduled", "missed"}},
		{scheduler.CauseQueueBlocked, []string{"scheduled", "missed"}},
		{scheduler.CauseQueueFull, []string{"scheduled", "dropped", "missed"}},
		{scheduler.CauseDropPolicy, []string{"scheduled", "dropped", "missed"}},
	}
	for _, tc := range tests {
		t.Run(string(tc.cause), func(t *testing.T) {
			if got := missCounters(tc.cause); !slices.Equal(got, tc.want) {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestJudgeRun(t *testing.T) {
	tests := []struct {
		name        string
		in          verdict.Report
		aborted     bool
		failed      uint64
		interrupted bool
		exit        int
		invalid     bool
		objFail     bool
		signals     []string
	}{
		{"pass", verdict.Report{}, false, 0, false, 0, false, false, nil},
		// Failed journeys fail the run, but no objective failed.
		{"failed journey fails", verdict.Report{}, false, 2, false, 1, false, false, nil},
		{"gate failure kept", verdict.Report{ExitCode: 1, ObjectiveFail: true}, false, 2, false, 1, false, true, nil},
		{"abort invalid", verdict.Report{}, true, 2, false, 2, true, false, []string{"overload_abort"}},
		{"interrupted invalid", verdict.Report{}, false, 2, true, 2, true, false, []string{"run_interrupted"}},
		{"both", verdict.Report{}, true, 0, true, 2, true, false, []string{"overload_abort", "run_interrupted"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := judgeRun(tc.in, tc.aborted, tc.failed, tc.interrupted)
			var signals []string
			for i := range got.Validity {
				v := &got.Validity[i]
				signals = append(signals, v.Signal)
				if v.Passed {
					t.Fatalf("signal %s passed", v.Signal)
				}
			}
			if tc.name == "failed journey fails" && !got.JourneyFail {
				t.Fatal("journey_fail not set")
			}
			if got.ExitCode != tc.exit || got.Invalid != tc.invalid || got.ObjectiveFail != tc.objFail || !slices.Equal(signals, tc.signals) {
				t.Fatalf("exit %d invalid %v objfail %v signals %v", got.ExitCode, got.Invalid, got.ObjectiveFail, signals)
			}
		})
	}
}

func TestClampEnd(t *testing.T) {
	tests := []struct {
		name                string
		now, hard, lastSnap int64
		want                int64
	}{
		{"now", 100, 200, 50, 100},
		{"capped at hard end", 300, 200, 50, 200},
		{"never before last snapshot", 100, 200, 150, 150},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := clampEnd(tc.now, tc.hard, tc.lastSnap); got != tc.want {
				t.Fatalf("got %d want %d", got, tc.want)
			}
		})
	}
}

func TestRunnerCloseOrder(t *testing.T) {
	var r runner
	var got []int
	for i := range 3 {
		r.onClose(func() { got = append(got, i) })
	}
	r.close()
	r.close()
	if !slices.Equal(got, []int{2, 1, 0}) {
		t.Fatalf("closers ran %v", got)
	}
}

// Closers share one teardown context: not cancelled with the run's
// parent, but bounded by the graceful stop (or minTeardown).
func TestRunnerTeardownContext(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	r := runner{parent: parent, grace: time.Minute}
	var got []context.Context
	for range 2 {
		r.onTeardown(func(ctx context.Context) {
			if ctx.Err() != nil {
				t.Errorf("teardown context already done: %v", ctx.Err())
			}
			got = append(got, ctx)
		})
	}
	start := time.Now()
	r.close()
	if len(got) != 2 || got[0] != got[1] {
		t.Fatal("closers did not share one teardown context")
	}
	d, ok := got[0].Deadline()
	if !ok || d.Before(start.Add(59*time.Second)) || d.After(time.Now().Add(time.Minute)) {
		t.Fatalf("deadline %v (set %t), want the one-minute graceful stop", d, ok)
	}
	if got[0].Err() == nil {
		t.Fatal("teardown context not released after close")
	}
	zero := runner{}
	zero.onTeardown(func(ctx context.Context) {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) < minTeardown-time.Second {
			t.Errorf("zero grace: deadline in %s, want about %s", time.Until(d), minTeardown)
		}
	})
	zero.close()
}

func TestNewMarkingPortRoutes(t *testing.T) {
	ports := map[string]port.AdapterPort{}
	for _, name := range adapterNames {
		ports[name] = &namedPort{name: name}
	}
	kafka := &namedPort{name: "kafka"}
	m := newMarkingPort("r", ports, kafka)
	for kind, want := range map[string]string{
		"get": "http", "unary": "grpc", "bidi": "grpcstream", "ws_send": "websocket",
		"step": "driver", "produce": "kafka",
	} {
		if got := m.pick(kind).(*namedPort).name; got != want {
			t.Errorf("%s routed to %s, want %s", kind, got, want)
		}
	}
	if _, ok := newMarkingPort("r", ports, nil).byKind["produce"]; ok {
		t.Fatal("produce routed without kafka")
	}
}

type namedPort struct {
	port.AdapterPort
	name string
}

// vuShardPlan is a closed-loop plan of users users.
func vuShardPlan(users int) *planv0.Plan {
	return &planv0.Plan{Scenarios: []*planv0.Scenario{
		{WorkloadModel: "poisson:1/s"},
		{WorkloadModel: "vus:" + itoa(uint64(users))},
	}}
}

func TestVUShardDefaultsToShard(t *testing.T) {
	tests := []struct {
		name              string
		cfg               Config
		wantID, wantCount uint32
	}{
		{"unsharded", Config{}, 0, 1},
		{"follows shard", Config{ShardID: 2, ShardCount: 3}, 2, 3},
		{"own vu shard", Config{ShardID: 0, ShardCount: 1, VUShardID: 1, VUShardCount: 4}, 1, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, count := tc.cfg.vuShard()
			if id != tc.wantID || count != tc.wantCount {
				t.Fatalf("got %d/%d want %d/%d", id, count, tc.wantID, tc.wantCount)
			}
		})
	}
}

// Two workers with VU shards 0/2 and 1/2 together run every user of the
// plan once, with disjoint global user numbers and journey indexes, even
// when their open-loop shard says otherwise.
func TestVUShardsSplitUsersAcrossWorkers(t *testing.T) {
	const users, iters = 5, 4
	plan := vuShardPlan(users)
	globals := map[int]bool{}
	indexes := map[uint64]bool{}
	total := 0
	for id := range uint32(2) {
		cfg := Config{Plan: plan, ShardID: 0, ShardCount: 1, VUShardID: id, VUShardCount: 2}
		vid, count := cfg.vuShard()
		for _, u := range planVUs(cfg) {
			if u.scenario != 1 {
				t.Fatalf("open-loop scenario got users: %+v", u)
			}
			total++
			if globals[u.global] {
				t.Fatalf("global user %d twice", u.global)
			}
			globals[u.global] = true
			for iter := range uint64(iters) {
				ix := u.journeyIndex(iter, vid, count)
				if indexes[ix] {
					t.Fatalf("journey index %d twice", ix)
				}
				indexes[ix] = true
			}
		}
	}
	if total != users {
		t.Fatalf("%d users across workers, want %d", total, users)
	}
	for g := range users {
		if !globals[g] {
			t.Fatalf("global user %d never ran", g)
		}
	}
	if len(indexes) != users*iters {
		t.Fatalf("%d journey indexes, want %d", len(indexes), users*iters)
	}
}

// A zero VUShardCount keeps the closed-loop split on ShardID/ShardCount,
// with the user numbers and journey indexes the engine always used.
func TestVUShardZeroKeepsShardSplit(t *testing.T) {
	plan := vuShardPlan(5)
	for id := range uint32(2) {
		cfg := Config{Plan: plan, ShardID: id, ShardCount: 2}
		us := planVUs(cfg)
		if want := scheduler.ShardUsers(5, id, 2); len(us) != want {
			t.Fatalf("shard %d: %d users want %d", id, len(us), want)
		}
		stride := uint64(len(us))
		for user, u := range us {
			if u.global != user*2+int(id) {
				t.Fatalf("shard %d user %d global %d", id, user, u.global)
			}
			for iter := range uint64(3) {
				if got, want := u.journeyIndex(iter, id, 2), (iter*stride+uint64(user))*2+uint64(id); got != want {
					t.Fatalf("index %d want %d", got, want)
				}
			}
		}
	}
}

// End to end: in --debug every user runs one journey, so two VU shards of
// a 4-user scenario dispatch 4 journeys between them whatever ShardID says.
func TestExecuteVUShards(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:4\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	run := func(t *testing.T, cfg Config) uint64 {
		t.Helper()
		cfg.Plan = plan
		cfg.Debug = true
		cfg.OutDir = filepath.Join(t.TempDir(), "out")
		cfg.AllowHosts = []string{"127.0.0.1"}
		sum, err := Execute(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		return sum.Dispatched
	}
	var total uint64
	for id := range uint32(2) {
		total += run(t, Config{ShardID: 0, ShardCount: 3, VUShardID: id, VUShardCount: 2})
	}
	if total != 4 {
		t.Fatalf("VU shards ran %d journeys, want 4", total)
	}
	if got := run(t, Config{ShardID: 1, ShardCount: 2}); got != 2 {
		t.Fatalf("shard 1/2 without a VU shard ran %d, want 2", got)
	}
}

func TestPlanBudget(t *testing.T) {
	// 10/s for 10s: the scheduler counts 101 arrivals (both ends).
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:10/s"}}}
	now := time.Unix(2_000_000_000, 0)
	tests := []struct {
		name                    string
		cfg                     Config
		max, planned, truncated uint64
		explicit                bool
	}{
		{"profile sized", Config{Plan: plan, HardEnd: 10 * time.Second}, 101, 101, 0, false},
		{"explicit cap truncates", Config{Plan: plan, HardEnd: 10 * time.Second, MaxArrivals: 40}, 40, 40, 61, true},
		{"explicit cap above profile", Config{Plan: plan, HardEnd: 10 * time.Second, MaxArrivals: 500}, 500, 101, 0, true},
		{"debug sends one, not truncated", Config{Plan: plan, HardEnd: 10 * time.Second, Debug: true}, 1, 1, 0, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, err := planBudget(tc.cfg, now)
			if err != nil {
				t.Fatal(err)
			}
			if b.maxArrivals != tc.max || b.planned != tc.planned || b.truncated != tc.truncated || b.explicit != tc.explicit {
				t.Fatalf("got %+v", b)
			}
		})
	}
}

// A request cut by the run's end counts as a cut_off failure only when the
// run reached its hard end: a run its caller stopped (SIGINT, a lost
// lease) was stopped early, like an abort, and the cut is not the
// target's.
func TestCutOffCountsOnlyAtTheHardEnd(t *testing.T) {
	op := &interp.OpSample{Dispatched: 1}
	cut := int64(5 * time.Second)
	r := &runner{parent: context.Background(), grace: time.Second}
	if !r.cutOffCounts(op, cut) {
		t.Fatal("a request outstanding through the graceful stop at the hard end did not count")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r = &runner{parent: ctx, grace: time.Second}
	if r.cutOffCounts(op, cut) {
		t.Fatal("a run its caller stopped counted the cut against the target")
	}
}
