package controller

import (
	"context"
	"net"
	"reflect"
	"slices"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestAssignSlots(t *testing.T) {
	cases := []struct {
		name    string
		workers int
		closed  []bool
		weights []float64
		want    []slotBinding
	}{
		{
			name:    "mixed plan spreads the users over every worker",
			workers: 3,
			closed:  []bool{false, true},
			weights: []float64{90, 450},
			want: []slotBinding{
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 0, count: 3, vuShard: 0, vuCount: 3},
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 1, count: 3, vuShard: 1, vuCount: 3},
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 2, count: 3, vuShard: 2, vuCount: 3},
			},
		},
		{
			name:    "closed-loop shard is independent of the open-loop split",
			workers: 3,
			closed:  []bool{false, false, true},
			weights: []float64{1, 1, 1000},
			want: []slotBinding{
				{scenarios: []uint32{0, 2}, scenario: 0, shard: 0, count: 2, vuShard: 0, vuCount: 3},
				{scenarios: []uint32{1, 2}, scenario: 1, shard: 0, count: 1, vuShard: 1, vuCount: 3},
				{scenarios: []uint32{0, 2}, scenario: 0, shard: 1, count: 2, vuShard: 2, vuCount: 3},
			},
		},
		{
			name:    "all-vus plan shards data by slot",
			workers: 3,
			closed:  []bool{true, true},
			weights: []float64{10, 20},
			want: []slotBinding{
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 0, count: 3, vuShard: 0, vuCount: 3},
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 1, count: 3, vuShard: 1, vuCount: 3},
				{scenarios: []uint32{0, 1}, scenario: 0, shard: 2, count: 3, vuShard: 2, vuCount: 3},
			},
		},
		{
			name:    "all-open plan keeps the weighted layout",
			workers: 3,
			closed:  []bool{false, false},
			weights: []float64{1, 1},
			want: []slotBinding{
				{scenarios: []uint32{0}, scenario: 0, shard: 0, count: 2},
				{scenarios: []uint32{1}, scenario: 1, shard: 0, count: 1},
				{scenarios: []uint32{0}, scenario: 0, shard: 1, count: 2},
			},
		},
		{
			name:    "fewer workers than open-loop scenarios",
			workers: 2,
			closed:  []bool{false, false, false, true},
			weights: []float64{1, 1, 10, 5},
			want: []slotBinding{
				{scenarios: []uint32{2, 3}, scenario: 2, shard: 0, count: 1, vuShard: 0, vuCount: 2},
				{scenarios: []uint32{0, 1, 3}, scenario: 0, shard: 0, count: 1, vuShard: 1, vuCount: 2},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := assignSlots(tc.workers, tc.closed, tc.weights)
			if err != nil {
				t.Fatal(err)
			}
			// Data rows are split over the whole fleet by slot, whatever
			// the scenario layout.
			for slot := range got {
				if got[slot].dataShard != uint32(slot) || got[slot].dataCount != uint32(tc.workers) {
					t.Fatalf("slot %d data shard %d/%d, want %d/%d", slot, got[slot].dataShard, got[slot].dataCount, slot, tc.workers)
				}
				got[slot].dataShard, got[slot].dataCount = 0, 0
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("assignSlots(%d, %v, %v)\n got %+v\nwant %+v", tc.workers, tc.closed, tc.weights, got, tc.want)
			}
		})
	}
}

// Every open-loop layout matches AssignWeighted over the open-loop
// scenarios alone, whatever closed-loop scenarios sit beside them.
func TestAssignSlotsOpenLoopMatchesAssignWeighted(t *testing.T) {
	for workers := 1; workers <= 6; workers++ {
		want, err := AssignWeighted(workers, []float64{3, 1, 2})
		if err != nil {
			t.Fatal(err)
		}
		got, err := assignSlots(workers, []bool{true, false, false, true, false}, []float64{100, 3, 1, 100, 2})
		if err != nil {
			t.Fatal(err)
		}
		open := []uint32{1, 2, 4}
		for _, a := range want {
			b := got[a.WorkerSlot]
			if b.shard != a.ShardID || b.count != a.ShardCount || !containsIndex(b.scenarios, open[a.ScenarioIndex]) {
				t.Fatalf("workers %d: slot %d binding %+v, want %+v", workers, a.WorkerSlot, b, a)
			}
		}
		for slot, b := range got {
			if b.vuShard != uint32(slot) || b.vuCount != uint32(workers) || !containsIndex(b.scenarios, 0) || !containsIndex(b.scenarios, 3) {
				t.Fatalf("workers %d: slot %d closed-loop share %+v", workers, slot, b)
			}
		}
	}
}

func containsIndex(xs []uint32, x uint32) bool {
	return slices.Contains(xs, x)
}

func TestAssignSlotsErrors(t *testing.T) {
	cases := []struct {
		name    string
		workers int
		closed  []bool
		weights []float64
	}{
		{"no workers", 0, []bool{false}, []float64{1}},
		{"negative workers", -1, []bool{true}, []float64{1}},
		{"no scenarios", 2, nil, nil},
		{"length mismatch", 2, []bool{false, true}, []float64{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := assignSlots(tc.workers, tc.closed, tc.weights); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

func vuPlan(models ...string) *planv0.Plan {
	p := &planv0.Plan{Header: &planv0.Header{Name: "demo", HardEndUnixNano: int64(time.Minute)}}
	for _, m := range models {
		p.Scenarios = append(p.Scenarios, &planv0.Scenario{WorkloadModel: m, InFlightCeiling: 4})
	}
	return p
}

// The register binding carries the slot's closed-loop share, and the
// worker statuses report it.
func TestRegisterBindsClosedLoopShare(t *testing.T) {
	cases := []struct {
		name    string
		plan    *planv0.Plan
		workers int
		want    []*workerv0.RunBinding
	}{
		{
			name:    "mixed",
			plan:    vuPlan("constant:30/s", "vus:15"),
			workers: 3,
			want: []*workerv0.RunBinding{
				{ScenarioIndex: 0, ShardId: 0, ShardCount: 3, ScenarioIndices: []uint32{0, 1}, VuShardId: 0, VuShardCount: 3, DataShardId: 0, DataShardCount: 3},
				{ScenarioIndex: 0, ShardId: 1, ShardCount: 3, ScenarioIndices: []uint32{0, 1}, VuShardId: 1, VuShardCount: 3, DataShardId: 1, DataShardCount: 3},
				{ScenarioIndex: 0, ShardId: 2, ShardCount: 3, ScenarioIndices: []uint32{0, 1}, VuShardId: 2, VuShardCount: 3, DataShardId: 2, DataShardCount: 3},
			},
		},
		{
			name:    "all vus",
			plan:    vuPlan("vus:4", "vus:2,think=1s"),
			workers: 2,
			want: []*workerv0.RunBinding{
				{ScenarioIndex: 0, ShardId: 0, ShardCount: 2, ScenarioIndices: []uint32{0, 1}, VuShardId: 0, VuShardCount: 2, DataShardId: 0, DataShardCount: 2},
				{ScenarioIndex: 0, ShardId: 1, ShardCount: 2, ScenarioIndices: []uint32{0, 1}, VuShardId: 1, VuShardCount: 2, DataShardId: 1, DataShardCount: 2},
			},
		},
		{
			name:    "single worker runs the whole plan",
			plan:    vuPlan("constant:30/s", "vus:15"),
			workers: 1,
			want:    []*workerv0.RunBinding{{ScenarioIndex: 0, ShardId: 0, ShardCount: 1}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, tc.plan, tc.workers)
			for i, want := range tc.want {
				sub := string(rune('a' + i))
				reg, err := f.register(sub)
				if err != nil {
					t.Fatal(err)
				}
				got := proto.CloneOf(reg.GetBinding())
				got.RunId, got.PlanContentDigest, got.HeartbeatIntervalNano, got.MaxUploadBytes, got.UploadStream, got.LiveStepLimit = "", nil, 0, 0, false, 0
				if !proto.Equal(got, want) {
					t.Fatalf("worker %s binding %v, want %v", sub, got, want)
				}
			}
			st := f.m.Status(time.Now())
			for i, ws := range st.GetWorkers() {
				if ws.GetVuShardId() != tc.want[i].GetVuShardId() || ws.GetVuShardCount() != tc.want[i].GetVuShardCount() {
					t.Fatalf("status %v, want vu shard %d/%d", ws, tc.want[i].GetVuShardId(), tc.want[i].GetVuShardCount())
				}
			}
		})
	}
}

// A replacement worker takes over the dead holder's whole binding, its
// closed-loop share included.
func TestFailoverKeepsClosedLoopShare(t *testing.T) {
	f := newFleet(t, vuPlan("constant:10/s", "constant:10/s", "vus:9"), 3)
	regs := map[string]*workerv0.RegisterResponse{}
	for _, sub := range []string{"a", "b", "c"} {
		reg, err := f.register(sub)
		if err != nil {
			t.Fatal(err)
		}
		regs[sub] = reg
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"a", "c"} {
		if up := f.upload(sub, regs[sub].GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 1}}); !up.GetAccepted() {
			t.Fatalf("%s upload %+v", sub, up)
		}
	}
	lapseAll(f.m)
	d, err := f.register("d")
	if err != nil {
		t.Fatalf("replacement: %v", err)
	}
	old, got := regs["b"].GetBinding(), d.GetBinding()
	if got.GetVuShardId() != 1 || got.GetVuShardCount() != 3 {
		t.Fatalf("replacement vu shard %d/%d, want 1/3", got.GetVuShardId(), got.GetVuShardCount())
	}
	if got.GetScenarioIndex() != old.GetScenarioIndex() || got.GetShardId() != old.GetShardId() || got.GetShardCount() != old.GetShardCount() ||
		got.GetVuShardId() != old.GetVuShardId() || got.GetVuShardCount() != old.GetVuShardCount() ||
		!reflect.DeepEqual(got.GetScenarioIndices(), old.GetScenarioIndices()) {
		t.Fatalf("replacement got %v, want b's %v", got, old)
	}
	if d.GetFencingToken() <= regs["b"].GetFencingToken() {
		t.Fatalf("fencing token did not advance: %d <= %d", d.GetFencingToken(), regs["b"].GetFencingToken())
	}
}

// RunWorker hands the binding's closed-loop share to the engine.
func TestRunWorkerAppliesVUShard(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, StartLead: -1})
	plan := vuPlan("constant:10/s", "constant:10/s", "vus:9")
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	// Fill slot 0 so the worker under test gets slot 1: open-loop shard
	// 0 of 1 on scenario 1, closed-loop share 1 of 3.
	if _, err := registerAs(t, m, plan, "first"); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	var saw run.Config
	exec := func(_ context.Context, cfg run.Config) (run.Summary, error) {
		saw = cfg
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "second"), Dial: dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
	if saw.ShardID != 0 || saw.ShardCount != 1 || saw.VUShardID != 1 || saw.VUShardCount != 3 || !reflect.DeepEqual(saw.Scenarios, []uint32{1, 2}) {
		t.Fatalf("binding not applied: shard %d/%d vu %d/%d scenarios %v", saw.ShardID, saw.ShardCount, saw.VUShardID, saw.VUShardCount, saw.Scenarios)
	}
}
