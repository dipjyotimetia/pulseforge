package run

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// latencyServer answers /fast after 5ms and /slow after 60ms.
func latencyServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			time.Sleep(60 * time.Millisecond)
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func compileYAML(t *testing.T, src string) *planv0.Plan {
	t.Helper()
	p := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{p}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	return plan
}

func readHist(t *testing.T, dir, series string) (count int64, p50 int64) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "histograms", series+".pb"))
	if err != nil {
		t.Fatalf("series %s: %v", series, err)
	}
	msg := new(evidencev0.Histogram)
	if err := proto.Unmarshal(raw, msg); err != nil {
		t.Fatal(err)
	}
	h, err := evidence.Decompress(msg.GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	return h.TotalCount(), h.ValueAtPercentile(50)
}

// Each step's metric holds only that step's operations, and a later step is
// measured from when the journey reached it, not from the journey's arrival.
func TestPerStepMetrics(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: steps\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 8\n    steps:\n"+
		"      - name: slow\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - name: fast\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n"+
		"metrics:\n  - {scenario: s, step: slow, measure: latency_nano}\n  - {scenario: s, step: fast, measure: latency_nano}\n")
	if got := plan.GetSteps()[0].GetMetricId(); got != 1 {
		t.Fatalf("slow step metric_id %d, want 1", got)
	}
	if got := plan.GetSteps()[1].GetMetricId(); got != 2 {
		t.Fatalf("fast step metric_id %d, want 2", got)
	}
	out := filepath.Join(t.TempDir(), "out")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: out, AllowHosts: []string{"127.0.0.1"}, Executors: 8})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Dispatched == 0 {
		t.Fatal("nothing ran")
	}
	slowN, slowP50 := readHist(t, out, "s.slow.latency_nano")
	fastN, fastP50 := readHist(t, out, "s.fast.latency_nano")
	if slowN != fastN || slowN != int64(sum.Dispatched) {
		t.Fatalf("counts slow %d fast %d journeys %d: each op must land in one series", slowN, fastN, sum.Dispatched)
	}
	if slowP50 < int64(55*time.Millisecond) {
		t.Fatalf("slow p50 %s", time.Duration(slowP50))
	}
	if fastP50 > int64(40*time.Millisecond) {
		t.Fatalf("fast p50 %s includes the slow step", time.Duration(fastP50))
	}
}

// Ops in a forked branch are measured and attributed to their own step.
func TestForkedOpsAreMeasured(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: fork\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:5/s\n    overload: Drop\n    slots: 1\n    inFlight: 8\n    steps:\n"+
		"      - fork: {entry: branch}\n"+
		"      - name: main\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - join: true\n      - end: true\n"+
		"      - name: branch\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n"+
		"metrics:\n  - {scenario: s, step: main, measure: latency_nano}\n  - {scenario: s, step: branch, measure: latency_nano}\n")
	out := filepath.Join(t.TempDir(), "out")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: out, AllowHosts: []string{"127.0.0.1"}, Executors: 8})
	if err != nil {
		t.Fatal(err)
	}
	branchN, branchP50 := readHist(t, out, "s.branch.latency_nano")
	if branchN != int64(sum.Dispatched) || branchN == 0 {
		t.Fatalf("branch ops %d, journeys %d", branchN, sum.Dispatched)
	}
	if branchP50 < int64(55*time.Millisecond) {
		t.Fatalf("branch p50 %s", time.Duration(branchP50))
	}
}

// Arrivals dropped because the executor queue is full count as missed, so
// the missed-arrival gate sees them.
func TestDropsCountAsMissed(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: drops\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:200/s\n    overload: Drop\n    slots: 1\n    inFlight: 400\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Executors: 1, QueueCap: 1})
	if err != nil {
		t.Fatal(err)
	}
	var rate float64
	for i := range sum.Report.Validity {
		v := &sum.Report.Validity[i]
		if v.Signal == "missed_arrival_rate" {
			rate = v.Observed
		}
	}
	if rate < 0.5 {
		t.Fatalf("missed_arrival_rate %.3f: dropped arrivals were not counted", rate)
	}
	if sum.ExitCode != 2 {
		t.Fatalf("exit %d, want invalid", sum.ExitCode)
	}
}

// Arrivals refused at the in-flight ceiling are scheduled as well as
// missed, so the missed-arrival rate stays a fraction of scheduled.
func TestCeilingMissesAreScheduled(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: ceiling\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:200/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	var rate float64
	found := false
	for i := range sum.Report.Validity {
		v := &sum.Report.Validity[i]
		switch v.Signal {
		case "missed_arrival_rate":
			rate = v.Observed
		case "in_flight_ceiling_hit":
			found = !v.Passed
		}
	}
	if !found {
		t.Fatal("ceiling hit not reported")
	}
	if rate <= 0.5 || rate > 1 {
		t.Fatalf("missed_arrival_rate %.3f, want most but not over all of scheduled", rate)
	}
}

// A journey whose op failed before the hard end is a failure, even though
// a forked branch was still running when the hard end cut it off.
func TestEarlyFailureIsNotInterrupted(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(slow.Close)
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused := "http://" + dead.Addr().String() + "/x"
	_ = dead.Close()
	plan := compileYAML(t, "name: early\nseed: 1\nhardEnd: 300ms\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: closed:1\n    slots: 1\n    inFlight: 2\n    steps:\n"+
		"      - fork: {entry: branch}\n"+
		"      - name: main\n        op: http\n        kind: get\n        url: "+refused+"\n        timeout: 2s\n"+
		"      - join: true\n      - end: true\n"+
		"      - name: branch\n        op: http\n        kind: get\n        url: "+slow.URL+"/slow\n        timeout: 5s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Failed != 1 || sum.Interrupted != 0 {
		t.Fatalf("failed %d interrupted %d, want 1 and 0", sum.Failed, sum.Interrupted)
	}
}
