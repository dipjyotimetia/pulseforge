package run

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

func slowSetupPlan(t *testing.T, url string) string {
	t.Helper()
	return "name: setup\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n" +
		"hooks:\n  setup: [\"slow\"]\n" +
		"scenarios:\n  - name: a\n    workload: constant:20/s\n    steps:\n" +
		"      - {name: g, op: http, kind: get, url: " + url + "/fast}\n"
}

func slowHook(_ context.Context, command string) error {
	time.Sleep(1200 * time.Millisecond)
	return nil
}

// A standalone run's clock starts after setup: a setup hook (or a big
// data file) that takes longer than the hard end used to leave a run
// that sent nothing and passed.
func TestStandaloneClockStartsAfterSetup(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, slowSetupPlan(t, srv.URL))
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates(), Hook: slowHook,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 0 || sum.Counters["ops.total"] < 15 {
		t.Fatalf("exit %d with %d requests, want the full 1 s of load after setup (about 20)", sum.ExitCode, sum.Counters["ops.total"])
	}
	raw, err := os.ReadFile(filepath.Join(sum.BundleDir, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		Setup int64 `json:"setup_nano"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	if info.Setup < int64(1200*time.Millisecond) {
		t.Fatalf("setup_nano %v, want the hook's 1.2 s", time.Duration(info.Setup))
	}
}

// A run that intended load and offered none (a run with an absolute
// deadline whose setup outlasted it) measured nothing: it is invalid
// (no_load_offered), not a pass.
func TestNoLoadOfferedIsInvalid(t *testing.T) {
	plan := compileYAML(t, slowSetupPlan(t, "http://127.0.0.1:1"))
	r := &runner{cfg: Config{Plan: plan}, parent: context.Background(), budget: arrivalBudget{planned: 20}}
	if !r.noLoadOffered(map[string]uint64{}) {
		t.Fatal("nothing offered of 20 planned arrivals: want no_load_offered")
	}
	if r.noLoadOffered(map[string]uint64{"scheduled": 1}) {
		t.Fatal("one arrival scheduled is load offered")
	}
	rep := judgeNoLoad(judgeRun(verdict.Report{}, false, 0, false))
	if rep.ExitCode != 2 || !rep.Invalid || len(rep.Validity) != 1 || rep.Validity[0].Signal != "no_load_offered" || rep.Validity[0].Passed {
		t.Fatalf("judged %+v", rep)
	}
	// A fleet worker's share can be empty; its controller judges the load.
	r.cfg.AwaitStart = func(context.Context) (StartWindow, error) { return StartWindow{}, nil }
	if r.noLoadOffered(map[string]uint64{}) {
		t.Fatal("a fleet worker is not judged on its own share")
	}
}

func TestIntendsLoad(t *testing.T) {
	plan := compileYAML(t, "name: vu\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: a\n    workload: vus:2\n    steps:\n      - {name: g, op: http, kind: get, url: http://127.0.0.1:1/x}\n")
	if !intendsLoad(plan, nil, 0) {
		t.Fatal("closed-loop users intend load")
	}
	if intendsLoad(plan, []uint32{5}, 0) {
		t.Fatal("no selected scenario intends no load")
	}
}

// hangPrepare is an adapter whose Prepare never answers on its own, like a
// sidecar that accepted the connection and then hung.
type hangPrepare struct{ phaseAdapter }

func (*hangPrepare) Prepare(ctx context.Context, _, _ map[string]string) error {
	<-ctx.Done()
	return ctx.Err()
}

// With the clock starting after setup, setup's handshakes still have a
// bound (the run's length): an adapter that never finishes Prepare used to
// hold the run for ever.
func TestSetupHandshakesAreBounded(t *testing.T) {
	plan := compileYAML(t, slowSetupPlan(t, "http://127.0.0.1:1"))
	done := make(chan error, 1)
	go func() {
		_, err := Execute(context.Background(), Config{
			Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
			AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates(), GracefulStop: -1,
			Hook:         func(context.Context, string) error { return nil },
			replacePorts: func(p map[string]port.AdapterPort) { p["http"] = &hangPrepare{} },
		})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a Prepare that never answered must fail the run's setup")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("setup hung on an adapter that never answered Prepare")
	}
}
