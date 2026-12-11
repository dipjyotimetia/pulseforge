package scheduler

import (
	"math"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func TestValidateWorkload(t *testing.T) {
	tests := []struct {
		workload string
		wantErr  string // "" means valid
	}{
		{"constant:10/s", ""},
		{"constant:0.5/s", ""},
		{"constant:10/s,weight=2.5", ""},
		{"poisson:3/s", ""},
		{"ramp:1-10/s", ""},
		{"closed:5", ""},
		{"stages:0/s,1s:10/s", ""},
		{"vus:3", ""},
		{"vus:3,think=1s-2s,rampUp=5s", ""},
		{"vustages:0,10s:5,think=1s", ""},
		{"constant:10/s,gracefulStop=30s", ""},
		{"", "unknown workload model"},
		{"constant:10", "unknown workload model"},
		{"constant:0/s", "unknown workload model"},
		{"constant:-1/s", "unknown workload model"},
		{"constant:NaN/s", "unknown workload model"},
		{"constant:Inf/s", "unknown workload model"},
		{"poisson:abc/s", "unknown workload model"},
		{"ramp:10/s", "unknown workload model"},
		{"ramp:-10/s", "unknown workload model"},
		{"ramp:1-0/s", "unknown workload model"},
		{"ramp:1-2", "unknown workload model"},
		{"closed:-1", "unknown workload model"},
		{"closed:x", "unknown workload model"},
		{"bogus:1/s", "unknown workload model"},
		{"constant:1/s,weight=", "unknown workload model"},
		{"constant:1/s,weight=1,x", "unknown workload model"},
		{"constant:1/s,weight=0", "invalid weight"},
		{"constant:1/s,weight=-2", "invalid weight"},
		{"constant:1/s,weight=NaN", "invalid weight"},
		{"stages:0/s", "needs a start rate"},
		{"stages:x,1s:1/s", "stages start"},
		{"stages:0/s,1s:1", "must end in /s"},
		{"stages:0/s,0s:1/s", "bad duration"},
		{"constant:1/s,gracefulStop=1s,gracefulStop=2s", "gracefulStop set twice"},
		{"constant:1/s,gracefulStop=-1s", "bad gracefulStop"},
		{"constant:1/s,gracefulStop=soon", "bad gracefulStop"},
		{"vus:0", "positive user count"},
		{"vus:x", "positive user count"},
		{"vus:2,think=x", "bad think time"},
		{"vus:2,think=2s-1s", "bad think time"},
		{"vus:2,rampUp=-1s", "bad rampUp"},
		{"vus:2,pace=1s", "unknown vus option"},
		{"vustages:-1,1s:2", "start user count >= 0"},
		{"vustages:0", "at least one stage"},
		{"vustages:0,1s:0", "never has a user"},
		{"vustages:0,1s", "is not DUR:USERS"},
		{"vustages:0,0s:2", "positive duration"},
		{"vustages:0,1s:-2", "user count >= 0"},
		{"vustages:0,1s:2,think=bad", "bad think time"},
	}
	for _, tt := range tests {
		t.Run(tt.workload, func(t *testing.T) {
			err := ValidateWorkload(tt.workload)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tt.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "scheduler: ") {
				t.Fatalf("error %q lacks the package prefix", err)
			}
		})
	}
}

func TestParseVUsForms(t *testing.T) {
	tests := []struct {
		workload string
		want     VUs
	}{
		{"vus:4", VUs{Users: 4, Start: 4}},
		{"vus:4,rampUp=0s", VUs{Users: 4, Start: 4}},
		{"vus:4,rampUp=10s", VUs{Users: 4, Start: 0, Stages: []VUStage{{Dur: 10 * time.Second, Target: 4}}}},
		{"vus:4,think=1s-3s", VUs{Users: 4, Start: 4, Think: time.Second, ThinkMax: 3 * time.Second}},
		{"vus:4,gracefulStop=5s", VUs{Users: 4, Start: 4}},
		{"vustages:2,1s:5,2s:1,think=100ms", VUs{Users: 5, Start: 2, Think: 100 * time.Millisecond, ThinkMax: 100 * time.Millisecond,
			Stages: []VUStage{{Dur: time.Second, Target: 5}, {Dur: 2 * time.Second, Target: 1}}}},
	}
	for _, tt := range tests {
		t.Run(tt.workload, func(t *testing.T) {
			got, ok, err := ParseVUs(tt.workload)
			if !ok || err != nil {
				t.Fatalf("ok %v err %v", ok, err)
			}
			if got.Users != tt.want.Users || got.Start != tt.want.Start || got.Think != tt.want.Think ||
				got.ThinkMax != tt.want.ThinkMax || len(got.Stages) != len(tt.want.Stages) {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
			for i := range got.Stages {
				if got.Stages[i] != tt.want.Stages[i] {
					t.Fatalf("stage %d: got %+v, want %+v", i, got.Stages[i], tt.want.Stages[i])
				}
			}
		})
	}
	for _, w := range []string{"constant:1/s", "", "vu:3", "stages:0/s,1s:1/s"} {
		if _, ok, err := ParseVUs(w); ok || err != nil {
			t.Errorf("ParseVUs(%q) = ok %v, err %v; want not closed-loop", w, ok, err)
		}
	}
}

func TestGracefulStop(t *testing.T) {
	tests := []struct {
		workload string
		want     time.Duration
		ok       bool
		wantErr  bool
	}{
		{"constant:1/s", 0, false, false},
		{"constant:1/s,gracefulStop=30s", 30 * time.Second, true, false},
		{"vus:2,gracefulStop=0s,think=1s", 0, true, false},
		// The option is never the model itself.
		{"gracefulStop=1s", 0, false, false},
		{"constant:1/s,gracefulStop=x", 0, false, true},
	}
	for _, tt := range tests {
		d, ok, err := GracefulStop(tt.workload)
		if d != tt.want || ok != tt.ok || (err != nil) != tt.wantErr {
			t.Errorf("GracefulStop(%q) = %v, %v, %v; want %v, %v, err %v", tt.workload, d, ok, err, tt.want, tt.ok, tt.wantErr)
		}
	}
	w := WithGracefulStop("constant:1/s", 1500*time.Millisecond)
	if d, ok, err := GracefulStop(w); err != nil || !ok || d != 1500*time.Millisecond {
		t.Fatalf("round trip %q: %v %v %v", w, d, ok, err)
	}
}

func TestThinkFor(t *testing.T) {
	fixed := VUs{Think: time.Second}
	if got := fixed.ThinkFor(1, 0, 2, 3); got != time.Second {
		t.Fatalf("fixed think %v", got)
	}
	ranged := VUs{Think: time.Second, ThinkMax: 2 * time.Second}
	seen := map[time.Duration]bool{}
	for iter := uint64(0); iter < 200; iter++ {
		d := ranged.ThinkFor(7, 1, 3, iter)
		if d < time.Second || d > 2*time.Second {
			t.Fatalf("iter %d: %v outside [1s, 2s]", iter, d)
		}
		if d != ranged.ThinkFor(7, 1, 3, iter) {
			t.Fatalf("iter %d: not deterministic", iter)
		}
		seen[d] = true
	}
	if len(seen) < 100 {
		t.Fatalf("only %d distinct draws in 200", len(seen))
	}
}

func TestShardUsersEdges(t *testing.T) {
	tests := []struct {
		users           int
		shardID, shards uint32
		want            int
	}{
		{7, 0, 0, 7},
		{7, 0, 1, 7},
		{7, 0, 2, 4},
		{7, 1, 2, 3},
		{2, 2, 3, 0},
		{0, 0, 4, 0},
	}
	for _, tt := range tests {
		if got := ShardUsers(tt.users, tt.shardID, tt.shards); got != tt.want {
			t.Errorf("ShardUsers(%d, %d, %d) = %d, want %d", tt.users, tt.shardID, tt.shards, got, tt.want)
		}
	}
}

func TestExpectedArrivals(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{
		{WorkloadModel: "constant:10/s"},
		{WorkloadModel: "closed:7"},
		{WorkloadModel: "vus:5"},
		nil,
		{WorkloadModel: "ramp:10-30/s"},
		{WorkloadModel: "stages:0/s,1s:10/s,1s:10/s"},
		{WorkloadModel: "poisson:100/s"},
	}}
	total, maxPer, err := ExpectedArrivals(plan, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	// constant 21, closed 7, vus 0, ramp 41, stages 15, poisson 200+6*sqrt(200)+1.
	poisson := uint64(math.Ceil(200+6*math.Sqrt(200))) + 1
	if want := 21 + 7 + 41 + 15 + poisson; total != want || maxPer != poisson {
		t.Fatalf("total %d max %d, want %d max %d", total, maxPer, want, poisson)
	}
	if total, _, err := ExpectedArrivals(plan, 2*time.Second, []uint32{1}); err != nil || total != 7 {
		t.Fatalf("only scenario 1: %d %v", total, err)
	}
	for _, w := range []time.Duration{0, -time.Second} {
		if total, maxPer, err := ExpectedArrivals(plan, w, nil); total != 0 || maxPer != 0 || err != nil {
			t.Fatalf("window %v: %d %d %v", w, total, maxPer, err)
		}
	}
	if total, _, err := ExpectedArrivals(nil, time.Second, nil); total != 0 || err != nil {
		t.Fatalf("nil plan: %d %v", total, err)
	}
	bad := &planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "bogus"}}}
	if _, _, err := ExpectedArrivals(bad, time.Second, nil); err == nil {
		t.Fatal("bad workload accepted")
	}
}

func TestGapFromRate(t *testing.T) {
	tests := []struct {
		rate    float64
		want    int64
		wantErr bool
	}{
		{100, 10_000_000, false},
		{3, 333_333_333, false},
		{2e9, 1, false},
		{0.5, 2_000_000_000, false},
		{1e-30, math.MaxInt64, false},
		{0, 0, true},
		{-1, 0, true},
		{math.NaN(), 0, true},
		{math.Inf(1), 0, true},
	}
	for _, tt := range tests {
		got, err := gapFromRate(tt.rate)
		if got != tt.want || (err != nil) != tt.wantErr {
			t.Errorf("gapFromRate(%v) = %d, %v; want %d, err %v", tt.rate, got, err, tt.want, tt.wantErr)
		}
	}
}

func TestAccountRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name string
		plan *planv0.Plan
		cfg  Config
		want string
	}{
		{"nil plan", nil, Config{}, "nil plan"},
		{"nil scenario", &planv0.Plan{Scenarios: []*planv0.Scenario{nil}}, Config{}, "nil scenario 0"},
		{"negative think", planWith("constant:1/s", "Drop"), Config{Think: -1}, "negative think"},
		{"unknown policy", planWith("constant:1/s", "drop"), Config{}, "unknown overload policy"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Account(tt.plan, tt.cfg, nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
			if _, _, err := Simulate(tt.plan, tt.cfg, nil); err == nil {
				t.Fatal("Simulate accepted it")
			}
		})
	}
}
