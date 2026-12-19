package scheduler

import (
	"math"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

func TestStagesHoldAndRamp(t *testing.T) {
	// Hold 100/s for 1s, then ramp to 300/s over 1s, then down to 0 over 1s.
	p, err := parseStages("stages:100/s,1s:100/s,1s:300/s,1s:0/s")
	if err != nil {
		t.Fatal(err)
	}
	// 100 + (100+300)/2 + 300/2 = 100 + 200 + 150.
	if got := p.count(); got != 450 {
		t.Fatalf("count %d, want 450", got)
	}
	if got := p.offset(0); got != 0 {
		t.Fatalf("arrival 0 at %d", got)
	}
	if got := p.offset(50); got != int64(500*time.Millisecond) {
		t.Fatalf("arrival 50 at %s, want 500ms", time.Duration(got))
	}
	// Arrival 100 opens the ramp; arrival 300 is where the ramp ends.
	if got := time.Duration(p.offset(100)); got != time.Second {
		t.Fatalf("arrival 100 at %s", got)
	}
	if got := time.Duration(p.offset(300)); math.Abs(float64(got-2*time.Second)) > float64(time.Microsecond) {
		t.Fatalf("arrival 300 at %s, want 2s", got)
	}
	// Inside the ramp the rate grows, so gaps shrink.
	g1 := p.offset(101) - p.offset(100)
	g2 := p.offset(299) - p.offset(298)
	if !(g2 < g1) {
		t.Fatalf("ramp gaps %d then %d, want shrinking", g1, g2)
	}
	prev := int64(-1)
	for k := uint64(0); k < p.count(); k++ {
		at := p.offset(k)
		if at < prev || at > int64(3*time.Second) {
			t.Fatalf("arrival %d at %d after %d", k, at, prev)
		}
		prev = at
	}
}

func TestStagesFromZero(t *testing.T) {
	p, err := parseStages("stages:0/s,2s:100/s")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.count(); got != 100 {
		t.Fatalf("count %d", got)
	}
	// N(t) = 25 t^2, so arrival 25 is at 1s.
	if got := time.Duration(p.offset(25)); math.Abs(float64(got-time.Second)) > float64(time.Microsecond) {
		t.Fatalf("arrival 25 at %s", got)
	}
}

func TestStagesRejectsBadInput(t *testing.T) {
	for _, s := range []string{"stages:10/s", "stages:x/s,1s:10/s", "stages:0/s,1s:-1/s", "stages:0/s,zz:10/s", "stages:0/s,1s10/s"} {
		if err := ValidateWorkload(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
	if err := ValidateWorkload("stages:0/s,30s:100/s,1m:100/s,weight=2"); err != nil {
		t.Fatal(err)
	}
}

func TestParseVUs(t *testing.T) {
	v, ok, err := ParseVUs("vus:10,think=250ms")
	if !ok || err != nil || v.Users != 10 || v.Think != 250*time.Millisecond {
		t.Fatalf("%+v %v %v", v, ok, err)
	}
	if _, ok, err := ParseVUs("vus:0"); !ok || err == nil {
		t.Fatal("zero users accepted")
	}
	if _, ok, _ := ParseVUs("constant:1/s"); ok {
		t.Fatal("constant parsed as vus")
	}
	total := 0
	for s := range uint32(3) {
		total += ShardUsers(10, s, 3)
	}
	if total != 10 || ShardUsers(10, 0, 3) != 4 || ShardUsers(10, 2, 3) != 3 {
		t.Fatalf("shard split %d", total)
	}
}

func TestVUsRampAndStages(t *testing.T) {
	v, ok, err := ParseVUs("vus:10,think=1s,rampUp=10s")
	if !ok || err != nil || v.Users != 10 || v.Think != time.Second || v.Start != 0 || len(v.Stages) != 1 {
		t.Fatalf("parse rampUp: %+v %v %v", v, ok, err)
	}
	// JMeter ramp-up: user g starts at g*R/N.
	for g, want := range map[int]time.Duration{0: 0, 1: time.Second, 5: 5 * time.Second, 9: 9 * time.Second} {
		at, ok := v.NextActive(g, 0)
		if !ok || at < want || at > want+time.Millisecond {
			t.Errorf("user %d starts at %s want %s", g, at, want)
		}
	}
	if got := v.Target(20 * time.Second); got != 10 {
		t.Errorf("target after ramp %g", got)
	}
	flat, _, _ := ParseVUs("vus:3")
	if flat.Target(0) != 3 || flat.Users != 3 {
		t.Errorf("flat vus %+v", flat)
	}
	if at, ok := flat.NextActive(2, 5*time.Second); !ok || at != 5*time.Second {
		t.Errorf("active user waits: %s %v", at, ok)
	}

	s, ok, err := ParseVUs("vustages:2,10s:6,10s:6,10s:0,think=500ms")
	if !ok || err != nil || s.Users != 6 || s.Start != 2 || s.Think != 500*time.Millisecond || len(s.Stages) != 3 {
		t.Fatalf("parse stages: %+v %v %v", s, ok, err)
	}
	for _, tc := range []struct {
		at   time.Duration
		want float64
	}{{0, 2}, {5 * time.Second, 4}, {15 * time.Second, 6}, {25 * time.Second, 3}, {time.Hour, 0}} {
		if got := s.Target(tc.at); got != tc.want {
			t.Errorf("target(%s) = %g want %g", tc.at, got, tc.want)
		}
	}
	// User 4 joins when the target passes 4 (5s), and after the ramp down
	// passes below it (at 25s target is 3) it never comes back.
	if at, ok := s.NextActive(4, 0); !ok || at < 5*time.Second || at > 5*time.Second+time.Millisecond {
		t.Errorf("user 4 joins at %s %v", at, ok)
	}
	if _, ok := s.NextActive(4, 25*time.Second); ok {
		t.Error("user 4 rejoins after the ramp down")
	}
	// A user above every target never starts.
	if _, ok := s.NextActive(6, 0); ok {
		t.Error("user 6 is never meant to run")
	}

	for _, bad := range []string{
		"vus:3,rampUp=x", "vus:3,ramp=1s", "vustages:", "vustages:0", "vustages:0,10s", "vustages:0,0s:5",
		"vustages:0,10s:-1", "vustages:0,10s:0", "vustages:-1,10s:4", "vustages:0,10s:4,think=-1s",
	} {
		if _, ok, err := ParseVUs(bad); !ok || err == nil {
			t.Errorf("%q: ok %v err %v", bad, ok, err)
		}
		if ValidateWorkload(bad) == nil {
			t.Errorf("%q validated", bad)
		}
	}
}

func TestProfileSpan(t *testing.T) {
	for _, tc := range []struct {
		workload string
		span     time.Duration
		ok       bool
	}{
		{"stages:0/s,2m:200/s,10m:200/s,1m:0/s", 13 * time.Minute, true},
		{"stages:0/s,2m:200/s,weight=0.5", 2 * time.Minute, true},
		{"stages:0/s,30s:10/s,gracefulStop=5s", 30 * time.Second, true},
		{"vus:5,rampUp=30s", 30 * time.Second, true},
		{"vustages:0,1m:8,30s:0", 90 * time.Second, true},
		{"vus:5", 0, false},
		{"constant:5/s", 0, false},
		{"ramp:1-10/s", 0, false},
		{"poisson:3/s", 0, false},
	} {
		span, ok, err := ProfileSpan(tc.workload)
		if err != nil || ok != tc.ok || span != tc.span {
			t.Errorf("ProfileSpan(%q) = %s %v %v, want %s %v", tc.workload, span, ok, err, tc.span, tc.ok)
		}
	}
	if _, _, err := ProfileSpan("stages:bad"); err == nil {
		t.Error("a bad workload must be an error")
	}
}

func TestArrivalsBeyondCountsTheCut(t *testing.T) {
	// 100/s for 200s is 20000 arrivals. A 1s window keeps indexes 0..100
	// (the one at exactly 1s is offered and counted past_end), so 19899
	// are never scheduled.
	const w = "stages:100/s,200s:100/s"
	got, err := ArrivalsBeyond(w, time.Second, 0, 1)
	if err != nil || got != 19899 {
		t.Fatalf("beyond = %d %v, want 19899", got, err)
	}
	if n, _ := ArrivalsBeyond(w, 200*time.Second, 0, 1); n != 0 {
		t.Fatalf("a window as long as the profile cut %d", n)
	}
	if n, _ := ArrivalsBeyond(w, time.Hour, 0, 1); n != 0 {
		t.Fatalf("a longer window cut %d", n)
	}
	// The budget and the cut account for every designed arrival once.
	total, _, err := ExpectedArrivals(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: w}}}, time.Second, nil)
	if err != nil || total+got != 20000 {
		t.Fatalf("expected %d + beyond %d != 20000 (%v)", total, got, err)
	}
	if n, _ := ArrivalsBeyond(w+",weight=0.5", time.Second, 0, 1); n != 9949 {
		t.Fatalf("weighted beyond = %d, want 9949", n)
	}
	var sum uint64
	for id := range uint32(3) {
		n, err := ArrivalsBeyond(w, time.Second, id, 3)
		if err != nil {
			t.Fatal(err)
		}
		sum += n
	}
	if sum != got {
		t.Fatalf("shards sum to %d, want %d", sum, got)
	}
	for _, other := range []string{"constant:100/s", "vus:4,rampUp=1h", "ramp:1-100/s"} {
		if n, err := ArrivalsBeyond(other, time.Second, 0, 1); n != 0 || err != nil {
			t.Fatalf("%s: beyond %d %v", other, n, err)
		}
	}
}

func TestParseVUsIterations(t *testing.T) {
	v, ok, err := ParseVUs("vus:3,iterations=5")
	if !ok || err != nil || v.Iterations != 5 || v.Users != 3 {
		t.Fatalf("vus = %+v %v %v", v, ok, err)
	}
	if v, _, err := ParseVUs("vus:3,think=1s,rampUp=2s,iterations=7"); err != nil || v.Iterations != 7 || len(v.Stages) != 1 {
		t.Fatalf("with options: %+v %v", v, err)
	}
	if v, _, err := ParseVUs("vus:3"); err != nil || v.Iterations != 0 {
		t.Fatalf("no cap: %+v %v", v, err)
	}
	for _, bad := range []string{"vus:3,iterations=0", "vus:3,iterations=-1", "vus:3,iterations=x", "vus:3,iterations=", "vustages:0,1s:2,iterations=3"} {
		if _, _, err := ParseVUs(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
	if err := ValidateWorkload("vus:3,iterations=5,gracefulStop=1s"); err != nil {
		t.Fatalf("with gracefulStop: %v", err)
	}
}
