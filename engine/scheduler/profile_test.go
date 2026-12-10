package scheduler

import (
	"math"
	"testing"
	"time"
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
	for s := uint32(0); s < 3; s++ {
		total += ShardUsers(10, s, 3)
	}
	if total != 10 || ShardUsers(10, 0, 3) != 4 || ShardUsers(10, 2, 3) != 3 {
		t.Fatalf("shard split %d", total)
	}
}
