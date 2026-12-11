package opmeta

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

func TestPhasesMatchContract(t *testing.T) {
	want := []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"}
	if !slices.Equal(Phases, want) {
		t.Fatalf("Phases = %v, want %v", Phases, want)
	}
	if len(Phases) != NumPhases {
		t.Fatalf("NumPhases = %d, len(Phases) = %d", NumPhases, len(Phases))
	}
	for i, p := range Phases {
		if got := PhaseIndex(p); got != i {
			t.Errorf("PhaseIndex(%q) = %d, want %d", p, got, i)
		}
		if !ValidPhaseName(p) {
			t.Errorf("canonical %q not valid", p)
		}
	}
	for _, old := range []string{"pool_wait", "ttfb", "transfer", ""} {
		if PhaseIndex(old) != -1 {
			t.Errorf("PhaseIndex(%q) should be -1", old)
		}
	}
}

func TestValidPhaseName(t *testing.T) {
	for name, ok := range map[string]bool{
		"handshake": true, "rtt": true, "a": true, "a1_b2": true,
		"abcdefghijklmnopqrstuvwxyz012345":  true,  // 32 chars
		"abcdefghijklmnopqrstuvwxyz0123456": false, // 33 chars
		"":                                  false, "1abc": false, "_x": false, "Dns": false, "dns-time": false,
		"dns.time": false, "dns time": false, "é": false,
	} {
		if got := ValidPhaseName(name); got != ok {
			t.Errorf("ValidPhaseName(%q) = %v, want %v", name, got, ok)
		}
	}
}

func TestPhasesFrom(t *testing.T) {
	ps := PhasesFrom(map[string]int64{
		"dns": 5, "waiting": 7, "connect": -3, "rtt": 9, "handshake": 4, "Bad-Name": 1,
	})
	if !ps.Has(1) || ps.Nanos[1] != 5 || !ps.Has(5) || ps.Nanos[5] != 7 {
		t.Fatalf("canonical phases: %+v", ps)
	}
	if !ps.Has(2) || ps.Nanos[2] != 0 {
		t.Fatalf("negative connect should be reported as 0: %+v", ps)
	}
	if ps.Has(0) || ps.Has(3) {
		t.Fatalf("unreported phases set: %+v", ps)
	}
	if want := []Phase{{"handshake", 4}, {"rtt", 9}}; !slices.Equal(ps.Extra, want) {
		t.Fatalf("Extra = %v, want %v", ps.Extra, want)
	}
	var names []string
	ps.Each(func(n string, _ int64) { names = append(names, n) })
	if want := []string{"dns", "connect", "waiting", "handshake", "rtt"}; !slices.Equal(names, want) {
		t.Fatalf("Each order = %v, want %v", names, want)
	}
	if e := PhasesFrom(nil); !e.Empty() || e.Extra != nil {
		t.Fatalf("empty map: %+v", e)
	}
}

func TestPhasesFromCapsExtras(t *testing.T) {
	m := map[string]int64{}
	for i := range 20 {
		m[fmt.Sprintf("x%02d", i)] = int64(i)
	}
	if got := len(PhasesFrom(m).Extra); got != MaxPhaseNames-NumPhases {
		t.Fatalf("extras kept = %d, want %d", got, MaxPhaseNames-NumPhases)
	}
}

func TestPhaseNamesCap(t *testing.T) {
	var n PhaseNames
	for i := range 12 {
		s := PhaseSet{Mask: 1, Extra: []Phase{{fmt.Sprintf("x%02d", i), 1}}}
		n.Filter(&s)
		admitted := i < MaxPhaseNames-NumPhases
		if (len(s.Extra) == 1) != admitted {
			t.Fatalf("name %d: kept=%v, want admitted=%v", i, len(s.Extra) == 1, admitted)
		}
		if s.Mask != 1 {
			t.Fatal("canonical phases must pass")
		}
	}
	// A name admitted earlier still passes once the cap is reached.
	s := PhaseSet{Extra: []Phase{{"x00", 1}, {"zz", 2}, {"x01", 3}}}
	n.Filter(&s)
	if want := []Phase{{"x00", 1}, {"x01", 3}}; !slices.Equal(s.Extra, want) {
		t.Fatalf("after cap: %v, want %v", s.Extra, want)
	}
}

func TestAddBytes(t *testing.T) {
	op := &Op{}
	ctx := With(context.Background(), op)
	AddBytes(ctx, 10, 20)
	AddBytes(ctx, -1, 5)
	AddBytes(context.Background(), 100, 100)
	if s, r := op.Bytes(); s != 10 || r != 25 {
		t.Fatalf("Bytes = %d/%d", s, r)
	}
}

func BenchmarkPhasesFrom(b *testing.B) {
	m := map[string]int64{"blocked": 1, "dns": 2, "connect": 3, "tls": 4, "sending": 5, "waiting": 6, "receiving": 7}
	b.ReportAllocs()
	for b.Loop() {
		_ = PhasesFrom(m)
	}
}
