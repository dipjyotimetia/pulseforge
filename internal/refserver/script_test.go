package refserver

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestScriptApply(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr bool
		check   func(t *testing.T, sc Script)
	}{
		{name: "empty keeps defaults", raw: "", check: func(t *testing.T, sc Script) {
			if sc.Latency.Kind != LatencyFixed || sc.Latency.FixedNS != 1_000_000 || sc.RandSeed != 7 {
				t.Fatalf("defaults %+v", sc)
			}
		}},
		{name: "explicit", raw: `{"latency":{"kind":"bimodal","low_ns":1,"high_ns":9,"high_weight":0.5},"rand_seed":3,"error_rate":0.2}`, check: func(t *testing.T, sc Script) {
			if sc.Latency.Kind != LatencyBimodal || sc.RandSeed != 3 || sc.ErrorRate != 0.2 {
				t.Fatalf("script %+v", sc)
			}
		}},
		{name: "stall", raw: `{"stall_for":"1h"}`, check: func(t *testing.T, sc Script) {
			if sc.StallUntilMono <= time.Now().UnixNano() {
				t.Fatalf("stall until %d is not in the future", sc.StallUntilMono)
			}
		}},
		{name: "bad json", raw: `{`, wantErr: true},
		{name: "bad stall", raw: `{"stall_for":"soon"}`, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScriptState(7)
			err := s.apply(json.RawMessage(tt.raw))
			if (err != nil) != tt.wantErr {
				t.Fatalf("apply err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.check != nil {
				tt.check(t, s.snapshot())
			}
		})
	}
}

func TestSampleServiceTime(t *testing.T) {
	tests := []struct {
		name     string
		latency  LatencyScript
		min, max time.Duration
	}{
		{name: "fixed", latency: LatencyScript{Kind: LatencyFixed, FixedNS: 5}, min: 5, max: 5},
		{name: "unknown kind uses fixed", latency: LatencyScript{Kind: "odd", FixedNS: 4}, min: 4, max: 4},
		{name: "negative clamps", latency: LatencyScript{Kind: "odd", FixedNS: -4}, min: 0, max: 0},
		{name: "bimodal low only", latency: LatencyScript{Kind: LatencyBimodal, LowNS: 2, HighNS: 9}, min: 2, max: 2},
		{name: "bimodal high only", latency: LatencyScript{Kind: LatencyBimodal, LowNS: 2, HighNS: 9, HighWeight: 1}, min: 9, max: 9},
		{name: "heavy tailed defaults", latency: LatencyScript{Kind: LatencyHeavyTailed}, min: 1, max: time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScriptState(1)
			s.script.Latency = tt.latency
			for range 20 {
				if d := s.sampleServiceTime(); d < tt.min || d > tt.max {
					t.Fatalf("sample %v outside [%v, %v]", d, tt.min, tt.max)
				}
			}
		})
	}
}

func TestSeededSamplesRepeat(t *testing.T) {
	draw := func() []time.Duration {
		s := newScriptState(1)
		if err := s.apply(json.RawMessage(`{"latency":{"kind":"heavy_tailed","median_ns":1000,"sigma":1},"rand_seed":99}`)); err != nil {
			t.Fatal(err)
		}
		out := make([]time.Duration, 5)
		for i := range out {
			out[i] = s.sampleServiceTime()
		}
		return out
	}
	a, b := draw(), draw()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("seeded samples differ at %d: %v vs %v", i, a, b)
		}
	}
}

func TestShouldError(t *testing.T) {
	for _, tt := range []struct {
		rate float64
		want bool
	}{{0, false}, {-1, false}, {1.1, true}} {
		s := newScriptState(1)
		s.script.ErrorRate = tt.rate
		if got := s.shouldError(); got != tt.want {
			t.Fatalf("rate %v: shouldError = %v", tt.rate, got)
		}
	}
}

func TestWaitStall(t *testing.T) {
	t.Run("expired stall clears", func(t *testing.T) {
		s := newScriptState(1)
		s.script.StallUntilMono = time.Now().Add(-time.Second).UnixNano()
		s.waitStall(t.Context())
		if s.snapshot().StallUntilMono != 0 {
			t.Fatal("expired stall not cleared")
		}
	})
	t.Run("short stall waits", func(t *testing.T) {
		s := newScriptState(1)
		until := time.Now().Add(30 * time.Millisecond)
		s.script.StallUntilMono = until.UnixNano()
		s.waitStall(t.Context())
		if time.Now().Before(until) {
			t.Fatal("returned before the stall ended")
		}
	})
	t.Run("cancel ends wait", func(t *testing.T) {
		s := newScriptState(1)
		s.script.StallUntilMono = time.Now().Add(time.Hour).UnixNano()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		done := make(chan struct{})
		go func() {
			s.waitStall(ctx)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("waitStall ignored its context")
		}
	})
}

func TestTruthLog(t *testing.T) {
	t.Run("ring keeps newest", func(t *testing.T) {
		tl, err := newTruthLog("", 3)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 5 {
			tl.append(TruthRecord{ServiceTimeNS: int64(i)})
		}
		for _, tt := range []struct {
			limit int
			want  []int64
		}{{0, []int64{2, 3, 4}}, {2, []int64{3, 4}}, {10, []int64{2, 3, 4}}} {
			got := tl.query(tt.limit)
			if len(got) != len(tt.want) {
				t.Fatalf("limit %d: %d records", tt.limit, len(got))
			}
			for i, r := range got {
				if r.ServiceTimeNS != tt.want[i] || r.WallTime.IsZero() {
					t.Fatalf("limit %d: record %d = %+v", tt.limit, i, r)
				}
			}
		}
		if err := tl.close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("file", func(t *testing.T) {
		path := t.TempDir() + "/truth.jsonl"
		tl, err := newTruthLog(path, 2)
		if err != nil {
			t.Fatal(err)
		}
		tl.append(TruthRecord{Transport: "http"})
		if err := tl.close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unwritable path", func(t *testing.T) {
		if _, err := newTruthLog(t.TempDir()+"/missing/truth.jsonl", 2); err == nil {
			t.Fatal("opened a log in a missing directory")
		}
	})
}
