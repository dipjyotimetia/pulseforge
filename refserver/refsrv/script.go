package refsrv

import (
	"encoding/json"
	"math"
	"math/rand"
	"sync"
	"time"
)

// LatencyKind selects the service-time distribution.
type LatencyKind string

const (
	LatencyFixed       LatencyKind = "fixed"
	LatencyBimodal     LatencyKind = "bimodal"
	LatencyHeavyTailed LatencyKind = "heavy_tailed"
)

// LatencyScript configures synthetic service time per request.
type LatencyScript struct {
	Kind LatencyKind `json:"kind"`

	FixedNS int64 `json:"fixed_ns,omitempty"`

	// Bimodal: two modes with given weights (0–1, should sum to ~1).
	LowNS      int64   `json:"low_ns,omitempty"`
	HighNS     int64   `json:"high_ns,omitempty"`
	HighWeight float64 `json:"high_weight,omitempty"`

	// Heavy-tailed: lognormal-ish via exp of normal.
	MedianNS float64 `json:"median_ns,omitempty"`
	Sigma    float64 `json:"sigma,omitempty"`
}

// SlowBodyScript trickles the response body.
type SlowBodyScript struct {
	Enabled     bool  `json:"enabled"`
	BytesPerSec int64 `json:"bytes_per_sec"`
	BodyBytes   int   `json:"body_bytes"`
}

// Script is the active behaviour profile for refserver.
type Script struct {
	Latency   LatencyScript  `json:"latency"`
	ErrorRate float64        `json:"error_rate"`
	SlowBody  SlowBodyScript `json:"slow_body"`
	RandSeed  int64          `json:"rand_seed"`
	ResetConn bool           `json:"reset_connection"`

	// StallUntilMono pauses all handlers until this monotonic instant (0 = off).
	StallUntilMono int64 `json:"stall_until_mono_ns,omitempty"`
	// StallFor parses as duration string on ingest (see ApplyScriptJSON).
	stallFor time.Duration
}

type scriptState struct {
	mu     sync.RWMutex
	script Script
	rng    *rand.Rand
}

func newScriptState(seed int64) *scriptState {
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &scriptState{
		script: Script{
			Latency:  LatencyScript{Kind: LatencyFixed, FixedNS: 1_000_000},
			RandSeed: seed,
		},
		rng: rand.New(rand.NewSource(seed)),
	}
}

func (s *scriptState) apply(raw json.RawMessage) error {
	var envelope struct {
		Script
		StallFor string `json:"stall_for"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return err
		}
	}
	cfg := envelope.Script
	if envelope.StallFor != "" {
		d, err := time.ParseDuration(envelope.StallFor)
		if err != nil {
			return err
		}
		cfg.stallFor = d
		cfg.StallUntilMono = time.Now().UnixNano() + d.Nanoseconds()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.RandSeed == 0 {
		cfg.RandSeed = s.script.RandSeed
	}
	if cfg.Latency.Kind == "" {
		cfg.Latency.Kind = LatencyFixed
	}
	if cfg.Latency.Kind == LatencyFixed && cfg.Latency.FixedNS == 0 {
		cfg.Latency.FixedNS = 1_000_000
	}
	*s.rng = *rand.New(rand.NewSource(cfg.RandSeed))
	s.script = cfg
	return nil
}

func (s *scriptState) snapshot() Script {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script
}

func (s *scriptState) sampleServiceTime() time.Duration {
	s.mu.RLock()
	sc := s.script
	rng := s.rng
	s.mu.RUnlock()

	var ns float64
	switch sc.Latency.Kind {
	case LatencyBimodal:
		low, high := float64(sc.Latency.LowNS), float64(sc.Latency.HighNS)
		if sc.Latency.HighWeight > 0 && rng.Float64() < sc.Latency.HighWeight {
			ns = high
		} else {
			ns = low
		}
	case LatencyHeavyTailed:
		median := sc.Latency.MedianNS
		if median <= 0 {
			median = 5_000_000
		}
		sigma := sc.Latency.Sigma
		if sigma <= 0 {
			sigma = 0.8
		}
		ns = median * math.Exp(rng.NormFloat64()*sigma)
	case LatencyFixed, "":
		ns = float64(sc.Latency.FixedNS)
	default:
		ns = float64(sc.Latency.FixedNS)
	}
	if ns < 0 {
		ns = 0
	}
	return time.Duration(ns)
}

func (s *scriptState) shouldError() bool {
	s.mu.RLock()
	rate := s.script.ErrorRate
	rng := s.rng
	s.mu.RUnlock()
	if rate <= 0 {
		return false
	}
	return rng.Float64() < rate
}

func (s *scriptState) shouldReset() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script.ResetConn
}

func (s *scriptState) waitStall() {
	for {
		s.mu.RLock()
		until := s.script.StallUntilMono
		s.mu.RUnlock()
		if until == 0 {
			return
		}
		now := time.Now().UnixNano()
		if now >= until {
			s.mu.Lock()
			if s.script.StallUntilMono == until {
				s.script.StallUntilMono = 0
			}
			s.mu.Unlock()
			return
		}
		time.Sleep(time.Duration(until-now) / 10)
	}
}

func (s *scriptState) slowBody() SlowBodyScript {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.script.SlowBody
}
