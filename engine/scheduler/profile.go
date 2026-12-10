package scheduler

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// stage is one segment of a staged profile: the rate moves linearly from the
// previous stage's target to target over dur.
type stage struct {
	dur    int64   // nanoseconds
	r0, r1 float64 // per second at the segment's start and end
	before float64 // arrivals intended before the segment starts
}

// profile is a piecewise-linear arrival-rate curve. Arrival k is intended at
// the instant the curve's integral reaches k, so a stage holding 100/s for
// 10s yields exactly 1000 evenly spaced arrivals.
type profile struct {
	stages []stage
	total  float64 // arrivals over the whole profile
}

// ParseStages parses "stages:<start>/s,<duration>:<target>/s,..." where each
// duration is a Go duration ("30s", "1m"). The rate ramps linearly from the
// previous target (the start rate for the first stage) to each target. A
// target of 0/s ramps down to nothing.
func parseStages(body string) (profile, error) {
	parts := strings.Split(strings.TrimPrefix(body, "stages:"), ",")
	if len(parts) < 2 {
		return profile{}, fmt.Errorf("scheduler: stages needs a start rate and at least one stage: %q", body)
	}
	prev, err := parseRate(parts[0])
	if err != nil {
		return profile{}, fmt.Errorf("scheduler: stages start %q: %w", parts[0], err)
	}
	var p profile
	for _, part := range parts[1:] {
		durS, rateS, ok := strings.Cut(part, ":")
		if !ok {
			return profile{}, fmt.Errorf("scheduler: stage %q is not <duration>:<rate>/s", part)
		}
		d, err := time.ParseDuration(durS)
		if err != nil || d <= 0 {
			return profile{}, fmt.Errorf("scheduler: stage %q: bad duration", part)
		}
		r, err := parseRate(rateS)
		if err != nil {
			return profile{}, fmt.Errorf("scheduler: stage %q: %w", part, err)
		}
		p.stages = append(p.stages, stage{dur: int64(d), r0: prev, r1: r, before: p.total})
		p.total += (prev + r) / 2 * d.Seconds()
		prev = r
	}
	return p, nil
}

// parseRate reads "N/s" with N >= 0.
func parseRate(s string) (float64, error) {
	num, ok := strings.CutSuffix(s, "/s")
	if !ok {
		return 0, fmt.Errorf("rate %q must end in /s", s)
	}
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("rate %q must be a non-negative number", s)
	}
	return v, nil
}

func (p profile) scaled(w float64) profile {
	out := profile{stages: make([]stage, len(p.stages)), total: p.total * w}
	for i, s := range p.stages {
		out.stages[i] = stage{dur: s.dur, r0: s.r0 * w, r1: s.r1 * w, before: s.before * w}
	}
	return out
}

// count is how many arrivals the profile yields: indexes 0..count-1.
func (p profile) count() uint64 {
	if p.total <= 0 {
		return 0
	}
	return uint64(math.Ceil(p.total - 1e-9))
}

// offset is the time from the profile start at which arrival k is intended.
// It inverts N(t) = r0*t + (r1-r0)/(2D)*t^2 inside the stage holding k, in
// the cancellation-free form t = 2c / (r0 + sqrt(r0^2 + 4ac)).
func (p profile) offset(k uint64) int64 {
	var at int64
	target := float64(k)
	for _, s := range p.stages {
		area := (s.r0 + s.r1) / 2 * float64(s.dur) / 1e9
		if target < s.before+area || s == p.stages[len(p.stages)-1] {
			c := target - s.before
			if c <= 0 {
				return at
			}
			sec := float64(s.dur) / 1e9
			a := (s.r1 - s.r0) / (2 * sec)
			disc := s.r0*s.r0 + 4*a*c
			if disc < 0 {
				disc = 0
			}
			den := s.r0 + math.Sqrt(disc)
			if den <= 0 {
				return at + s.dur
			}
			t := 2 * c / den * 1e9
			if t > float64(s.dur) {
				t = float64(s.dur)
			}
			return at + int64(t)
		}
		at += s.dur
	}
	return at
}

// VUs is a closed-loop workload: a fixed number of virtual users, each
// running the journey back to back with an optional think time between
// iterations, until the hard end.
type VUs struct {
	Users int
	Think time.Duration
}

// ParseVUs reads "vus:N" or "vus:N,think=DUR". ok is false for any other
// workload.
func ParseVUs(workload string) (VUs, bool, error) {
	body, ok := strings.CutPrefix(workload, "vus:")
	if !ok {
		return VUs{}, false, nil
	}
	nS, rest, _ := strings.Cut(body, ",")
	n, err := strconv.Atoi(nS)
	if err != nil || n <= 0 {
		return VUs{}, true, fmt.Errorf("scheduler: vus needs a positive user count: %q", workload)
	}
	v := VUs{Users: n}
	if rest != "" {
		th, ok := strings.CutPrefix(rest, "think=")
		if !ok {
			return VUs{}, true, fmt.Errorf("scheduler: unknown vus option in %q", workload)
		}
		d, err := time.ParseDuration(th)
		if err != nil || d < 0 {
			return VUs{}, true, fmt.Errorf("scheduler: bad think time in %q", workload)
		}
		v.Think = d
	}
	return v, true, nil
}

// ShardUsers is how many of users this shard runs: an even split, with the
// remainder going to the lowest shard ids.
func ShardUsers(users int, shardID, shardCount uint32) int {
	if shardCount <= 1 {
		return users
	}
	n := users / int(shardCount)
	if int(shardID) < users%int(shardCount) {
		n++
	}
	return n
}

// ValidateWorkload reports whether the scheduler can run workload.
func ValidateWorkload(workload string) error {
	_, err := parseWorkload(workload)
	return err
}
