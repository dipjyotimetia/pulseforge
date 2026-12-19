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

// arrivalsBy is N(t), the profile's integral from its start to t
// nanoseconds: arrival k is intended at the instant N reaches k. Past the
// last stage it is the whole profile's total.
func (p profile) arrivalsBy(t int64) float64 {
	if t <= 0 {
		return 0
	}
	for _, s := range p.stages {
		if t < s.dur {
			sec := float64(t) / 1e9
			full := float64(s.dur) / 1e9
			return s.before + s.r0*sec + (s.r1-s.r0)/(2*full)*sec*sec
		}
		t -= s.dur
	}
	return p.total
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

// VUs is a closed-loop workload: virtual users, each running the journey
// back to back with an optional think time between iterations. The number
// of active users follows a piecewise-linear target over time: Start users
// at time zero, then each stage moves the target linearly to its Target
// over its Dur, and the last target holds until the hard end. User g (0
// based, counted across shards) is active while g < target, so a ramp
// from 0 to N over R starts user g at g*R/N, as JMeter's ramp-up does.
// A user whose number falls above a falling target finishes its current
// iteration and then waits.
type VUs struct {
	// Users is the most users ever active: the goroutines to start.
	Users int
	// Think is the pause after each iteration. With ThinkMax above it the
	// pause is drawn uniformly from [Think, ThinkMax] (see ThinkFor).
	Think    time.Duration
	ThinkMax time.Duration
	Start    int
	Stages   []VUStage
	// Iterations caps how many times each user runs the journey; 0 is no
	// cap. A capped user stops for good after its last iteration, so the
	// run ends when every user is done or at the hard end, whichever is
	// first.
	Iterations uint64
}

// VUStage moves the user target linearly to Target over Dur.
type VUStage struct {
	Dur    time.Duration
	Target int
}

// ParseVUs reads the closed-loop forms:
//
//	vus:N[,think=DUR][,rampUp=DUR][,iterations=K]  N users, optionally started evenly over rampUp, each running at most K iterations
//	vustages:START,DUR:N[,DUR:N...][,think=DUR]  user target following stages
//
// think may be a range, "think=1s-3s": each pause is drawn uniformly from
// it. A ",gracefulStop=DUR" option (see GracefulStop) is accepted and
// ignored here. ok is false for any other workload.
func ParseVUs(workload string) (VUs, bool, error) {
	if rest, _, _, gerr := splitGraceful(workload); gerr == nil {
		workload = rest
	}
	if body, ok := strings.CutPrefix(workload, "vustages:"); ok {
		v, err := parseVUStages(body, workload)
		return v, true, err
	}
	body, ok := strings.CutPrefix(workload, "vus:")
	if !ok {
		return VUs{}, false, nil
	}
	parts := strings.Split(body, ",")
	n, err := strconv.Atoi(parts[0])
	if err != nil || n <= 0 {
		return VUs{}, true, fmt.Errorf("scheduler: vus needs a positive user count: %q", workload)
	}
	v := VUs{Users: n, Start: n}
	for _, opt := range parts[1:] {
		key, val, _ := strings.Cut(opt, "=")
		switch key {
		case "think":
			lo, hi, err := parseThink(val)
			if err != nil {
				return VUs{}, true, fmt.Errorf("scheduler: bad think time in %q", workload)
			}
			v.Think, v.ThinkMax = lo, hi
		case "rampUp":
			d, err := time.ParseDuration(val)
			if err != nil || d < 0 {
				return VUs{}, true, fmt.Errorf("scheduler: bad rampUp in %q", workload)
			}
			if d > 0 {
				v.Start = 0
				v.Stages = []VUStage{{Dur: d, Target: n}}
			}
		case "iterations":
			k, err := strconv.ParseUint(val, 10, 64)
			if err != nil || k == 0 {
				return VUs{}, true, fmt.Errorf("scheduler: bad iterations in %q: want a positive whole number", workload)
			}
			v.Iterations = k
		default:
			return VUs{}, true, fmt.Errorf("scheduler: unknown vus option in %q", workload)
		}
	}
	return v, true, nil
}

func parseVUStages(body, workload string) (VUs, error) {
	parts := strings.Split(body, ",")
	start, err := strconv.Atoi(parts[0])
	if err != nil || start < 0 {
		return VUs{}, fmt.Errorf("scheduler: vustages needs a start user count >= 0: %q", workload)
	}
	v := VUs{Start: start, Users: start}
	for _, p := range parts[1:] {
		if val, ok := strings.CutPrefix(p, "think="); ok {
			lo, hi, err := parseThink(val)
			if err != nil {
				return VUs{}, fmt.Errorf("scheduler: bad think time in %q", workload)
			}
			v.Think, v.ThinkMax = lo, hi
			continue
		}
		ds, ts, ok := strings.Cut(p, ":")
		if !ok {
			return VUs{}, fmt.Errorf("scheduler: vustages stage %q is not DUR:USERS in %q", p, workload)
		}
		d, err := time.ParseDuration(ds)
		if err != nil || d <= 0 {
			return VUs{}, fmt.Errorf("scheduler: vustages stage %q needs a positive duration", p)
		}
		t, err := strconv.Atoi(ts)
		if err != nil || t < 0 {
			return VUs{}, fmt.Errorf("scheduler: vustages stage %q needs a user count >= 0", p)
		}
		v.Stages = append(v.Stages, VUStage{Dur: d, Target: t})
		v.Users = max(v.Users, t)
	}
	if len(v.Stages) == 0 {
		return VUs{}, fmt.Errorf("scheduler: vustages needs at least one stage: %q", workload)
	}
	if v.Users == 0 {
		return VUs{}, fmt.Errorf("scheduler: vustages never has a user: %q", workload)
	}
	return v, nil
}

// Target is the (fractional) number of users meant to be active at
// elapsed time since the start.
func (v VUs) Target(elapsed time.Duration) float64 {
	from := float64(v.Start)
	at := time.Duration(0)
	for _, st := range v.Stages {
		if elapsed < at+st.Dur {
			frac := float64(elapsed-at) / float64(st.Dur)
			if frac < 0 {
				frac = 0
			}
			return from + (float64(st.Target)-from)*frac
		}
		from = float64(st.Target)
		at += st.Dur
	}
	return from
}

// NextActive is the earliest time at or after elapsed when user (0 based,
// across shards) is active, that is user < Target. ok is false when the
// user never becomes active again.
func (v VUs) NextActive(user int, elapsed time.Duration) (time.Duration, bool) {
	g := float64(user)
	if g < v.Target(elapsed) {
		return elapsed, true
	}
	from := float64(v.Start)
	at := time.Duration(0)
	for _, st := range v.Stages {
		end := at + st.Dur
		to := float64(st.Target)
		if end > elapsed && to > g && to > from {
			// Inside this rising segment the target crosses g at t.
			// The target must exceed g strictly, so step just past the
			// crossing. Callers re-check and wait again if rounding left
			// the user a hair short.
			t := at + time.Duration((g-from)/(to-from)*float64(st.Dur)) + 1
			return min(max(t, elapsed), end), true
		}
		from = to
		at = end
	}
	if g < from {
		return max(elapsed, at), true
	}
	return 0, false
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

// ProfileSpan is how long a workload's designed shape lasts: the sum of
// the stage durations of a stages: profile, or of a closed-loop user ramp
// (vus: with rampUp, or vustages:). ok is false for a workload with no
// length of its own (constant, poisson, ramp, closed, plain vus:N), which
// simply runs for as long as the run does.
func ProfileSpan(workload string) (span time.Duration, ok bool, err error) {
	rest, _, _, gerr := splitGraceful(workload)
	if gerr != nil {
		return 0, false, gerr
	}
	if vus, isVUs, verr := ParseVUs(rest); isVUs {
		if verr != nil {
			return 0, false, verr
		}
		for _, st := range vus.Stages {
			span += st.Dur
		}
		return span, len(vus.Stages) > 0, nil
	}
	m, err := parseWorkload(rest)
	if err != nil {
		return 0, false, err
	}
	if m.kind != modelStages {
		return 0, false, nil
	}
	for _, st := range m.prof.stages {
		span += time.Duration(st.dur)
	}
	return span, true, nil
}

// ArrivalsBeyond is how many of a stages: profile's designed arrivals fall
// after window and are never scheduled, counting only the arrival indexes
// shard shardID of shardCount owns (index mod count). The arrivals at or
// before the window's end are the ones ExpectedArrivals sizes the budget
// for, so the two never count the same arrival. It is zero for every
// other workload.
func ArrivalsBeyond(workload string, window time.Duration, shardID, shardCount uint32) (uint64, error) {
	m, err := parseWorkload(workload)
	if err != nil || m.kind != modelStages || window <= 0 {
		return 0, err
	}
	count := m.prof.count()
	within := uint64(min(math.Ceil(m.prof.arrivalsBy(int64(window))-1e-9)+1, float64(count)))
	if within >= count {
		return 0, nil
	}
	return shardOwned(count, shardID, shardCount) - shardOwned(within, shardID, shardCount), nil
}

// shardOwned is how many of the indexes 0..n-1 shard id of count owns,
// where a shard owns the indexes equal to its id modulo count.
func shardOwned(n uint64, id, count uint32) uint64 {
	if count <= 1 {
		return n
	}
	c := uint64(count)
	return (n + c - 1 - uint64(id)) / c
}
