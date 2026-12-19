package run

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
)

// vuShard is the shard closed-loop users are split by: VUShardID and
// VUShardCount when the count is set, else ShardID and ShardCount. The
// returned count is at least 1.
func (c Config) vuShard() (id, count uint32) {
	id, count = c.ShardID, c.ShardCount
	if c.VUShardCount > 0 {
		id, count = c.VUShardID, c.VUShardCount
	}
	return id, max(count, 1)
}

// vuUser is one closed-loop user of this shard.
type vuUser struct {
	scenario uint32
	// local is the user's number on this shard, from 0.
	local uint64
	// global is the user's number across all shards; the ramp starts users
	// in this order.
	global int
	// stride is how many users this shard runs for the scenario.
	stride uint64
	vus    scheduler.VUs
}

// shardVUs lists this shard's closed-loop users of one scenario: shard id
// of count takes users id, id+count, id+2*count, ... of the scenario's
// total.
func shardVUs(scenario uint32, vus scheduler.VUs, id, count uint32) []vuUser {
	users := scheduler.ShardUsers(vus.Users, id, count)
	out := make([]vuUser, users)
	for u := range out {
		out[u] = vuUser{
			scenario: scenario,
			local:    uint64(u),
			global:   int(uint64(u)*uint64(count) + uint64(id)),
			stride:   uint64(users),
			vus:      vus,
		}
	}
	return out
}

// journeyIndex is the user's iter-th journey index: unique per scenario
// across users and shards, because it is id modulo count and unique per
// (iter, local user) within the shard.
func (u vuUser) journeyIndex(iter uint64, id, count uint32) uint64 {
	return (iter*u.stride+u.local)*uint64(count) + uint64(id)
}

// plannedVUs is how many closed-loop users this shard runs at its peak:
// planVUs without building the list.
func plannedVUs(cfg Config) int {
	id, count := cfg.vuShard()
	n := 0
	for si, sc := range cfg.Plan.GetScenarios() {
		if !scenarioActive(cfg.Scenarios, uint32(si)) {
			continue
		}
		vus, ok, err := scheduler.ParseVUs(sc.GetWorkloadModel())
		if !ok || err != nil {
			continue
		}
		n += int(scheduler.ShardUsers(vus.Users, id, count))
	}
	return n
}

// planVUs lists every closed-loop user this run starts: each active vus
// scenario's share for this shard.
func planVUs(cfg Config) []vuUser {
	id, count := cfg.vuShard()
	var out []vuUser
	for si, sc := range cfg.Plan.GetScenarios() {
		if !scenarioActive(cfg.Scenarios, uint32(si)) {
			continue
		}
		vus, ok, err := scheduler.ParseVUs(sc.GetWorkloadModel())
		if !ok || err != nil {
			continue
		}
		out = append(out, shardVUs(uint32(si), vus, id, count)...)
	}
	return out
}

// startVUs starts every closed-loop user: each runs the journey back to
// back (with its think time between iterations) until the schedule ends,
// or until it has run its iterations when the workload caps them.
// User i records into lane i of the recorder's lanes, round robin. Wait on
// the returned group.
func (r *runner) startVUs() *sync.WaitGroup {
	var wg sync.WaitGroup
	users := planVUs(r.cfg)
	if !r.cfg.Debug {
		// The iterations this shard's capped users are to run, so finish
		// can count the ones the run's end left undone.
		var planned uint64
		for _, u := range users {
			planned += u.vus.Iterations
		}
		if planned > 0 {
			r.rec.Add("vu_iterations_planned", planned)
		}
	}
	if r.cfg.Pause != nil && len(users) > 0 {
		r.pause = newPauseGate(r.schedCtx, r.cfg.Pause)
	}
	for i, u := range users {
		rec := r.lane(i)
		wg.Go(func() { r.runVU(rec, u) })
	}
	return &wg
}

// pausePoll is how often the pause gate reads Config.Pause.
const pausePoll = 10 * time.Millisecond

// pauseGate turns the Pause poll into a broadcast: one goroutine reads
// Config.Pause and paused users wait on a channel closed at resume. Each
// paused user used to poll every 10 ms itself, so 100,000 paused users
// woke 10 million times a second.
type pauseGate struct {
	mu     sync.Mutex
	paused bool
	// resumed is closed when the current pause ends.
	resumed chan struct{}
}

func newPauseGate(ctx context.Context, paused func() bool) *pauseGate {
	g := &pauseGate{resumed: make(chan struct{})}
	g.set(paused())
	go func() {
		t := time.NewTicker(pausePoll)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				g.set(false)
				return
			case <-t.C:
				g.set(paused())
			}
		}
	}()
	return g
}

func (g *pauseGate) set(paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if paused == g.paused {
		return
	}
	g.paused = paused
	if paused {
		g.resumed = make(chan struct{})
	} else {
		close(g.resumed)
	}
}

// wait reports whether load is paused and, if so, the channel closed when
// it resumes.
func (g *pauseGate) wait() (<-chan struct{}, bool) {
	if g == nil {
		return nil, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.resumed, g.paused
}

// runVU is one closed-loop user's loop. rec is the user's lane.
func (r *runner) runVU(rec *record.Recorder, u vuUser) {
	cfg := r.cfg
	clock := r.clock
	schedCtx := r.schedCtx
	id, count := cfg.vuShard()
	// activeVU tracks whether this user counts toward the live VU gauge:
	// it is inside the target, not waiting for it.
	activeVU := false
	setActive := func(on bool) {
		if on != activeVU {
			activeVU = on
			if on {
				enter(&r.live.vus, &r.live.vusPeak)
				r.obs.userActive(u.scenario, 1)
			} else {
				r.live.vus.Add(-1)
				r.obs.userActive(u.scenario, -1)
			}
		}
	}
	defer setActive(false)
	// The user's iterations share a connection group, so the HTTP
	// adapter keeps the user on the same connections (and, with
	// connectionMode perUser, on connections of its own).
	group := "u-" + strconv.FormatUint(uint64(u.scenario), 10) + "-" + strconv.Itoa(u.global)
	uctx := opmeta.WithConnGroup(r.ctx, group)
	// With connectionMode perUser the group's connections are the user's
	// own: close them when the user leaves (ramps down or is done), or
	// the run holds the sockets of every user it ever had. The HTTP
	// adapter closes a group by its key; other adapters ignore it.
	leave := func() {
		if r.closeJourney != nil {
			r.closeJourney(group)
		}
	}
	defer leave()
	var iter uint64
	if u.vus.Iterations > 0 && !cfg.Debug {
		// However the user stops (the end of the schedule, a signal, data
		// running out), count the iterations of its cap it never started.
		// Per user, so uncapped users in the same run cannot offset it.
		defer func() {
			if iter < u.vus.Iterations {
				rec.Add("vu_iterations_not_run", u.vus.Iterations-iter)
			}
		}()
	}
	// Users stop starting iterations when the schedule ends; an iteration
	// in flight then has the graceful stop to finish.
	for !r.scheduleEnded() {
		if u.vus.Iterations > 0 && iter >= u.vus.Iterations {
			// The user has run its iterations and is done for good.
			return
		}
		if resumed, paused := r.pause.wait(); paused {
			// A paused user runs no iterations: count the time, so a
			// closed-loop run shows (and the controller can judge) the
			// load it did not send, as open-loop runs count "paused".
			t0 := clock.Mono()
			select {
			case <-resumed:
			case <-schedCtx.Done():
			}
			rec.Add("vu_paused_nano", uint64(max(clock.Mono()-t0, 0)))
			if schedCtx.Err() != nil {
				return
			}
			continue
		}
		elapsed := time.Duration(clock.Mono() - r.start)
		if !(float64(u.global) < u.vus.Target(elapsed)) {
			if activeVU {
				leave()
			}
			setActive(false)
			next, ok := u.vus.NextActive(u.global, elapsed)
			if !ok {
				return
			}
			// Sleep until the user's own start; the end of the run
			// wakes it (schedCtx), and a pause is seen when it wakes.
			wait := max(next-elapsed, time.Millisecond)
			if clock.Sleep(schedCtx, wait) != nil {
				return
			}
			continue
		}
		setActive(true)
		index := u.journeyIndex(iter, id, count)
		iter++
		rec.Add("vu_iterations", 1)
		if r.runJourney(uctx, rec, u.scenario, index, clock.Mono()) {
			// The data ran out: every later iteration would fail the
			// same way, so the user stops after recording this one
			// rather than loop on data_exhausted (hot, with no think
			// time) until the schedule ends.
			return
		}
		if cfg.Debug {
			// --debug traces one journey per user, not an unbounded
			// stream of them.
			return
		}
		// think may be a range: a seeded uniform draw per user and
		// iteration.
		if th := u.vus.ThinkFor(cfg.Plan.GetHeader().GetSeed(), u.scenario, uint64(u.global), iter); th > 0 && clock.Sleep(schedCtx, th) != nil {
			return
		}
	}
}

// scheduleEnded reports whether the schedule is over: its context is done,
// or the monotonic clock has reached the schedule's end. The context is
// cancelled by a timer that can fire a little late, so a user finishing an
// iteration in that gap would otherwise start one more after the end.
func (r *runner) scheduleEnded() bool {
	return r.schedCtx.Err() != nil || (r.endMono > 0 && r.clock.Mono() >= r.endMono)
}
