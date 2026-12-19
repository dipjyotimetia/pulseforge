package run

import (
	"fmt"
	"os"
	"runtime/metrics"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"github.com/dipjyotimetia/typhon/internal/sysres"
)

// fdReserve is how many descriptors a run holds back from its journeys,
// so the evidence bundle can still be written when the journeys ran the
// process out of open files.
const fdReserve = 16

// fdHeadroom is the descriptors a run needs besides its connections: the
// bundle, logs, data files, listeners.
const fdHeadroom = 64

// openFileNeed is about how many open files a run of cfg needs at its
// peak: a connection for each closed-loop user and for each journey an
// open-loop scenario with an inFlight ceiling may have in flight, plus
// headroom. A scenario without a ceiling is not counted: its concurrency
// is its rate times its latency, unknown before the run.
func openFileNeed(cfg Config) (need, users, inFlight int) {
	users = plannedVUs(cfg)
	for i, sc := range cfg.Plan.GetScenarios() {
		if sc == nil || !scenarioActive(cfg.Scenarios, uint32(i)) {
			continue
		}
		if _, vu, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); vu {
			continue
		}
		inFlight += int(sc.GetInFlightCeiling())
	}
	return users + inFlight + fdHeadroom + fdReserve, users, inFlight
}

// preflightResources compares what the run needs with the process's
// open-files limit and the kernel's ephemeral port range. A run that
// cannot fit under the open-files limit is refused unless AllowHighLoad
// is set: it would fail its own requests with "too many open files" and
// blame the target. Close calls are warned about.
func preflightResources(cfg Config) error {
	need, users, inFlight := openFileNeed(cfg)
	if users+inFlight == 0 {
		return nil
	}
	if limit := noFileLimit(); limit > 0 {
		switch {
		case uint64(need) > limit && !cfg.AllowHighLoad:
			return fmt.Errorf("run: this run needs about %d open files (%d users and %d in flight, a connection each, plus %d for the run itself), above this process's open-files limit of %d; raise it (ulimit -n), spread the load over more workers, or pass --allow-high-load to run anyway", need, users, inFlight, fdHeadroom+fdReserve, limit)
		case uint64(need) > limit*8/10 && cfg.Status != nil:
			fmt.Fprintf(cfg.Status, "warning: this run needs about %d open files, close to this process's open-files limit of %d; requests that hit it count as generator_resource_faults and make the run invalid\n", need, limit)
		}
	}
	if ports, ok := sysres.EphemeralPorts(); ok && users+inFlight > ports && cfg.Status != nil {
		fmt.Fprintf(cfg.Status, "warning: %d connections at once is more than the %d local ports the kernel hands out (net.ipv4.ip_local_port_range): to a single target address from one source address they cannot all connect; set the http adapter's localAddrs, widen the range, or spread the load over more workers\n", users+inFlight, ports)
	}
	return nil
}

// noFileLimit is the open-files limit preflightResources checks; tests
// replace it.
var noFileLimit = sysres.NoFileLimit

// holdFiles opens n descriptors and returns a function that closes them.
// The run holds them while journeys run and lets go of them just before
// it writes the evidence bundle.
func holdFiles(n int) func() {
	var held []*os.File
	for range n {
		f, err := os.Open(os.DevNull)
		if err != nil {
			break
		}
		held = append(held, f)
	}
	return func() {
		for _, f := range held {
			_ = f.Close()
		}
		held = nil
	}
}

// genSampler reads the generator's own health for each interval: open
// files, live heap and the longest GC pause since the last sample.
type genSampler struct {
	samples []metrics.Sample
	// pauses is the GC pause histogram's counts at the last sample.
	pauses []uint64
}

func newGenSampler() *genSampler {
	return &genSampler{samples: []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/sched/pauses/total/gc:seconds"},
	}}
}

// sample adds the generator gauges to g.
func (s *genSampler) sample(g map[string]uint64) {
	if s == nil {
		return
	}
	if n := sysres.OpenFiles(); n >= 0 {
		g[iev.GenOpenFiles] = uint64(n)
	}
	metrics.Read(s.samples)
	if v := s.samples[0].Value; v.Kind() == metrics.KindUint64 {
		g[iev.GenHeapBytes] = v.Uint64()
	}
	if v := s.samples[1].Value; v.Kind() == metrics.KindFloat64Histogram {
		h := v.Float64Histogram()
		var longest float64
		for i, c := range h.Counts {
			var prev uint64
			if i < len(s.pauses) {
				prev = s.pauses[i]
			}
			if c > prev && i+1 < len(h.Buckets) {
				// The bucket's upper bound: the pause was at most this.
				longest = h.Buckets[i+1]
			}
		}
		s.pauses = append(s.pauses[:0], h.Counts...)
		if longest > 0 && longest < float64(time.Hour/time.Second) {
			g[iev.GenGCPauseMax] = uint64(longest * 1e9)
		}
	}
}
