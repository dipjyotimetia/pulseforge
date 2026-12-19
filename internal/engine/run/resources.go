package run

import (
	"fmt"
	"os"
	"runtime/metrics"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"github.com/dipjyotimetia/typhon/internal/sysres"
)

// fdReserve is how many descriptors a run holds back from its journeys,
// so the evidence bundle can still be written when the journeys ran the
// process out of open files.
const fdReserve = 16

// fdHeadroom is the descriptors a run needs besides its connections: the
// bundle, logs, data files, listeners.
const fdHeadroom = 64

// connUse is how a scenario's journeys use connections, for the
// open-files estimate.
type connUse int

const (
	// connShared: the scenario's ops share a few pooled connections per
	// target (gRPC, grpcstream, Kafka, the driver), not one per journey.
	connShared connUse = iota
	// connMaybe: HTTP that may multiplex over HTTP/2 (an https:// or
	// unknown URL with HTTP/2 on and shared connections): a connection
	// per journey is possible but not certain.
	connMaybe
	// connEach: each journey in flight holds a connection of its own
	// (WebSocket, HTTP/1.1, connectionMode perUser).
	connEach
)

// sharedKinds are op kinds whose adapters pool a few connections per
// target, multiplexed, whatever the concurrency.
var sharedKinds = map[string]bool{"unary": true, "bidi": true, "produce": true, "consume": true, "step": true}

// scenarioConnUse is how scenario si's journeys use connections: the
// heaviest use over the op steps reachable from its entry step.
func scenarioConnUse(plan *planv0.Plan, si int) connUse {
	sc := plan.GetScenarios()[si]
	steps := plan.GetSteps()
	caps := plan.GetCapabilities()
	httpEach := httpConnEach(plan)
	use := connShared
	seen := map[uint32]bool{}
	stack := []uint32{sc.GetEntryStep()}
	for len(stack) > 0 {
		i := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if int(i) >= len(steps) || seen[i] {
			continue
		}
		seen[i] = true
		st := steps[i]
		switch st.GetOpcode() {
		case planv0.Opcode_OP, planv0.Opcode_STREAM_OPEN, planv0.Opcode_STREAM_SEND, planv0.Opcode_STREAM_RECV, planv0.Opcode_STREAM_CLOSE:
			if id := int(st.GetAdapterId()); id < len(caps) && extadapter.IsSidecar(caps[id]) {
				break // a sidecar's connections are its own
			}
			switch k := st.GetKind(); {
			case sharedKinds[k]:
			case k == "websocket" || strings.HasPrefix(k, "ws_"):
				use = connEach
			case httpEach || templateIsPlainHTTP(plan, st.GetTemplateId()):
				use = connEach
			default:
				use = max(use, connMaybe)
			}
		}
		switch st.GetOpcode() {
		case planv0.Opcode_END:
			continue
		case planv0.Opcode_JUMP:
			stack = append(stack, st.GetTargetStep())
			continue
		}
		stack = append(stack, i+1)
		if t := st.GetTargetStep(); t != 0 {
			stack = append(stack, t)
		}
		if b := st.GetBodyStart(); b != 0 {
			stack = append(stack, b)
		}
	}
	return use
}

// httpConnEach reports whether the plan's HTTP adapter holds a connection
// per journey whatever the URL: HTTP/2 turned off, or connectionMode
// perUser.
func httpConnEach(plan *planv0.Plan) bool {
	for _, c := range plan.GetCapabilities() {
		if c.GetAdapter() != "http" {
			continue
		}
		o := c.GetOptions()
		if strings.EqualFold(strings.TrimSpace(o["http2"]), "false") || strings.TrimSpace(o["connection_mode"]) == "per_user" {
			return true
		}
	}
	return false
}

// templateIsPlainHTTP reports whether an HTTP op's payload names an
// http:// URL and no https:// one: HTTP/1.1, one connection per request
// in flight. A URL built from a variable is not known to be plain.
func templateIsPlainHTTP(plan *planv0.Plan, id uint32) bool {
	tpls := plan.GetTemplates()
	if int(id) >= len(tpls) {
		return false
	}
	var lit []byte
	for _, seg := range tpls[id].GetSegments() {
		lit = append(lit, seg.GetLiteral()...)
	}
	s := string(lit)
	return strings.Contains(s, "http://") && !strings.Contains(s, "https://")
}

// openFileNeed is about how many open files a run of cfg needs at its
// peak, plus headroom: a connection for each closed-loop user and for
// each journey an open-loop scenario with an inFlight ceiling may have in
// flight, by how the scenario uses connections. certain counts the
// scenarios whose journeys each hold a connection (WebSocket, HTTP/1.1,
// perUser); likely adds HTTP that may multiplex over HTTP/2. gRPC,
// grpcstream and Kafka scenarios pool a few connections per target and
// add nothing. A scenario without a ceiling is not counted: its
// concurrency is its rate times its latency, unknown before the run.
func openFileNeed(cfg Config) (certain, likely int) {
	id, count := cfg.vuShard()
	for i, sc := range cfg.Plan.GetScenarios() {
		if sc == nil || !scenarioActive(cfg.Scenarios, uint32(i)) {
			continue
		}
		var n int
		if vus, vu, err := scheduler.ParseVUs(sc.GetWorkloadModel()); vu {
			if err != nil {
				continue
			}
			n = int(scheduler.ShardUsers(vus.Users, id, count))
		} else {
			n = int(sc.GetInFlightCeiling())
		}
		switch scenarioConnUse(cfg.Plan, i) {
		case connEach:
			certain += n
			likely += n
		case connMaybe:
			likely += n
		}
	}
	return certain, likely
}

// preflightResources compares what the run needs with the process's
// open-files limit and the kernel's ephemeral port range. A run whose
// journeys certainly hold a connection each (WebSocket, HTTP/1.1,
// perUser) and cannot fit under the open-files limit is refused unless
// AllowLowFDLimit is set: it would fail its own requests with "too many
// open files". Anything less certain (HTTP that may multiplex over
// HTTP/2) is warned about: a request that does hit the limit is a
// generator_resource_faults record and makes the run invalid, so the
// verdict is never wrong either way.
func preflightResources(cfg Config) error {
	certain, likely := openFileNeed(cfg)
	if likely == 0 {
		return nil
	}
	const extra = fdHeadroom + fdReserve
	if limit := noFileLimit(); limit > 0 {
		switch {
		case uint64(certain+extra) > limit && !cfg.AllowLowFDLimit:
			return fmt.Errorf("run: this run needs about %d open files (%d users or journeys in flight that each hold a connection, plus %d for the run itself), above this process's open-files limit of %d; raise it (ulimit -n), spread the load over more workers, or pass --allow-low-fd-limit to run anyway (requests that hit the limit make the run invalid)", certain+extra, certain, extra, limit)
		case uint64(likely+extra) > limit*8/10 && cfg.Status != nil:
			fmt.Fprintf(cfg.Status, "warning: this run may need up to %d open files (a connection per user or journey in flight, unless HTTP/2 multiplexes them), close to or above this process's open-files limit of %d; requests that hit it count as generator_resource_faults and make the run invalid\n", likely+extra, limit)
		}
	}
	if ports, ok := sysres.EphemeralPorts(); ok && likely > ports && cfg.Status != nil {
		fmt.Fprintf(cfg.Status, "warning: %d connections at once is more than the %d local ports the kernel hands out (net.ipv4.ip_local_port_range): to a single target address from one source address they cannot all connect; set the http adapter's localAddrs, widen the range, or spread the load over more workers\n", likely, ports)
	}
	return nil
}

// Preflight checks, before any load, what Execute would refuse for the
// process's own resources (the open-files limit): a fleet worker calls it
// as soon as it knows its share, so it fails before the fleet starts
// rather than leaving its share unmeasured after the start.
func Preflight(cfg Config) error {
	if cfg.Plan == nil {
		return nil
	}
	return preflightResources(withDefaults(cfg))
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
	s := &genSampler{samples: []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/sched/pauses/total/gc:seconds"},
	}}
	s.baseline()
	return s
}

// baseline takes the GC pauses so far as already seen, so the first
// interval's longest pause is one of its own, not one from setup or from
// before the run.
func (s *genSampler) baseline() {
	if s == nil {
		return
	}
	metrics.Read(s.samples)
	if v := s.samples[1].Value; v.Kind() == metrics.KindFloat64Histogram {
		s.pauses = append(s.pauses[:0], v.Float64Histogram().Counts...)
	}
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
