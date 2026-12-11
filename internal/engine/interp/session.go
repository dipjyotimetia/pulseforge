package interp

import (
	"context"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// Session is one preallocated execution slot: registers, capture arena,
// loop counters, and fork frames. Fields stay unexported so callers reuse
// sessions only through Pool.
type Session struct {
	slots   []string
	capture []byte
	loopRem []int64
	forks   []*forkFrame
	trace   []StepTrace

	pool       *Pool
	plan       *planv0.Plan
	clock      port.Clock
	adapter    port.AdapterPort
	corr       Correlator
	ctx        context.Context
	sessionKey string
	secrets    map[string]string
	// opTimeout bounds op steps that set no timeout (0: none).
	opTimeout time.Duration

	seed     int64
	shard    int64
	arrival  int64
	limit    int
	steps    int
	txn      int
	opID     uint64
	debug    bool
	outcome  *adapterv0.Outcome
	detail   string
	intended int64
	// opsStarted is set once the journey has issued its first op.
	opsStarted bool
	// forked marks a branch session started by FORK.
	forked  bool
	samples []OpSample
	// checks are the soft checks evaluated so far; failPC is the step a
	// failed journey stopped at.
	checks []CheckSample
	failPC uint32
}

type forkFrame struct {
	sess   *Session
	done   chan struct{}
	policy uint32
	status Status
	class  uint32
	err    error
}

func (s *Session) reset() {
	for i := range s.slots {
		s.slots[i] = ""
	}
	s.capture = s.capture[:0]
	for i := range s.loopRem {
		s.loopRem[i] = -1
	}
	for i := range s.forks {
		s.forks[i] = nil
	}
	s.forks = s.forks[:0]
	for i := range s.trace {
		s.trace[i] = StepTrace{}
	}
	s.trace = s.trace[:0]
	s.steps = 0
	s.txn = 0
	s.opID = 0
	s.debug = false
	s.detail = ""
	s.outcome = nil
	s.intended = 0
	s.opsStarted = false
	s.forked = false
	s.samples = s.samples[:0]
	s.checks = s.checks[:0]
	s.failPC = 0
	s.detach()
}

func (s *Session) detach() {
	s.plan = nil
	s.clock = nil
	s.adapter = nil
	s.corr = nil
	s.ctx = nil
	s.sessionKey = ""
	s.secrets = nil
	s.opTimeout = 0
	s.seed = 0
	s.shard = 0
	s.arrival = 0
	s.outcome = nil
}

func (s *Session) ensureLoop(n int) {
	if n <= len(s.loopRem) {
		return
	}
	next := make([]int64, n)
	for i := range next {
		next[i] = -1
	}
	copy(next, s.loopRem)
	s.loopRem = next
}

// ensureCapture used to preallocate the whole capture arena. The arena now
// grows on demand in render (which enforces limit), so a session that only
// renders short payloads never holds a 64KB buffer.
func (s *Session) ensureCapture(limit int) {
	_ = limit
}
