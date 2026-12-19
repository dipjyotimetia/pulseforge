package interp

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// Session is one preallocated execution slot: registers, capture arena,
// loop counters, and fork frames. Fields stay unexported so callers reuse
// sessions only through Pool.
type Session struct {
	slots   []string
	capture []byte
	loopRem []int64
	forks   []*forkFrame
	// group is the fork group of the branches in forks, nil when none
	// are outstanding.
	group *forkGroup
	trace []StepTrace

	pool    *Pool
	plan    *planv0.Plan
	clock   port.Clock
	adapter port.AdapterPort
	corr    Correlator
	ctx     context.Context
	// runCtx is the journey's own context (the run's), shared by its fork
	// branches: an op cut off when it ends is recorded (CutOffClass); an
	// op a fork group cancels is not.
	runCtx     context.Context
	sessionKey string
	secrets    map[string]string
	// opTimeout bounds op steps that set no timeout (0: none).
	opTimeout time.Duration
	// adapterTimeouts is Request.AdapterOpTimeouts.
	adapterTimeouts []time.Duration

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
	forked bool
	// firstDone is set once the journey's first op (the one the
	// scheduler dispatched) has been recorded.
	firstDone bool
	// onOp and onCheck are Request.OnOp and OnCheck; without them samples
	// and checks are kept for the Result.
	onOp    func(OpSample)
	onCheck func(CheckSample)
	samples []OpSample
	// checks are the soft checks evaluated so far; failPC is the step a
	// failed journey stopped at.
	checks []CheckSample
	failPC uint32
}

type forkFrame struct {
	sess   *Session
	group  *forkGroup
	done   chan struct{}
	policy uint32
	status Status
	class  uint32
	err    error
}

// forkGroup is the branches a session has forked since its last JOIN.
// They run under one context that the group cancels when, under the abort
// policy, a branch or the forking session fails: the journey has failed
// then, and the rest of its branches would only go on loading the target
// for a result nobody reads. Under the wait policy every branch runs to its
// end, as the plan asks.
type forkGroup struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	// abort is set once a FORK or the JOIN asks for the abort policy;
	// failed once a branch has failed. Each side sets its flag before
	// reading the other's, so whichever comes second cancels.
	abort  atomic.Bool
	failed atomic.Bool
}

var (
	// errBranchFailed and errForkerFailed are a fork group's cancel causes:
	// the group cut its own branches, so a branch that stopped for it was
	// not aborted by the run.
	errBranchFailed = errors.New("interp: a forked branch failed")
	errForkerFailed = errors.New("interp: the forking session failed")
)

func newForkGroup(parent context.Context) *forkGroup {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parent)
	return &forkGroup{ctx: ctx, cancel: cancel}
}

// branchFailed records a failed branch and cancels its siblings if the
// group fails on a branch failure.
func (g *forkGroup) branchFailed() {
	g.failed.Store(true)
	if g.abort.Load() {
		g.cancel(errBranchFailed)
	}
}

// abortOnFailure makes a branch failure fail the group, cancelling the
// branches at once if one has already failed.
func (g *forkGroup) abortOnFailure() {
	g.abort.Store(true)
	if g.failed.Load() {
		g.cancel(errBranchFailed)
	}
}

// cut reports whether the group cancelled its branches itself, rather than
// the run's context ending under them.
func (g *forkGroup) cut() bool {
	c := context.Cause(g.ctx)
	return errors.Is(c, errBranchFailed) || errors.Is(c, errForkerFailed)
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
	s.group = nil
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
	s.firstDone = false
	s.onOp, s.onCheck = nil, nil
	// A pooled session keeps small buffers for the next journey, but not
	// one a long journey grew: that memory would stay with the pool.
	s.samples = trimmed(s.samples, maxPooledSamples)
	s.checks = trimmed(s.checks, maxPooledSamples)
	if cap(s.trace) > maxPooledTrace {
		s.trace = nil
	}
	s.failPC = 0
	s.detach()
}

// maxPooledSamples and maxPooledTrace cap the buffers a pooled session
// keeps between journeys.
const (
	maxPooledSamples = 64
	maxPooledTrace   = 1024
)

// trimmed empties buf for reuse, or drops it when it grew past keep.
func trimmed[T any](buf []T, keep int) []T {
	if cap(buf) > keep {
		return nil
	}
	clear(buf)
	return buf[:0]
}

func (s *Session) detach() {
	s.plan = nil
	s.clock = nil
	s.adapter = nil
	s.corr = nil
	s.ctx = nil
	s.runCtx = nil
	s.sessionKey = ""
	s.secrets = nil
	s.opTimeout = 0
	s.adapterTimeouts = nil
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
