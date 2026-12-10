package interp

import (
	"sync"

	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

const (
	defaultCaptureLimit = 64 << 10
	defaultMaxSteps     = 4096
	maxDispatches       = 10_000_000
)

// Pool is a freelist of preallocated sessions.
// Get and Put do not allocate after NewPool returns, while the freelist
// still has spare slots and no session has to grow its step table.
type Pool struct {
	mu           sync.Mutex
	free         []*Session
	slots        int
	captureLimit int
	maxSteps     int

	celOnce sync.Once
	celEnv  *pfcel.Env
	celErr  error
}

// NewPool preallocates sessions, each with a slot file, a capture arena,
// and a loop-remaining table of 4096 entries.
func NewPool(sessions, slots, captureLimit int) *Pool {
	if sessions < 0 {
		sessions = 0
	}
	if slots < 0 {
		slots = 0
	}
	if captureLimit <= 0 {
		captureLimit = defaultCaptureLimit
	}
	p := &Pool{
		slots:        slots,
		captureLimit: captureLimit,
		maxSteps:     defaultMaxSteps,
		free:         make([]*Session, 0, sessions),
	}
	for i := 0; i < sessions; i++ {
		p.free = append(p.free, p.newSession())
	}
	return p
}

// Get removes a session from the freelist. The session's registers and
// loop counters are reset. A new session is allocated only when the
// freelist is empty.
func (p *Pool) Get() *Session {
	p.mu.Lock()
	n := len(p.free)
	if n == 0 {
		p.mu.Unlock()
		return p.newSession()
	}
	s := p.free[n-1]
	p.free[n-1] = nil
	p.free = p.free[:n-1]
	p.mu.Unlock()
	s.reset()
	return s
}

// Put returns a session to the freelist. It does not allocate when the
// freelist still has spare capacity.
func (p *Pool) Put(s *Session) {
	if s == nil || p == nil {
		return
	}
	s.detach()
	p.mu.Lock()
	if len(p.free) == cap(p.free) {
		ncap := cap(p.free) * 2
		if ncap < 1 {
			ncap = 1
		}
		next := make([]*Session, len(p.free), ncap)
		copy(next, p.free)
		p.free = next
	}
	p.free = append(p.free, s)
	p.mu.Unlock()
}

func (p *Pool) newSession() *Session {
	steps := p.maxSteps
	if steps <= 0 {
		steps = defaultMaxSteps
	}
	limit := p.captureLimit
	if limit <= 0 {
		limit = defaultCaptureLimit
	}
	loopRem := make([]int64, steps)
	for i := range loopRem {
		loopRem[i] = -1
	}
	return &Session{
		slots:   make([]string, p.slots),
		capture: make([]byte, 0, limit),
		loopRem: loopRem,
		pool:    p,
		limit:   limit,
	}
}

func (p *Pool) environment() (*pfcel.Env, error) {
	p.celOnce.Do(func() {
		p.celEnv, p.celErr = pfcel.NewEnv()
	})
	return p.celEnv, p.celErr
}
