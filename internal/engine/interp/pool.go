package interp

import (
	"sync"
	"sync/atomic"

	pfcel "github.com/dipjyotimetia/typhon/internal/cel"
)

const (
	defaultCaptureLimit = 64 << 10
	maxDispatches       = 10_000_000
)

// poolShards is how many independently locked freelists a Pool keeps, so
// thousands of executors taking and returning sessions do not queue on
// one lock.
const poolShards = 16

// Pool is a freelist of reusable sessions, split over poolShards locked
// shards. Get and Put use the current shard and move on to the next one
// only when its lock is held by someone else, so a single caller sees one
// LIFO list while concurrent callers spread over the shards instead of
// queueing on one lock.
// A session's capture arena and loop table are allocated on first use and
// sized to what the plan needs (the loop table to len(plan.Steps), the
// arena grows up to the capture limit), so an idle pool of thousands of
// executors costs little memory. Once a session has run a journey, Get and
// Put do not allocate while the freelist still has spare slots.
type Pool struct {
	shards [poolShards]poolShard
	// cur is the shard Get and Put try first.
	cur          atomic.Uint32
	slots        int
	captureLimit int

	celOnce sync.Once
	celEnv  *pfcel.Env
	celErr  error
}

type poolShard struct {
	mu   sync.Mutex
	free []*Session
	_    [40]byte // keep shards on separate cache lines
}

// NewPool preallocates sessions, each with a slot file. The capture arena
// and loop-remaining table are allocated lazily.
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
	}
	p.shards[0].free = make([]*Session, 0, sessions)
	for i := 0; i < sessions; i++ {
		p.shards[0].free = append(p.shards[0].free, p.newSession())
	}
	return p
}

// lockShard locks a shard: the current one if it is free, else the first
// free one after it (which becomes current), else waits for the current.
func (p *Pool) lockShard() *poolShard {
	start := p.cur.Load()
	for k := range uint32(poolShards) {
		i := (start + k) % poolShards
		if sh := &p.shards[i]; sh.mu.TryLock() {
			if k > 0 {
				p.cur.CompareAndSwap(start, i)
			}
			return sh
		}
	}
	sh := &p.shards[start%poolShards]
	sh.mu.Lock()
	return sh
}

// Get removes a session from the freelist. The session's registers and
// loop counters are reset. A new session is allocated only when the
// freelist is empty.
func (p *Pool) Get() *Session {
	sh := p.lockShard()
	if s := sh.pop(); s != nil {
		sh.mu.Unlock()
		s.reset()
		return s
	}
	sh.mu.Unlock()
	// This shard is empty: look in the others before allocating.
	for i := range p.shards {
		other := &p.shards[i]
		if other == sh {
			continue
		}
		other.mu.Lock()
		s := other.pop()
		other.mu.Unlock()
		if s != nil {
			s.reset()
			return s
		}
	}
	return p.newSession()
}

func (sh *poolShard) pop() *Session {
	n := len(sh.free)
	if n == 0 {
		return nil
	}
	s := sh.free[n-1]
	sh.free[n-1] = nil
	sh.free = sh.free[:n-1]
	return s
}

// Put returns a session to the freelist. It does not allocate when the
// shard's freelist still has spare capacity.
func (p *Pool) Put(s *Session) {
	if s == nil || p == nil {
		return
	}
	s.detach()
	sh := p.lockShard()
	sh.free = append(sh.free, s)
	sh.mu.Unlock()
}

// free is how many sessions the freelist holds.
func (p *Pool) free() int {
	n := 0
	for i := range p.shards {
		p.shards[i].mu.Lock()
		n += len(p.shards[i].free)
		p.shards[i].mu.Unlock()
	}
	return n
}

func (p *Pool) newSession() *Session {
	limit := p.captureLimit
	if limit <= 0 {
		limit = defaultCaptureLimit
	}
	// No capture arena and no loop table yet: render grows the arena as
	// templates need it (bounded by limit) and dispatch sizes the loop
	// table to the plan's step count.
	return &Session{
		slots: make([]string, p.slots),
		pool:  p,
		limit: limit,
	}
}

func (p *Pool) environment() (*pfcel.Env, error) {
	p.celOnce.Do(func() {
		p.celEnv, p.celErr = pfcel.NewEnv()
	})
	return p.celEnv, p.celErr
}
