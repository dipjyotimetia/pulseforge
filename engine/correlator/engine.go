package correlator

import (
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"time"
)

// ErrTimeout is returned by [Engine.Await] when the wait expires with nothing queued.
var ErrTimeout = errors.New("await timeout")

// Counters are the process-wide correlation totals.
type Counters struct {
	Registered uint64
	Delivered  uint64
	Matched    uint64
	Expired    uint64
	Rejected   uint64
	// Dropped counts deliveries refused because the queue was full.
	Dropped uint64
	// Stale counts queued deliveries nobody awaited within the TTL; they
	// were evicted unmatched.
	Stale uint64
}

// DefaultTTL is how long a delivery for a key nobody is awaiting stays
// queued. A late Await within it still matches; after it the payload is
// evicted and counted as Stale, so unmatched deliveries cannot pile up for
// the life of a long run.
const DefaultTTL = 5 * time.Minute

// queuedPayload is one undelivered payload and when it arrived.
type queuedPayload struct {
	p  []byte
	at time.Time
}

// DefaultMaxQueuedBytes caps the payload bytes held for keys nobody is
// awaiting yet, so deliveries for keys that never get awaited cannot grow
// the process without bound.
const DefaultMaxQueuedBytes = 256 << 20

// Engine is the process-wide FIFO mailbox from correlation keys to waiters.
type Engine struct {
	mu      sync.Mutex
	queues  map[string][]queuedPayload
	waiters map[string][]chan []byte
	stats   Counters
	// queued is the bytes held in queues; limit caps it (0 is the default).
	queued int64
	limit  int64
	// ttl bounds how long an unawaited delivery is kept (0 is the
	// default); lastSweep is when expired entries were last evicted.
	ttl       time.Duration
	lastSweep time.Time
	now       func() time.Time
}

// SetTTL sets how long a delivery nobody awaits stays queued. Zero or less
// restores [DefaultTTL].
func (e *Engine) SetTTL(d time.Duration) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.ttl = d
	e.mu.Unlock()
}

func (e *Engine) ttlLocked() time.Duration {
	if e.ttl <= 0 {
		return DefaultTTL
	}
	return e.ttl
}

func (e *Engine) clock() time.Time {
	if e.now != nil {
		return e.now()
	}
	return time.Now()
}

// sweepLocked evicts every expired queued payload. It runs at most every
// quarter TTL, so its cost is spread thin over deliveries.
func (e *Engine) sweepLocked(now time.Time) {
	ttl := e.ttlLocked()
	if !e.lastSweep.IsZero() && now.Sub(e.lastSweep) < ttl/4 {
		return
	}
	e.lastSweep = now
	for key := range e.queues {
		e.expireLocked(key, now)
	}
}

// expireLocked drops key's queued payloads older than the TTL. Payloads are
// queued in arrival order, so the expired ones are a prefix.
func (e *Engine) expireLocked(key string, now time.Time) {
	q := e.queues[key]
	ttl := e.ttlLocked()
	i := 0
	for i < len(q) && now.Sub(q[i].at) > ttl {
		e.queued -= cost(q[i].p)
		e.stats.Stale++
		q[i] = queuedPayload{}
		i++
	}
	if i == 0 {
		return
	}
	if i == len(q) {
		delete(e.queues, key)
		return
	}
	e.queues[key] = q[i:]
}

// cost is what one queued payload counts against the cap: its bytes plus a
// rough per-entry overhead, so empty payloads for endless keys count too.
func cost(p []byte) int64 { return int64(len(p)) + 64 }

// SetMaxQueuedBytes caps the payload bytes held for unawaited keys. A
// delivery that would go past it is refused and counted as Dropped. Zero or
// less restores [DefaultMaxQueuedBytes].
func (e *Engine) SetMaxQueuedBytes(n int64) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.limit = n
	e.mu.Unlock()
}

// New returns an empty engine.
func New() *Engine {
	return &Engine{
		queues:  make(map[string][]queuedPayload),
		waiters: make(map[string][]chan []byte),
	}
}

// Register records that a session expects key.
// An empty key increments Rejected and returns.
func (e *Engine) Register(key string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if key == "" {
		e.stats.Rejected++
		return
	}
	e.stats.Registered++
}

// Deliver queues a copy of payload. An empty key returns false and increments Rejected.
// A payload that would take the queued bytes past the cap returns false and
// increments Dropped; a waiting Await still takes it.
// Otherwise it returns true and increments Delivered. Delivery is FIFO per key and
// is safe before Await. A queued payload is handed to the oldest waiter when one exists.
func (e *Engine) Deliver(key string, payload []byte) bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	if key == "" {
		e.stats.Rejected++
		e.mu.Unlock()
		return false
	}
	cp := clonePayload(payload)
	e.stats.Delivered++
	ws := e.waiters[key]
	if len(ws) > 0 {
		w := ws[0]
		ws = ws[1:]
		if len(ws) == 0 {
			delete(e.waiters, key)
		} else {
			e.waiters[key] = ws
		}
		e.mu.Unlock()
		w <- cp
		return true
	}
	limit := e.limit
	if limit <= 0 {
		limit = DefaultMaxQueuedBytes
	}
	now := e.clock()
	e.sweepLocked(now)
	if e.queued+cost(cp) > limit {
		e.stats.Delivered--
		e.stats.Dropped++
		e.mu.Unlock()
		return false
	}
	e.queued += cost(cp)
	e.queues[key] = append(e.queues[key], queuedPayload{p: cp, at: now})
	e.mu.Unlock()
	return true
}

// Await returns the next payload for key.
// A non-positive timeout with an empty queue returns [ErrTimeout].
// Context cancellation returns ctx.Err() and leaves a payload that was not
// handed to this call queued for a later Await. A payload that arrives after
// a timeout stays queued. A delivery that races the timeout or cancellation
// is returned instead of dropped.
func (e *Engine) Await(ctx context.Context, key string, timeout time.Duration) ([]byte, error) {
	if e == nil {
		return nil, ErrTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.Lock()
	if p, ok := e.pop(key); ok {
		e.stats.Matched++
		e.mu.Unlock()
		return p, nil
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return nil, err
	}
	if timeout <= 0 {
		e.stats.Expired++
		e.mu.Unlock()
		return nil, ErrTimeout
	}
	ch := make(chan []byte, 1)
	e.waiters[key] = append(e.waiters[key], ch)
	e.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p := <-ch:
		e.addMatched()
		return p, nil
	case <-timer.C:
		return e.finishWait(key, ch, true, ctx)
	case <-ctx.Done():
		return e.finishWait(key, ch, false, ctx)
	}
}

// Stats returns a snapshot of the correlation counters.
func (e *Engine) Stats() Counters {
	if e == nil {
		return Counters{}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stats
}

// Shard returns a stable partition in [0, n). n <= 1 returns 0.
// The partition is FNV-64a of key.
func Shard(key string, n int) int {
	if n <= 1 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum64() % uint64(n))
}

// finishWait drops ch from the waiter list, then takes a payload already
// written to ch. When Deliver has claimed ch, the receive waits for that send.
// claimedTimeout counts Expired only when the timer won and nothing was handed out.
func (e *Engine) finishWait(key string, ch chan []byte, claimedTimeout bool, ctx context.Context) ([]byte, error) {
	if !e.removeWaiter(key, ch) {
		p := <-ch
		e.addMatched()
		return p, nil
	}
	select {
	case p := <-ch:
		e.addMatched()
		return p, nil
	default:
		if claimedTimeout {
			e.addExpired()
			return nil, ErrTimeout
		}
		return nil, ctx.Err()
	}
}

func (e *Engine) pop(key string) ([]byte, bool) {
	e.expireLocked(key, e.clock())
	q := e.queues[key]
	if len(q) == 0 {
		return nil, false
	}
	p := q[0].p
	q[0] = queuedPayload{}
	e.queued -= cost(p)
	if len(q) == 1 {
		delete(e.queues, key)
	} else {
		e.queues[key] = q[1:]
	}
	return p, true
}

// removeWaiter reports whether ch was still registered. False means Deliver
// already claimed ch and a send is in flight or complete.
func (e *Engine) removeWaiter(key string, ch chan []byte) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	ws := e.waiters[key]
	for i, w := range ws {
		if w == ch {
			ws = append(ws[:i], ws[i+1:]...)
			if len(ws) == 0 {
				delete(e.waiters, key)
			} else {
				e.waiters[key] = ws
			}
			return true
		}
	}
	return false
}

func (e *Engine) addMatched() {
	e.mu.Lock()
	e.stats.Matched++
	e.mu.Unlock()
}

func (e *Engine) addExpired() {
	e.mu.Lock()
	e.stats.Expired++
	e.mu.Unlock()
}

func clonePayload(payload []byte) []byte {
	if payload == nil {
		return nil
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	return cp
}
