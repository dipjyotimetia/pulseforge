package correlator

import (
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"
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

// engineShards is how many independently locked parts an Engine's keys are
// spread over, so deliveries and waits for different keys do not queue on
// one lock, and an expiry sweep holds one part at a time.
const engineShards = 32

// Engine is the process-wide FIFO mailbox from correlation keys to waiters.
// Keys are spread over shards by hash; the counters and the queued-bytes
// cap are process-wide atomics.
type Engine struct {
	shards [engineShards]engineShard

	registered, delivered, matched, expired, rejected, dropped, stale atomic.Uint64

	// queued is the bytes held in queues; limit caps it (0 is the default).
	queued atomic.Int64
	limit  atomic.Int64
	// ttl bounds how long an unawaited delivery is kept (0 is the
	// default).
	ttl atomic.Int64
	// lastSweep is when expired entries were last evicted (Unix nanos).
	lastSweep atomic.Int64
	now       func() time.Time
}

// engineShard is one lock's worth of keys.
type engineShard struct {
	mu      sync.Mutex
	queues  map[string][]queuedPayload
	waiters map[string][]chan []byte
}

func (e *Engine) shard(key string) *engineShard {
	// FNV-1a, inline: a hash.Hash allocation per call would cost more
	// than the lock it avoids.
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return &e.shards[h%engineShards]
}

// SetTTL sets how long a delivery nobody awaits stays queued. Zero or less
// restores [DefaultTTL].
func (e *Engine) SetTTL(d time.Duration) {
	if e == nil {
		return
	}
	e.ttl.Store(int64(d))
}

func (e *Engine) ttlOf() time.Duration {
	if d := time.Duration(e.ttl.Load()); d > 0 {
		return d
	}
	return DefaultTTL
}

func (e *Engine) clock() time.Time {
	if e.now != nil {
		return e.now()
	}
	return time.Now()
}

// sweep evicts every expired queued payload. It runs at most every quarter
// TTL, so its cost is spread thin over deliveries, and it holds one shard's
// lock at a time.
func (e *Engine) sweep(now time.Time) {
	last := e.lastSweep.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < e.ttlOf()/4 {
		return
	}
	if !e.lastSweep.CompareAndSwap(last, now.UnixNano()) {
		return // another delivery is sweeping
	}
	for i := range e.shards {
		sh := &e.shards[i]
		sh.mu.Lock()
		for key := range sh.queues {
			e.expireLocked(sh, key, now)
		}
		sh.mu.Unlock()
	}
}

// expireLocked drops key's queued payloads older than the TTL. Payloads are
// queued in arrival order, so the expired ones are a prefix.
func (e *Engine) expireLocked(sh *engineShard, key string, now time.Time) {
	q := sh.queues[key]
	ttl := e.ttlOf()
	i := 0
	for i < len(q) && now.Sub(q[i].at) > ttl {
		e.queued.Add(-cost(q[i].p))
		e.stale.Add(1)
		q[i] = queuedPayload{}
		i++
	}
	if i == 0 {
		return
	}
	if i == len(q) {
		delete(sh.queues, key)
		return
	}
	sh.queues[key] = q[i:]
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
	e.limit.Store(n)
}

// New returns an empty engine.
func New() *Engine {
	e := &Engine{}
	for i := range e.shards {
		e.shards[i].queues = make(map[string][]queuedPayload)
		e.shards[i].waiters = make(map[string][]chan []byte)
	}
	return e
}

// Register records that a session expects key.
// An empty key increments Rejected and returns.
func (e *Engine) Register(key string) {
	if e == nil {
		return
	}
	if key == "" {
		e.rejected.Add(1)
		return
	}
	e.registered.Add(1)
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
	if key == "" {
		e.rejected.Add(1)
		return false
	}
	cp := clonePayload(payload)
	now := e.clock()
	e.sweep(now)
	sh := e.shard(key)
	sh.mu.Lock()
	ws := sh.waiters[key]
	if len(ws) > 0 {
		w := ws[0]
		ws = ws[1:]
		if len(ws) == 0 {
			delete(sh.waiters, key)
		} else {
			sh.waiters[key] = ws
		}
		e.delivered.Add(1)
		sh.mu.Unlock()
		w <- cp
		return true
	}
	limit := e.limit.Load()
	if limit <= 0 {
		limit = DefaultMaxQueuedBytes
	}
	// Reserve the bytes only if they fit. Adding first and rolling back
	// let a large payload over the cap briefly push the total past it, so
	// a concurrent small payload that did fit was dropped too.
	c := cost(cp)
	for {
		cur := e.queued.Load()
		if cur+c > limit {
			sh.mu.Unlock()
			e.dropped.Add(1)
			return false
		}
		if e.queued.CompareAndSwap(cur, cur+c) {
			break
		}
	}
	e.delivered.Add(1)
	sh.queues[key] = append(sh.queues[key], queuedPayload{p: cp, at: now})
	sh.mu.Unlock()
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
	sh := e.shard(key)
	sh.mu.Lock()
	if p, ok := e.pop(sh, key); ok {
		sh.mu.Unlock()
		e.matched.Add(1)
		return p, nil
	}
	if err := ctx.Err(); err != nil {
		sh.mu.Unlock()
		return nil, err
	}
	if timeout <= 0 {
		sh.mu.Unlock()
		e.expired.Add(1)
		return nil, ErrTimeout
	}
	ch := make(chan []byte, 1)
	sh.waiters[key] = append(sh.waiters[key], ch)
	sh.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p := <-ch:
		e.matched.Add(1)
		return p, nil
	case <-timer.C:
		return e.finishWait(sh, key, ch, true, ctx)
	case <-ctx.Done():
		return e.finishWait(sh, key, ch, false, ctx)
	}
}

// Stats returns a snapshot of the correlation counters.
func (e *Engine) Stats() Counters {
	if e == nil {
		return Counters{}
	}
	return Counters{
		Registered: e.registered.Load(),
		Delivered:  e.delivered.Load(),
		Matched:    e.matched.Load(),
		Expired:    e.expired.Load(),
		Rejected:   e.rejected.Load(),
		Dropped:    e.dropped.Load(),
		Stale:      e.stale.Load(),
	}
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
func (e *Engine) finishWait(sh *engineShard, key string, ch chan []byte, claimedTimeout bool, ctx context.Context) ([]byte, error) {
	if !removeWaiter(sh, key, ch) {
		p := <-ch
		e.matched.Add(1)
		return p, nil
	}
	select {
	case p := <-ch:
		e.matched.Add(1)
		return p, nil
	default:
		if claimedTimeout {
			e.expired.Add(1)
			return nil, ErrTimeout
		}
		return nil, ctx.Err()
	}
}

func (e *Engine) pop(sh *engineShard, key string) ([]byte, bool) {
	e.expireLocked(sh, key, e.clock())
	q := sh.queues[key]
	if len(q) == 0 {
		return nil, false
	}
	p := q[0].p
	q[0] = queuedPayload{}
	e.queued.Add(-cost(p))
	if len(q) == 1 {
		delete(sh.queues, key)
	} else {
		sh.queues[key] = q[1:]
	}
	return p, true
}

// removeWaiter reports whether ch was still registered. False means Deliver
// already claimed ch and a send is in flight or complete.
func removeWaiter(sh *engineShard, key string, ch chan []byte) bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	ws := sh.waiters[key]
	for i, w := range ws {
		if w == ch {
			ws = append(ws[:i], ws[i+1:]...)
			if len(ws) == 0 {
				delete(sh.waiters, key)
			} else {
				sh.waiters[key] = ws
			}
			return true
		}
	}
	return false
}

func clonePayload(payload []byte) []byte {
	if payload == nil {
		return nil
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	return cp
}
