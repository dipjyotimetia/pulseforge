package interp

import (
	"context"
	"sync"
	"time"
)

// MemoryCorrelator is an in-process mailbox for tests and the M1 stub.
// Deliver may happen before Register or Await. Await returns ErrAwaitTimeout
// when timeout elapses with no payload, and returns ctx.Err() when ctx is done.
type MemoryCorrelator struct {
	mu         sync.Mutex
	ready      map[string][]byte
	waiters    map[string][]chan []byte
	registered map[string]struct{}
}

// NewMemoryCorrelator returns an empty mailbox.
func NewMemoryCorrelator() *MemoryCorrelator {
	return &MemoryCorrelator{
		ready:      make(map[string][]byte),
		waiters:    make(map[string][]chan []byte),
		registered: make(map[string]struct{}),
	}
}

// Register records that a session expects key.
func (m *MemoryCorrelator) Register(key string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.registered[key] = struct{}{}
	m.mu.Unlock()
}

// Deliver stores payload for key, or wakes the oldest waiter.
func (m *MemoryCorrelator) Deliver(key string, payload []byte) {
	if m == nil {
		return
	}
	cp := append([]byte(nil), payload...)
	m.mu.Lock()
	ws := m.waiters[key]
	if len(ws) > 0 {
		w := ws[0]
		m.waiters[key] = ws[1:]
		m.mu.Unlock()
		w <- cp
		return
	}
	m.ready[key] = cp
	m.mu.Unlock()
}

// Await returns a delivered payload for key. A non-positive timeout expires
// immediately when nothing is waiting in the mailbox.
func (m *MemoryCorrelator) Await(ctx context.Context, key string, timeout time.Duration) ([]byte, error) {
	if m == nil {
		return nil, ErrAwaitTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if p, ok := m.ready[key]; ok {
		delete(m.ready, key)
		m.mu.Unlock()
		return p, nil
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if timeout <= 0 {
		m.mu.Unlock()
		return nil, ErrAwaitTimeout
	}
	ch := make(chan []byte, 1)
	m.waiters[key] = append(m.waiters[key], ch)
	m.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p := <-ch:
		return p, nil
	case <-timer.C:
		m.removeWaiter(key, ch)
		select {
		case p := <-ch:
			return p, nil
		default:
			return nil, ErrAwaitTimeout
		}
	case <-ctx.Done():
		m.removeWaiter(key, ch)
		select {
		case p := <-ch:
			return p, nil
		default:
			return nil, ctx.Err()
		}
	}
}

func (m *MemoryCorrelator) removeWaiter(key string, ch chan []byte) {
	m.mu.Lock()
	ws := m.waiters[key]
	for i, w := range ws {
		if w == ch {
			m.waiters[key] = append(ws[:i], ws[i+1:]...)
			break
		}
	}
	m.mu.Unlock()
}
