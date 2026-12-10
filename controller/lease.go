package controller

import (
	"fmt"
	"time"
)

const (
	leaseActive   = "active"
	leaseExpired  = "expired"
	leaseReleased = "released"
)

type shardKey struct {
	run      string
	scenario uint32
	shard    uint32
}

type lease struct {
	runID    string
	workerID string
	scenario uint32
	shard    uint32
	count    uint32
	token    uint64
	expiry   time.Time
	ttl      time.Duration
	state    string
}

// Grant issues an active lease. The fencing token starts at 1 and increases
// per run, scenario, and shard. A new grant releases any previous active lease
// for that shard.
func (m *Manager) Grant(runID, workerID string, scenario, shard, count uint32, ttl time.Duration, now time.Time) (uint64, time.Time, error) {
	if runID == "" || workerID == "" {
		return 0, time.Time{}, fmt.Errorf("controller: run and worker are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	token, exp := m.grantLocked(runID, workerID, scenario, shard, count, ttl, now)
	return token, exp, nil
}

// Renew extends the lease when token matches and now is before expiry.
// A stale token or an expired lease returns the previous expiry and an error.
func (m *Manager) Renew(workerID string, token uint64, now time.Time) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.renewLocked(workerID, token, now)
}

// ExpireDue marks active leases with expiry <= now as expired so the shard is free.
func (m *Manager) ExpireDue(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireDueLocked(now)
}

func (m *Manager) expireDueLocked(now time.Time) {
	for _, l := range m.leases {
		if l.state == leaseActive && !l.expiry.After(now) {
			l.state = leaseExpired
		}
	}
}

// Revoke releases an active lease immediately and frees its shard.
func (m *Manager) Revoke(workerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.leases[workerID]; l != nil && l.state == leaseActive {
		l.state = leaseReleased
	}
}

func (m *Manager) grantLocked(runID, workerID string, scenario, shard, count uint32, ttl time.Duration, now time.Time) (uint64, time.Time) {
	if ttl <= 0 {
		ttl = m.leaseTTL
	}
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	key := shardKey{run: runID, scenario: scenario, shard: shard}
	for _, l := range m.leases {
		if l.state == leaseActive && l.runID == runID && l.scenario == scenario && l.shard == shard {
			l.state = leaseReleased
		}
	}
	next := m.fence[key] + 1
	m.fence[key] = next
	exp := now.Add(ttl)
	m.leases[workerID] = &lease{
		runID:    runID,
		workerID: workerID,
		scenario: scenario,
		shard:    shard,
		count:    count,
		token:    next,
		expiry:   exp,
		ttl:      ttl,
		state:    leaseActive,
	}
	if w := m.workers[workerID]; w != nil {
		w.token = next
		w.expiry = exp
	}
	return next, exp
}

func (m *Manager) renewLocked(workerID string, token uint64, now time.Time) (time.Time, error) {
	l := m.leases[workerID]
	if l == nil {
		return time.Time{}, fmt.Errorf("controller: unknown worker")
	}
	if l.token != token || l.state != leaseActive || !now.Before(l.expiry) {
		if l.state == leaseActive && !now.Before(l.expiry) {
			l.state = leaseExpired
		}
		return l.expiry, fmt.Errorf("controller: stale or expired lease")
	}
	l.expiry = now.Add(l.ttl)
	if w := m.workers[workerID]; w != nil {
		w.expiry = l.expiry
	}
	return l.expiry, nil
}

// leaseRejection reports why workerID may not upload at now.
// An empty string means the lease is active and token matches.
func (m *Manager) leaseRejection(workerID, runID string, token uint64, now time.Time) string {
	l := m.leases[workerID]
	if l == nil {
		return "unknown worker"
	}
	if runID != "" && l.runID != "" && l.runID != runID {
		return "unknown run"
	}
	if l.state == leaseReleased {
		return "released"
	}
	if l.state == leaseExpired || (l.state == leaseActive && !now.Before(l.expiry)) {
		if l.state == leaseActive {
			l.state = leaseExpired
		}
		return "expired"
	}
	if l.state != leaseActive {
		return l.state
	}
	if l.token != token {
		return "stale fencing token"
	}
	return ""
}
