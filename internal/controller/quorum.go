package controller

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
)

// quorumPossibleLocked reports whether this run may start with fewer
// workers than expected (Options.MinWorkers).
func (m *Manager) quorumPossibleLocked() bool {
	return m.execID == "" && m.minWorkers > 0 && m.minWorkers < m.planned && !m.startedLocked()
}

// quorumRebind runs before a legacy Start. With every slot held it does
// nothing. With fewer live holders than slots but at least MinWorkers, it
// re-shards the plan over those holders: slot k of the started fleet goes
// to the k-th live holder in slot order, the evicted rest (dead leases)
// lose their slots, and the expected worker count becomes the started
// one, so open-loop shards, closed-loop user shares, data rows and the
// arrival budget split over the workers that will send load. Each start
// frame then carries the worker's new binding. Fewer than MinWorkers is
// an error.
func (m *Manager) quorumRebind(runID string) error {
	m.mu.Lock()
	defer m.unlock()
	if err := m.gateLocked(runID); err != nil {
		return err
	}
	if m.phase != PhaseValidated || !m.quorumPossibleLocked() || len(m.slots) == 0 {
		return nil
	}
	now := m.now()
	var live []string
	for _, sl := range m.slots {
		if sl.holder != "" && !m.leaseDeadLocked(sl.holder, now) {
			live = append(live, sl.holder)
		}
	}
	if len(live) == len(m.slots) {
		return nil
	}
	if len(live) < m.minWorkers {
		return fmt.Errorf("controller: %d of %d workers registered, under --min-workers %d", len(live), m.planned, m.minWorkers)
	}
	k := len(live)
	var bindings []slotBinding
	if k > 1 {
		var err error
		bindings, err = planSlots(k, m.plan, m.hardEnd)
		if err != nil {
			return err
		}
	}
	for _, sl := range m.slots {
		if sl.holder == "" || slices.Contains(live, sl.holder) {
			continue
		}
		if w := m.workers[sl.holder]; w != nil {
			w.evicted, w.bound, w.slot = true, false, -1
		}
	}
	m.expected = k
	m.bindings = bindings
	m.slots = make([]slotState, k)
	for i, id := range live {
		w := m.workers[id]
		if w == nil {
			return errors.New("controller: quorum start lost a worker record")
		}
		b, _ := m.slotBindingLocked(i)
		w.slot = i
		w.bind(b)
		m.slots[i].holder = id
		if l := m.leases[id]; l != nil {
			// The lease keeps its fencing token; its shard key moves with
			// the binding, and a later grant on that key fences past it.
			l.scenario, l.shard, l.count = w.scenario, w.shard, w.count
			key := shardKey{run: m.runID, scenario: w.scenario, shard: w.shard}
			m.fence[key] = max(m.fence[key], l.token)
		}
	}
	m.rebound = true
	m.eventLocked(slog.LevelWarn, evRunQuorum, "quorum start: re-sharded the plan over the workers that registered",
		slog.Int("planned_workers", m.planned), slog.Int("started_workers", k), slog.Int("min_workers", m.minWorkers))
	return nil
}

// startFrameLocked is w's StartScenario: the shared start, the hard end,
// the fleet's arrival budget and, after a quorum start re-sharded the
// plan, w's binding.
func (m *Manager) startFrameLocked(w *workerState, at time.Time) *workerv0.SessionFrame {
	f := startFrame(w.scenario, at, m.hardEnd, m.budget)
	if m.rebound && w.bound {
		f.GetScenarioCommand().GetStart().Binding = &workerv0.RunBinding{
			RunId:             m.runID,
			PlanContentDigest: append([]byte(nil), m.digest...),
			ScenarioIndex:     w.scenario,
			ShardId:           w.shard,
			ShardCount:        w.count,
			ScenarioIndices:   append([]uint32(nil), w.scenarios...),
			VuShardId:         w.vuShard,
			VuShardCount:      w.vuCount,
			DataShardId:       w.dataShard,
			DataShardCount:    w.dataCount,
		}
	}
	return f
}

// quorumRecord is the fleet.json section of a quorum start.
type quorumRecord struct {
	Planned int `json:"planned_workers"`
	Started int `json:"started_workers"`
	Min     int `json:"min_workers"`
}
