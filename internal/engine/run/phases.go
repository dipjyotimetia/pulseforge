package run

import (
	"sync"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/interp"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
)

// Phase and byte evidence keys (contracts/TIMING.md, "Phases"):
//
//	phase_nano:<phase>                     histogram, every op of the run
//	phase_nano:<phase>:<scenario>.<step>   histogram, per op step
//	bytes.<scenario>.sent                  counter
//	bytes.<scenario>.received              counter
//
// The step series joins scenario and step with "." (like plan metric keys)
// rather than "/": a run-total histogram is written to the evidence bundle
// as histograms/<series>.pb, so a series key cannot hold a path separator.
const phaseSeriesPrefix = "phase_nano:"

// runPhaseKeys are the run-wide phase series, by canonical phase index.
var runPhaseKeys = func() (out [opmeta.NumPhases]string) {
	for i, p := range opmeta.Phases {
		out[i] = phaseSeriesPrefix + p
	}
	return out
}()

// PhaseSeries is the run-wide evidence histogram of a phase.
func PhaseSeries(phase string) string { return phaseSeriesPrefix + phase }

// PhaseStepSeries is the per-step evidence histogram of a phase.
func PhaseStepSeries(phase, scenario, step string) string {
	return phaseSeriesPrefix + phase + ":" + scenario + "." + step
}

// maxSeriesKey is the longest histogram series a bundle can hold: it is
// written as histograms/<series>.pb, one file name of at most 255 bytes,
// and the controller refuses longer series. A per-step phase series of a
// step whose names are too long is not recorded; the run-wide one is.
const maxSeriesKey = 255 - len(".pb")

// stepSeries is PhaseStepSeries, or "" when the key would be too long.
func stepSeries(phase, scenario, step string) string {
	if k := PhaseStepSeries(phase, scenario, step); len(k) <= maxSeriesKey {
		return k
	}
	return ""
}

// ScenarioBytesKeys are a scenario's byte counters.
func ScenarioBytesKeys(scenario string) (sent, received string) {
	return "bytes." + scenario + ".sent", "bytes." + scenario + ".received"
}

// opKeys are the prebuilt evidence keys of one (scenario, step): its phase
// series and its scenario's byte counters, so recording an op builds no
// strings.
type opKeys struct {
	scenario, step string
	canon          [opmeta.NumPhases]string
	sent, received string

	mu    sync.Mutex
	extra map[string][2]string // extra phase name -> run-wide and per-step series
}

func newOpKeys(scenario, step string) *opKeys {
	k := &opKeys{scenario: scenario, step: step}
	for i, p := range opmeta.Phases {
		k.canon[i] = stepSeries(p, scenario, step)
	}
	k.sent, k.received = ScenarioBytesKeys(scenario)
	return k
}

// extraKeys are the run-wide and per-step series of an extra phase. Extra
// names are already capped per run (opmeta.PhaseNames), so the map stays
// small.
func (k *opKeys) extraKeys(name string) (run, step string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if s, ok := k.extra[name]; ok {
		return s[0], s[1]
	}
	if k.extra == nil {
		k.extra = map[string][2]string{}
	}
	s := [2]string{PhaseSeries(name), stepSeries(name, k.scenario, k.step)}
	k.extra[name] = s
	return s[0], s[1]
}

type opKeyID struct {
	scenario uint32
	step     *planv0.Step
}

// opKeyTable maps an op to its keys. Every op step of every scenario is
// built up front and read without a lock; an op outside its scenario's
// step range (or with no plan step) is built on first use under a lock.
type opKeyTable struct {
	byOp      map[opKeyID]*opKeys
	scenNames []string
	stepNames map[*planv0.Step]string

	mu   sync.Mutex
	late map[opKeyID]*opKeys
}

func newOpKeyTable(plan *planv0.Plan, scenNames []string) *opKeyTable {
	t := &opKeyTable{byOp: map[opKeyID]*opKeys{}, scenNames: scenNames, stepNames: map[*planv0.Step]string{}}
	for st, info := range stepInfos(plan) {
		t.stepNames[st] = info.name
	}
	steps := plan.GetSteps()
	for i := range plan.GetScenarios() {
		begin, end := scenarioRange(plan, i)
		for k := begin; k < end && k < len(steps); k++ {
			st := steps[k]
			if !isOpStep(st) {
				continue
			}
			t.byOp[opKeyID{uint32(i), st}] = newOpKeys(t.scenario(uint32(i)), t.stepNames[st])
		}
	}
	return t
}

func isOpStep(st *planv0.Step) bool {
	switch st.GetOpcode() {
	case planv0.Opcode_OP, planv0.Opcode_STREAM_OPEN, planv0.Opcode_STREAM_SEND, planv0.Opcode_STREAM_RECV, planv0.Opcode_STREAM_CLOSE:
		return true
	}
	return false
}

func (t *opKeyTable) scenario(i uint32) string {
	if int(i) < len(t.scenNames) {
		return t.scenNames[i]
	}
	return "scenario_" + itoa(uint64(i))
}

func (t *opKeyTable) forOp(scenario uint32, st *planv0.Step) *opKeys {
	id := opKeyID{scenario, st}
	if k := t.byOp[id]; k != nil {
		return k
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if k := t.late[id]; k != nil {
		return k
	}
	if t.late == nil {
		t.late = map[opKeyID]*opKeys{}
	}
	name, ok := t.stepNames[st]
	if !ok {
		name = "unknown"
	}
	k := newOpKeys(t.scenario(scenario), name)
	t.late[id] = k
	return k
}

// recordPhasesAndBytes adds an op's phase samples and its scenario's
// bytes inside the op's recorder transaction. Values are nanoseconds; the
// evidence histograms floor them at 1us.
func recordPhasesAndBytes(tx record.Tx, k *opKeys, op *interp.OpSample) {
	if op.BytesSent > 0 {
		tx.Add(k.sent, uint64(op.BytesSent))
	}
	if op.BytesRecv > 0 {
		tx.Add(k.received, uint64(op.BytesRecv))
	}
	ps := &op.Phases
	for i := range opmeta.NumPhases {
		if ps.Has(i) {
			tx.Observe(runPhaseKeys[i], ps.Nanos[i])
			if k.canon[i] != "" {
				tx.Observe(k.canon[i], ps.Nanos[i])
			}
		}
	}
	for _, x := range ps.Extra {
		run, step := k.extraKeys(x.Name)
		tx.Observe(run, x.Nanos)
		if step != "" {
			tx.Observe(step, x.Nanos)
		}
	}
}
