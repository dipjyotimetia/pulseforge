package controller

import (
	"fmt"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// healthyWorker is a worker that scheduled n arrivals, sent them all and
// whose scheduler lag was lag.
func healthyWorker(t *testing.T, n uint64, lag time.Duration) storedEvidence {
	t.Helper()
	h := iev.NewLatencyHistogram()
	for range n {
		_ = h.RecordValue(int64(lag))
	}
	raw, err := iev.Compress(h)
	if err != nil {
		t.Fatal(err)
	}
	return storedEvidence{
		counters:   map[string]uint64{"scheduled": n, "started": n, "ops.total": n},
		histograms: map[string][]byte{"scheduler_lag_nano": raw},
	}
}

func fleetInput(bundles ...storedEvidence) *finishInput {
	in := &finishInput{plan: testPlan("demo", int64(time.Minute), 1), hardEnd: time.Minute}
	for i, b := range bundles {
		in.ids = append(in.ids, fmt.Sprintf("w%02d", i))
		in.bundles = append(in.bundles, b)
		in.offsets = append(in.offsets, 0)
	}
	return in
}

// One saturated worker among 49 healthy ones: its 50 ms scheduler lag is
// 0.4% of the merged samples, so the merged p99 passes, but its share
// of the load was not sent on time. The fleet is invalid, naming it.
func TestFleetJudgesEachWorkersGeneratorHealth(t *testing.T) {
	var bs []storedEvidence
	for range 49 {
		bs = append(bs, healthyWorker(t, 5000, 100*time.Microsecond))
	}
	bs = append(bs, healthyWorker(t, 1000, 50*time.Millisecond))
	run, err := mergeFleet(fleetInput(bs...))
	if err != nil {
		t.Fatal(err)
	}
	if !hasPassed(run.report.Validity, "p99_scheduler_lag") {
		t.Fatalf("merged lag gate should pass (the dilution): %v", run.report.Validity)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, "worker:w49:p99_scheduler_lag") {
		t.Fatalf("exit %d, validity %v: want invalid naming worker w49", run.report.ExitCode, run.report.Validity)
	}
	// Missed arrivals: 5% on one worker is 0.1% of the fleet.
	bs[49] = healthyWorker(t, 1000, 100*time.Microsecond)
	bs[49].counters["missed"] = 50
	run, err = mergeFleet(fleetInput(bs...))
	if err != nil {
		t.Fatal(err)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, "worker:w49:missed_arrival_rate") {
		t.Fatalf("exit %d, validity %v", run.report.ExitCode, run.report.Validity)
	}
	// A gate the operator turned off is not judged per worker either.
	in := fleetInput(bs...)
	in.gates = map[string]verdict.Gate{}
	run, err = mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	if hasFailed(run.report.Validity, "worker:w49:missed_arrival_rate") {
		t.Fatal("disabled gate judged per worker")
	}
}

// A worker whose requests failed for lack of its own files or ports makes
// the fleet invalid, both on the merged counters and as that worker's own
// record, however few they are among the fleet's.
func TestFleetGeneratorResourceFaults(t *testing.T) {
	var bs []storedEvidence
	for range 9 {
		bs = append(bs, healthyWorker(t, 1000, 100*time.Microsecond))
	}
	bs = append(bs, healthyWorker(t, 1000, 100*time.Microsecond))
	bs[9].counters["ops.failed.generator_fault"] = 3
	bs[9].counters["ops.failed"] = 3
	run, err := mergeFleet(fleetInput(bs...))
	if err != nil {
		t.Fatal(err)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, verdict.GeneratorResourceFaults) {
		t.Fatalf("exit %d, validity %v: want the merged gate failed", run.report.ExitCode, run.report.Validity)
	}
	if !hasFailed(run.report.Validity, "worker:w09:"+verdict.GeneratorResourceFaults) {
		t.Fatalf("validity %v: want worker w09 named", run.report.Validity)
	}
	in := fleetInput(bs...)
	in.gates = verdict.DefaultGates()
	delete(in.gates, verdict.GeneratorResourceFaults)
	run, err = mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	if hasFailed(run.report.Validity, "worker:w09:"+verdict.GeneratorResourceFaults) || hasFailed(run.report.Validity, verdict.GeneratorResourceFaults) {
		t.Fatalf("gate turned off still judged: %v", run.report.Validity)
	}
}

// Failed journeys outside any SLO fail the fleet as journey_fail, not as
// an objective failure, as a standalone run reports them.
func TestFleetJourneyFailIsNotObjectiveFail(t *testing.T) {
	b := healthyWorker(t, 10, time.Microsecond)
	b.journeys = &evidencev0.JourneyOutcomes{JourneysStarted: 10, JourneysFailed: 1}
	run, err := mergeFleet(fleetInput(b))
	if err != nil {
		t.Fatal(err)
	}
	if r := run.report; r.ExitCode != 1 || r.ObjectiveFail || !r.JourneyFail {
		t.Fatalf("exit %d objective_fail %v journey_fail %v", r.ExitCode, r.ObjectiveFail, r.JourneyFail)
	}
}

// A fleet whose plan intends load but that offered none is invalid.
func TestFleetNoLoadOffered(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{Name: "demo"}, Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:10/s"}}}
	empty := storedEvidence{counters: map[string]uint64{}}
	in := fleetInput(empty, empty)
	in.plan = plan
	run, err := mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, "no_load_offered") {
		t.Fatalf("exit %d validity %v", run.report.ExitCode, run.report.Validity)
	}
	// One worker's share being empty is fine when the fleet sent load.
	in = fleetInput(empty, healthyWorker(t, 10, time.Microsecond))
	in.plan = plan
	run, err = mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	if hasSignal(run.report.Validity, "no_load_offered") {
		t.Fatalf("no_load_offered with load: %v", run.report.Validity)
	}
}

func hasPassed(recs []evidencev0.ValidityRecord, sig string) bool {
	for i := range recs {
		if r := &recs[i]; r.Signal == sig && r.Passed {
			return true
		}
	}
	return false
}

// The merged send window runs from the shared start to the hard end, or
// to the last worker's send end (on the controller clock) when all
// finished early; the drain is the longest worker drain.
func TestFleetSendWindow(t *testing.T) {
	start := int64(1_000_000_000_000)
	in := &finishInput{window: [2]int64{start, start + int64(60*time.Second)}}
	in.bundles = []storedEvidence{
		{sendEndUnixNano: start + int64(40*time.Second), drainNano: int64(2 * time.Second)},
		{sendEndUnixNano: start + int64(41*time.Second), drainNano: int64(5 * time.Second)},
	}
	in.offsets = []time.Duration{0, time.Second}
	send, drain := fleetSendWindow(in)
	if send != int64(42*time.Second) || drain != int64(5*time.Second) {
		t.Fatalf("send %v drain %v, want 42s and 5s", time.Duration(send), time.Duration(drain))
	}
	// A worker without a send end (older build): the hard end.
	in.bundles[0].sendEndUnixNano = 0
	if send, _ := fleetSendWindow(in); send != int64(60*time.Second) {
		t.Fatalf("send %v, want 60s", time.Duration(send))
	}
}
