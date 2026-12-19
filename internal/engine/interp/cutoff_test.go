package interp

import (
	"context"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// cancelAdapter ends the run's context while the op is in flight, then
// returns the outcome it was given: an answer that arrived as the run
// ended (complete) or a cut-off call (partial).
type cancelAdapter struct {
	nopAdapter
	cancel context.CancelFunc
	out    *adapterv0.Outcome
}

func (a cancelAdapter) Execute(_ context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	a.cancel()
	return a.out, nil
}

// An op whose adapter returned a complete successful outcome as the run's
// context ended is a measured request, not a cut-off one.
func TestCompletedOutcomeAtTheCutIsRecorded(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "http", FailureClass: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	for _, tc := range []struct {
		name    string
		out     *adapterv0.Outcome
		ok      bool
		errType string
	}{
		{"complete", &adapterv0.Outcome{Status: adapterv0.Status_OK, DispatchedMonoNano: 10, CompletedMonoNano: 20, NativeCode: 200}, true, ""},
		{"cut", &adapterv0.Outcome{Status: adapterv0.Status_TIMEOUT}, false, CutOffClass},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			res, err := Execute(ctx, Request{Plan: plan, Adapter: cancelAdapter{cancel: cancel, out: tc.out}, IntendedMono: 5})
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != StatusAborted || len(res.Ops) != 1 {
				t.Fatalf("status %s ops %d, want aborted with one op", res.Status, len(res.Ops))
			}
			op := res.Ops[0]
			if op.OK != tc.ok || op.ErrorClass != tc.errType {
				t.Fatalf("op ok %v class %q, want %v %q", op.OK, op.ErrorClass, tc.ok, tc.errType)
			}
			if tc.ok && (op.Completed != 20 || op.NativeCode != 200 || !op.FirstOfJourney) {
				t.Fatalf("complete op recorded as %+v", op)
			}
		})
	}
}
