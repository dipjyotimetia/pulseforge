package interp

import (
	"context"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

func benchExecute(b *testing.B, plan *planv0.Plan) {
	b.Helper()
	req := Request{
		Plan:         plan,
		Pool:         NewPool(1, 4, 64<<10),
		Clock:        port.NewVirtual(0),
		Adapter:      nopAdapter{},
		CaptureLimit: 64 << 10,
	}
	ctx := context.Background()
	if res, err := Execute(ctx, req); err != nil || res.Status != StatusCompleted {
		b.Fatalf("warmup: %v %v", res.Status, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Execute(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkExecuteLoop is the dispatch loop alone: 10k LOOP/JUMP steps.
func BenchmarkExecuteLoop(b *testing.B) {
	benchExecute(b, hotPlan())
}

// BenchmarkExecuteJourney is a short journey: a CEL SET, a templated OP
// and an ASSERT.
func BenchmarkExecuteJourney(b *testing.B) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "get", TemplateId: 0},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 2},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{
		{Cel: `"user-" + string(arrival_index)`},
		{Cel: `slots[0] != ""`},
	}
	plan.Templates = []*planv0.Template{{Segments: []*planv0.TemplateSegment{
		{Part: &planv0.TemplateSegment_Literal{Literal: []byte("/users/")}},
		{Part: &planv0.TemplateSegment_Slot{Slot: 0}},
	}}}
	benchExecute(b, plan)
}
