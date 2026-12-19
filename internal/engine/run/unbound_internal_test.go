package run

import (
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

func TestUnboundOutcomes(t *testing.T) {
	op := func() *planv0.Step { return &planv0.Step{Opcode: planv0.Opcode_OP, Kind: "get"} }
	bind := func() *planv0.Step { return &planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0}} }
	end := func() *planv0.Step { return &planv0.Step{Opcode: planv0.Opcode_END} }
	unbound := func(steps ...*planv0.Step) []bool {
		got := unboundOutcomes(&planv0.Plan{Steps: steps})
		out := make([]bool, len(steps))
		for i, st := range steps {
			out[i] = got[st]
		}
		return out
	}
	eq := func(name string, got []bool, want ...bool) {
		t.Helper()
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: unbound %v, want %v", name, got, want)
			}
		}
	}
	if unboundOutcomes(&planv0.Plan{Steps: []*planv0.Step{op(), end()}}) != nil {
		t.Fatal("a plan without bind needs no marks")
	}
	eq("linear", unbound(op(), bind(), op(), end()), false, false, true, false)
	eq("replaced", unbound(op(), op(), bind(), end()), true, false, false, false)
	// pc0 op, pc1 jump_if -> 3, pc2 op, pc3 bind: both ops reach the bind.
	eq("branch", unbound(op(), &planv0.Step{Opcode: planv0.Opcode_JUMP_IF, TargetStep: 3}, op(), bind(), end()), false, false, false)
	// As the compiler lowers a loop: pc0 loop over 1..3, pc1 bind, pc2 op,
	// pc3 jump back to pc0, pc4 end. The op's outcome reaches the bind on
	// the next iteration.
	eq("loop", unbound(&planv0.Step{Opcode: planv0.Opcode_LOOP, BodyStart: 1, BodyEnd: 3, LoopBound: 3}, bind(), op(),
		&planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 0}, end()), false, false, false)
	// The same loop with the bind after it: the op's last outcome reaches it.
	eq("loop exit", unbound(&planv0.Step{Opcode: planv0.Opcode_LOOP, BodyStart: 1, BodyEnd: 2, LoopBound: 3}, op(),
		&planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 0}, bind(), end()), false, false)
	// A fork's branch starts without an outcome: the op before the fork
	// cannot reach the branch's bind, but the parent's bind it can.
	eq("fork", unbound(op(), &planv0.Step{Opcode: planv0.Opcode_FORK, TargetStep: 3}, end(), bind(), end()), true)
	eq("fork parent", unbound(op(), &planv0.Step{Opcode: planv0.Opcode_FORK, TargetStep: 4}, bind(), end(), end()), false)
	// What the walk cannot follow counts as read.
	eq("out of range", unbound(op(), &planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 99}, bind()), false)
	eq("unknown opcode", unbound(op(), &planv0.Step{Opcode: planv0.Opcode(77)}, bind()), false)
	// An op with its own capture rules is captured anyway: not marked.
	withRules := op()
	withRules.CaptureIds = []uint32{0}
	eq("rules", unbound(withRules, op(), bind(), end()), false, false)
}
