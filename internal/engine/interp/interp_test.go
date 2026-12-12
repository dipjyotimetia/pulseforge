package interp

import (
	"context"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

func TestRequestErrors(t *testing.T) {
	_, err := Execute(context.Background(), Request{})
	if err == nil {
		t.Fatal("nil plan returned a nil error")
	}
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{}}}
	res, err := Execute(context.Background(), Request{Plan: plan, Scenario: 1})
	if err == nil {
		t.Fatal("bad scenario returned a nil error")
	}
	if res.Status == StatusFailed {
		t.Fatal("bad scenario reported StatusFailed")
	}
}

func TestOpcodes(t *testing.T) {
	t.Run("op ok", testOPOK)
	t.Run("op failure class", testOPFailureClass)
	t.Run("op failure class zero continues", testOPFailureContinues)
	t.Run("set literal", testSETLiteral)
	t.Run("set expr slots[0]", testSETExprSlots)
	t.Run("set expr types", testSETExprTypes)
	t.Run("assert", testASSERT)
	t.Run("jump", testJUMP)
	t.Run("jump if", testJUMPIF)
	t.Run("loop visits", testLOOPVisits)
	t.Run("fork join ok", testFORKJOINOK)
	t.Run("fork join policy 1", testFORKJOINFail)
	t.Run("fork join policy 0", testFORKJOINIgnore)
	t.Run("pause", testPAUSE)
	t.Run("deliver then await", testDeliverAwait)
	t.Run("await timeout", testAwaitTimeout)
	t.Run("nil correlator", testNilCorrelator)
	t.Run("bind json pointer", testBINDPointer)
	t.Run("bind header and body", testBINDHeaderBody)
	t.Run("stream open", testSTREAMOpen)
	t.Run("txn mismatch", testTXN)
	t.Run("cancel", func(t *testing.T) { synctest.Test(t, testCancel) })
	t.Run("capture overflow", testCaptureOverflow)
	t.Run("debug trace", testDebugTrace)
	t.Run("cel budget", testCELBudget)
}

func testOPOK(t *testing.T) {
	clk := port.NewVirtual(1000)
	fake := &fakeAdapter{}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, TemplateId: 0},
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo", TemplateId: 1, TimeoutNano: 50},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Templates = []*planv0.Template{
		lit("7"),
		{
			Segments: []*planv0.TemplateSegment{
				{Part: &planv0.TemplateSegment_Literal{Literal: []byte("id=")}},
				{Part: &planv0.TemplateSegment_Slot{Slot: 0}},
			},
		},
	}
	res := execOK(t, plan, Request{Clock: clk, Adapter: fake, SessionKey: "sess-1"})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if res.Trace != nil || res.Slots != nil {
		t.Fatal("non-debug result contains slices")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.ops != 1 || len(fake.payloads) != 1 || string(fake.payloads[0]) != "id=7" {
		t.Fatalf("op payload %#v ops %d", fake.payloads, fake.ops)
	}
	if fake.kinds[0] != "echo" || fake.keys[0] != "sess-1" || fake.deadlines[0] != 1050 {
		t.Fatalf("kind %q key %q deadline %d", fake.kinds[0], fake.keys[0], fake.deadlines[0])
	}
}

func testOPFailureClass(t *testing.T) {
	fake := &fakeAdapter{status: adapterv0.Status_ERROR}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo", FailureClass: 7},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Adapter: fake})
	if res.Status != StatusFailed || res.FailureClass != 7 {
		t.Fatalf("status %s class %d", res.Status, res.FailureClass)
	}
	if res.Steps != 1 {
		t.Fatalf("steps %d, END should not have run", res.Steps)
	}
}

func testOPFailureContinues(t *testing.T) {
	fake := &fakeAdapter{status: adapterv0.Status_ERROR}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo", FailureClass: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Adapter: fake})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if fake.ops != 1 || res.Steps != 2 {
		t.Fatalf("ops %d steps %d", fake.ops, res.Steps)
	}
}

func testSETLiteral(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, TemplateId: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Templates = []*planv0.Template{lit("hello")}
	// A broken expression at id 0 must not run when ExprId is unset.
	plan.Expressions = []*planv0.Expression{{Cel: "not an expression (("}}
	res := execOK(t, plan, Request{Debug: true})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if len(res.Slots) == 0 || res.Slots[0] != "hello" {
		t.Fatalf("slots %#v", res.Slots)
	}
}

func testSETExprSlots(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, TemplateId: 0},
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 1, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Templates = []*planv0.Template{lit("abc")}
	plan.Expressions = []*planv0.Expression{{Cel: "slots[0]"}}
	res := execOK(t, plan, Request{Debug: true, Seed: 3, Shard: 1, ArrivalIndex: 9})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s detail %s", res.Status, traceDetail(res))
	}
	if res.Slots[0] != "abc" || res.Slots[1] != "abc" {
		t.Fatalf("slots %#v", res.Slots)
	}
}

func testSETExprTypes(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 1, ExprId: 2},
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 2, ExprId: 3},
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 3, ExprId: 4},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{
		{Cel: "true"},
		{Cel: "false"},
		{Cel: "41 + 1"},
		{Cel: "1.5"},
	}
	res := execOK(t, plan, Request{Debug: true})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s detail %s", res.Status, traceDetail(res))
	}
	want := []string{"true", "false", "42", "1.5"}
	for i, w := range want {
		if res.Slots[i] != w {
			t.Fatalf("slot %d = %q, want %q", i, res.Slots[i], w)
		}
	}
}

func testASSERT(t *testing.T) {
	pass := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	pass.Expressions = []*planv0.Expression{{Cel: "true"}}
	res := execOK(t, pass, Request{})
	if res.Status != StatusCompleted {
		t.Fatalf("truthy status %s", res.Status)
	}

	failPlan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	failPlan.Expressions = []*planv0.Expression{{Cel: "false"}}
	res = execOK(t, failPlan, Request{})
	if res.Status != StatusFailed || res.FailureClass != 1 {
		t.Fatalf("falsy status %s class %d", res.Status, res.FailureClass)
	}

	classed := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1, FailureClass: 9},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	classed.Expressions = []*planv0.Expression{{Cel: `""`}}
	res = execOK(t, classed, Request{})
	if res.Status != StatusFailed || res.FailureClass != 9 {
		t.Fatalf("empty string status %s class %d", res.Status, res.FailureClass)
	}

	zero := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1, FailureClass: 4},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	zero.Expressions = []*planv0.Expression{{Cel: "0"}}
	res = execOK(t, zero, Request{})
	if res.Status != StatusFailed || res.FailureClass != 4 {
		t.Fatalf("zero status %s class %d", res.Status, res.FailureClass)
	}
}

func testJUMP(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 2},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: "false"}}
	res := execOK(t, plan, Request{})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
}

func testJUMPIF(t *testing.T) {
	truthy := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_JUMP_IF, ExprId: 1, TargetStep: 2},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 2},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	truthy.Expressions = []*planv0.Expression{{Cel: "true"}, {Cel: "false"}}
	res := execOK(t, truthy, Request{})
	if res.Status != StatusCompleted {
		t.Fatalf("truthy status %s", res.Status)
	}

	falsy := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_JUMP_IF, ExprId: 1, TargetStep: 2},
		&planv0.Step{Opcode: planv0.Opcode_END},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1},
	)
	falsy.Expressions = []*planv0.Expression{{Cel: "false"}}
	res = execOK(t, falsy, Request{})
	if res.Status != StatusCompleted {
		t.Fatalf("falsy status %s class %d", res.Status, res.FailureClass)
	}
}

func testLOOPVisits(t *testing.T) {
	fake := &fakeAdapter{}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_LOOP, LoopBound: 3, BodyStart: 1, BodyEnd: 2},
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Adapter: fake})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if fake.ops != 3 {
		t.Fatalf("op calls = %d, want 3", fake.ops)
	}
}

func testFORKJOINOK(t *testing.T) {
	fake := &fakeAdapter{}
	pool := NewPool(2, 4, 1024)
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, TemplateId: 0},
		&planv0.Step{Opcode: planv0.Opcode_FORK, TargetStep: 4, JoinPolicy: 0},
		&planv0.Step{Opcode: planv0.Opcode_JOIN, JoinPolicy: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, TemplateId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Templates = []*planv0.Template{lit("parent"), lit("child")}
	res := execOK(t, plan, Request{Adapter: fake, Pool: pool, Debug: true})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if fake.ops != 1 {
		t.Fatalf("op calls = %d, want 1", fake.ops)
	}
	if res.Slots[0] != "parent" {
		t.Fatalf("parent slot changed to %q", res.Slots[0])
	}
	if len(pool.free) != 2 {
		t.Fatalf("pool free = %d, want 2", len(pool.free))
	}
}

func testFORKJOINFail(t *testing.T) {
	pool := NewPool(2, 4, 1024)
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_FORK, TargetStep: 3, JoinPolicy: 1},
		&planv0.Step{Opcode: planv0.Opcode_JOIN, JoinPolicy: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1, FailureClass: 4},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: "false"}}
	res := execOK(t, plan, Request{Pool: pool})
	if res.Status != StatusFailed || res.FailureClass != 4 {
		t.Fatalf("status %s class %d", res.Status, res.FailureClass)
	}
	if len(pool.free) != 2 {
		t.Fatalf("pool free = %d, want 2", len(pool.free))
	}
}

func testFORKJOINIgnore(t *testing.T) {
	pool := NewPool(2, 4, 1024)
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_FORK, TargetStep: 3, JoinPolicy: 0},
		&planv0.Step{Opcode: planv0.Opcode_JOIN, JoinPolicy: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1, FailureClass: 4},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: "false"}}
	res := execOK(t, plan, Request{Pool: pool})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s class %d", res.Status, res.FailureClass)
	}
}

func testPAUSE(t *testing.T) {
	clk := port.NewVirtual(10)
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: 25},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Clock: clk})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if clk.Mono() != 35 {
		t.Fatalf("mono = %d, want 35", clk.Mono())
	}
}

func testDeliverAwait(t *testing.T) {
	corr := NewMemoryCorrelator()
	corr.Deliver("order", []byte(`{"a":{"b":"ok"}}`))
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_AWAIT_REG, Kind: "order", HandleSlot: 0},
		&planv0.Step{Opcode: planv0.Opcode_AWAIT, Kind: "order", TimeoutNano: int64(time.Second)},
		&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0}},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Captures = []*planv0.Capture{{
		RuleType:   "json_pointer",
		Rule:       "/a/b",
		TargetSlot: 1,
	}}
	res := execOK(t, plan, Request{Correlator: corr, Debug: true})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s detail %s", res.Status, traceDetail(res))
	}
	if res.Slots[0] != "order" || res.Slots[1] != "ok" {
		t.Fatalf("slots %#v", res.Slots)
	}
}

func testAwaitTimeout(t *testing.T) {
	corr := NewMemoryCorrelator()
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_AWAIT_REG, Kind: "missing", HandleSlot: 0},
		&planv0.Step{Opcode: planv0.Opcode_AWAIT, Kind: "missing", TimeoutNano: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Correlator: corr})
	if res.Status != StatusFailed {
		t.Fatalf("status %s", res.Status)
	}
}

func testNilCorrelator(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_AWAIT, Kind: "missing", TimeoutNano: int64(time.Second)},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{})
	if res.Status != StatusFailed {
		t.Fatalf("status %s", res.Status)
	}
}

func testBINDPointer(t *testing.T) {
	fake := &fakeAdapter{captures: []byte(`{"a":{"b":"v"}}`)}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0}},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Captures = []*planv0.Capture{{RuleType: "json_pointer", Rule: "/a/b", TargetSlot: 0}}
	res := execOK(t, plan, Request{Adapter: fake, Debug: true})
	if res.Status != StatusCompleted || res.Slots[0] != "v" {
		t.Fatalf("status %s slots %#v", res.Status, res.Slots)
	}

	fake = &fakeAdapter{captures: []byte(`["z","y"]`)}
	plan = basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0}},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Captures = []*planv0.Capture{{RuleType: "json_pointer", Rule: "/0", TargetSlot: 2}}
	res = execOK(t, plan, Request{Adapter: fake, Debug: true})
	if res.Status != StatusCompleted || res.Slots[2] != "z" {
		t.Fatalf("index status %s slots %#v", res.Status, res.Slots)
	}
}

func testBINDHeaderBody(t *testing.T) {
	raw := []byte(`{"headers":{"Content-Type":"application/json","X-Request-Id":"abc"},"body":"payload","status":204}`)
	fake := &fakeAdapter{captures: raw}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0, 1}},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Captures = []*planv0.Capture{
		{RuleType: "header", Rule: "x-request-id", TargetSlot: 0},
		{RuleType: "body", Rule: "", TargetSlot: 1},
	}
	res := execOK(t, plan, Request{Adapter: fake, Debug: true})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s detail %s", res.Status, traceDetail(res))
	}
	if res.Slots[0] != "abc" || res.Slots[1] != "payload" {
		t.Fatalf("slots %#v", res.Slots)
	}
}

func testSTREAMOpen(t *testing.T) {
	fake := &fakeAdapter{}
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_STREAM_OPEN, Kind: "sub"},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, plan, Request{Adapter: fake})
	if res.Status != StatusCompleted {
		t.Fatalf("status %s", res.Status)
	}
	if len(fake.streams) != 1 || fake.streams[0] != planv0.Opcode_STREAM_OPEN || fake.kinds[0] != "sub" {
		t.Fatalf("streams %#v kinds %#v", fake.streams, fake.kinds)
	}

	fake = &fakeAdapter{status: adapterv0.Status_ERROR}
	plan = basePlan(
		&planv0.Step{Opcode: planv0.Opcode_STREAM_OPEN, Kind: "sub", FailureClass: 3},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res = execOK(t, plan, Request{Adapter: fake})
	if res.Status != StatusFailed || res.FailureClass != 3 {
		t.Fatalf("stream failure status %s class %d", res.Status, res.FailureClass)
	}
}

func testTXN(t *testing.T) {
	mismatch := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_TXN_END},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res := execOK(t, mismatch, Request{})
	if res.Status != StatusFailed {
		t.Fatalf("mismatch status %s", res.Status)
	}

	ok := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_TXN_BEGIN},
		&planv0.Step{Opcode: planv0.Opcode_TXN_END},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	res = execOK(t, ok, Request{})
	if res.Status != StatusCompleted {
		t.Fatalf("balanced status %s", res.Status)
	}

	extra := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_TXN_BEGIN},
		&planv0.Step{Opcode: planv0.Opcode_TXN_END},
		&planv0.Step{Opcode: planv0.Opcode_TXN_END},
	)
	res = execOK(t, extra, Request{})
	if res.Status != StatusFailed {
		t.Fatalf("extra end status %s", res.Status)
	}
}

func testCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	plan := basePlan(&planv0.Step{Opcode: planv0.Opcode_END})
	res, err := Execute(ctx, Request{Plan: plan, Pool: NewPool(1, 2, 128)})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusAborted {
		t.Fatalf("status %s", res.Status)
	}

	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	plan = basePlan(
		&planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: int64(5 * time.Second)},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	start := time.Now()
	res, err = Execute(ctx, Request{Plan: plan, Pool: NewPool(1, 2, 128)})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusAborted {
		t.Fatalf("pause status %s", res.Status)
	}
	// The bubble's clock moves only when every goroutine is blocked, so a
	// prompt abort ends exactly when the cancel fires.
	if elapsed != 30*time.Millisecond {
		t.Fatalf("pause aborted after %s, want 30ms (when the context was cancelled)", elapsed)
	}
}

func testCaptureOverflow(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, TemplateId: 0, Kind: "echo"},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Templates = []*planv0.Template{lit("0123456789abcdef")}
	res := execOK(t, plan, Request{CaptureLimit: 8, Adapter: &fakeAdapter{}})
	if res.Status != StatusFailed {
		t.Fatalf("status %s", res.Status)
	}
}

func testDebugTrace(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_ASSERT, ExprId: 1, FailureClass: 2},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: "false"}}
	plan.SourceMap = []*planv0.SourceMapEntry{{
		StepId: 0, File: "journey.yaml", Line: 10, Column: 2,
	}}
	res := execOK(t, plan, Request{Debug: true})
	if res.Status != StatusFailed || res.FailureClass != 2 {
		t.Fatalf("status %s class %d", res.Status, res.FailureClass)
	}
	if len(res.Trace) != 1 {
		t.Fatalf("trace %#v", res.Trace)
	}
	tr := res.Trace[0]
	if tr.PC != 0 || tr.Opcode != planv0.Opcode_ASSERT || tr.File != "journey.yaml" || tr.Line != 10 || tr.Column != 2 || tr.Detail == "" {
		t.Fatalf("trace %+v", tr)
	}
	if res.Slots == nil {
		t.Fatal("debug slots were not copied")
	}
}

func testCELBudget(t *testing.T) {
	// A long comprehension stays within the parser recursion limit and still
	// spends more than DefaultStepBudget at runtime.
	var b []byte
	b = append(b, '[')
	for i := range 400 {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '1')
	}
	b = append(b, "].exists(x, x == 0)"...)
	expr := string(b)
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: 0, ExprId: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: expr}}
	res := execOK(t, plan, Request{Debug: true})
	if res.Status != StatusFailed {
		t.Fatalf("status %s slots %#v", res.Status, res.Slots)
	}
	if len(res.Trace) == 0 || res.Trace[0].Detail != detailBudget {
		t.Fatalf("trace %#v", res.Trace)
	}
}

func TestAwaitCELKey(t *testing.T) {
	corr := NewMemoryCorrelator()
	corr.Deliver("corr", []byte(`{"a":"z"}`))
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_AWAIT_REG, KeyExprId: 1, HandleSlot: 0},
		&planv0.Step{Opcode: planv0.Opcode_AWAIT, HandleSlot: 0, TimeoutNano: int64(time.Second)},
		&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{0}},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	plan.Expressions = []*planv0.Expression{{Cel: `"corr"`}}
	plan.Captures = []*planv0.Capture{{RuleType: "json_pointer", Rule: "/a", TargetSlot: 1}}
	res := execOK(t, plan, Request{Correlator: corr, Debug: true})
	if res.Status != StatusCompleted || res.Slots[0] != "corr" || res.Slots[1] != "z" {
		t.Fatalf("status %s slots %#v detail %s", res.Status, res.Slots, traceDetail(res))
	}
}

func TestDeliverDuringAwait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		corr := NewMemoryCorrelator()
		type awaited struct {
			p   []byte
			err error
		}
		done := make(chan awaited, 1)
		go func() {
			p, err := corr.Await(context.Background(), "k", 5*time.Second)
			done <- awaited{p, err}
		}()
		waitForWaiter(t, corr, "k")
		corr.Deliver("k", []byte("x"))
		got := <-done
		if got.err != nil {
			t.Fatal(got.err)
		}
		if string(got.p) != "x" {
			t.Fatalf("payload %q", got.p)
		}
	})
}

func TestForbiddenImports(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	entries, err := os.ReadDir(filepath.Dir(file))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || len(name) < 3 || name[len(name)-3:] != ".go" {
			continue
		}
		if len(name) > 8 && name[len(name)-8:] == "_test.go" {
			continue
		}
		path := filepath.Join(filepath.Dir(file), name)
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if forbiddenImport(p) {
				t.Errorf("%s imports %s", name, p)
			}
		}
	}
}

func forbiddenImport(path string) bool {
	switch path {
	case "net/http", "google.golang.org/grpc", "golang.org/x/net":
		return true
	}
	const prefix = "golang.org/x/net/"
	return len(path) >= len(prefix) && path[:len(prefix)] == prefix
}

func TestHotPathAllocs(t *testing.T) {
	pool := NewPool(1, 1, 64<<10)
	plan := hotPlan()
	ctx := context.Background()
	req := Request{
		Plan:         plan,
		Pool:         pool,
		Clock:        port.NewVirtual(0),
		Adapter:      nopAdapter{},
		CaptureLimit: 64 << 10,
	}
	res, err := Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusCompleted {
		t.Fatalf("warmup status %s", res.Status)
	}
	if res.Trace != nil || res.Slots != nil {
		t.Fatal("non-debug result contains slices")
	}
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = Execute(ctx, req)
	})
	if allocs != 0 {
		t.Fatalf("allocs per run = %v, want 0", allocs)
	}
}

func TestPoolGetPutAllocs(t *testing.T) {
	pool := NewPool(1, 4, 128)
	s := pool.Get()
	pool.Put(s)
	allocs := testing.AllocsPerRun(100, func() {
		sess := pool.Get()
		pool.Put(sess)
	})
	if allocs != 0 {
		t.Fatalf("allocs per run = %v, want 0", allocs)
	}
}

func TestRSSSmoke(t *testing.T) {
	pool := NewPool(1, 1, 64<<10)
	req := Request{
		Plan:         hotPlan(),
		Pool:         pool,
		Clock:        port.NewVirtual(0),
		Adapter:      nopAdapter{},
		CaptureLimit: 64 << 10,
	}
	ctx := context.Background()
	for range 200 {
		if _, err := Execute(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	before := mustRSS(t)
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		res, err := Execute(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != StatusCompleted {
			t.Fatalf("status %s", res.Status)
		}
	}
	after := mustRSS(t)
	if before > 0 && after > before && (after-before)*100 >= before*25 {
		t.Fatalf("rss grew from %d to %d pages", before, after)
	}
}

func TestHourSoak(t *testing.T) {
	if os.Getenv("PULSEFORGE_SOAK") != "1" {
		t.Skip("set PULSEFORGE_SOAK=1 to run the one-hour soak")
	}
	pool := NewPool(1, 1, 64<<10)
	req := Request{
		Plan:         hotPlan(),
		Pool:         pool,
		Clock:        port.NewVirtual(0),
		Adapter:      nopAdapter{},
		CaptureLimit: 64 << 10,
	}
	ctx := context.Background()
	for range 100 {
		if _, err := Execute(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	base := mustRSS(t)
	deadline := time.Now().Add(time.Hour)
	next := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		res, err := Execute(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != StatusCompleted {
			t.Fatalf("status %s", res.Status)
		}
		if time.Now().After(next) {
			runtime.GC()
			rss := mustRSS(t)
			if base > 0 && (rss*100 > base*105 || rss*100 < base*95) {
				t.Fatalf("rss %d left the ±5%% band around %d", rss, base)
			}
			next = time.Now().Add(5 * time.Second)
		}
	}
}

func hotPlan() *planv0.Plan {
	return basePlan(
		&planv0.Step{Opcode: planv0.Opcode_LOOP, LoopBound: 10000, BodyStart: 1, BodyEnd: 1},
		&planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: 0},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
}

func basePlan(steps ...*planv0.Step) *planv0.Plan {
	return &planv0.Plan{
		Scenarios: []*planv0.Scenario{{EntryStep: 0, VariableSlotCount: 4}},
		Steps:     steps,
	}
}

func lit(s string) *planv0.Template {
	return &planv0.Template{Segments: []*planv0.TemplateSegment{{
		Part: &planv0.TemplateSegment_Literal{Literal: []byte(s)},
	}}}
}

func execOK(t *testing.T, plan *planv0.Plan, req Request) Result {
	t.Helper()
	if req.Pool == nil {
		req.Pool = NewPool(2, 4, 4096)
	}
	if req.Clock == nil {
		req.Clock = port.NewVirtual(0)
	}
	req.Plan = plan
	ctx := context.Background()
	res, err := Execute(ctx, req)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	return res
}

func traceDetail(res Result) string {
	if len(res.Trace) == 0 {
		return ""
	}
	return res.Trace[len(res.Trace)-1].Detail
}

func mustRSS(t *testing.T) uint64 {
	t.Helper()
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		t.Fatal(err)
	}
	i := 0
	for i < len(b) && b[i] != ' ' {
		i++
	}
	for i < len(b) && b[i] == ' ' {
		i++
	}
	j := i
	for j < len(b) && b[j] >= '0' && b[j] <= '9' {
		j++
	}
	n, err := strconv.ParseUint(string(b[i:j]), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

type fakeAdapter struct {
	mu        sync.Mutex
	status    adapterv0.Status
	captures  []byte
	err       error
	ops       int
	kinds     []string
	payloads  [][]byte
	deadlines []int64
	keys      []string
	streams   []planv0.Opcode
}

func (f *fakeAdapter) Prepare(context.Context, map[string]string, map[string]string) error {
	return nil
}
func (f *fakeAdapter) OpenSession(context.Context, string, map[string]string) error { return nil }
func (f *fakeAdapter) CloseSession(context.Context, string) error                   { return nil }
func (f *fakeAdapter) Teardown(context.Context) error                               { return nil }
func (f *fakeAdapter) Credits() int                                                 { return 1 }

func (f *fakeAdapter) Execute(_ context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops++
	f.kinds = append(f.kinds, req.Kind)
	f.payloads = append(f.payloads, append([]byte(nil), req.Payload...))
	f.deadlines = append(f.deadlines, req.DeadlineMono)
	f.keys = append(f.keys, req.SessionKey)
	if f.err != nil {
		return nil, f.err
	}
	return &adapterv0.Outcome{
		Status:       f.status,
		OpId:         req.OpID,
		CapturesJson: append([]byte(nil), f.captures...),
	}, nil
}

func (f *fakeAdapter) Stream(_ context.Context, op planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.streams = append(f.streams, op)
	f.kinds = append(f.kinds, req.Kind)
	if f.err != nil {
		return nil, f.err
	}
	return &adapterv0.Outcome{Status: f.status, OpId: req.OpID}, nil
}
