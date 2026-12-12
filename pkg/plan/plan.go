// Package plan builds plan.v0.Plan values and stamps the canonical content digest.
package plan

import (
	"errors"

	"github.com/dipjyotimetia/pulseforge/contracts"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

// Builder accumulates one scenario, steps, and expressions at the plan
// level (opcodes and CEL). To build runnable plans with URLs, headers,
// bodies, captures, metrics, thresholds and several scenarios, use NewPlan.
type Builder struct {
	name        string
	hasScenario bool
	workload    string
	policy      string
	ceiling     uint32
	steps       []stepCall
	exprs       []exprCall
	err         error
}

type stepCall struct {
	op   planv0.Opcode
	kind string
}

type exprCall struct {
	cel        string
	resultType string
}

// New starts a builder with the plan name. An empty name fails at Build.
func New(name string) *Builder {
	return &Builder{name: name}
}

// Scenario records the single scenario. A second call fails at Build.
// The scenario entry step is 0.
func (b *Builder) Scenario(workload, policy string, ceiling uint32) *Builder {
	if b == nil {
		return nil
	}
	if b.hasScenario {
		b.err = errors.New("plan: scenario may be set once")
		return b
	}
	b.hasScenario = true
	b.workload = workload
	b.policy = policy
	b.ceiling = ceiling
	return b
}

// Step appends one plan step in call order.
func (b *Builder) Step(opcode planv0.Opcode, kind string) *Builder {
	if b == nil {
		return nil
	}
	b.steps = append(b.steps, stepCall{op: opcode, kind: kind})
	return b
}

// Expr appends one CEL expression in call order.
func (b *Builder) Expr(cel, resultType string) *Builder {
	if b == nil {
		return nil
	}
	b.exprs = append(b.exprs, exprCall{cel: cel, resultType: resultType})
	return b
}

// Build returns the plan with contract version 0.1.0, seed 1, and content digest.
func (b *Builder) Build() (*planv0.Plan, error) {
	if b == nil || b.name == "" {
		return nil, errors.New("plan: name is required")
	}
	if b.err != nil {
		return nil, b.err
	}
	p := &planv0.Plan{
		Header: &planv0.Header{
			ContractVersion: contracts.Version,
			Name:            b.name,
			Seed:            1,
		},
	}
	if b.hasScenario {
		p.Scenarios = []*planv0.Scenario{{
			EntryStep:       0,
			WorkloadModel:   b.workload,
			OverloadPolicy:  b.policy,
			InFlightCeiling: b.ceiling,
		}}
	}
	for _, st := range b.steps {
		p.Steps = append(p.Steps, &planv0.Step{Opcode: st.op, Kind: st.kind})
	}
	for _, ex := range b.exprs {
		p.Expressions = append(p.Expressions, &planv0.Expression{Cel: ex.cel, ResultType: ex.resultType})
	}
	sum, err := canonical.Digest(p)
	if err != nil {
		return nil, err
	}
	p.Header.ContentDigest = append([]byte(nil), sum[:]...)
	return p, nil
}
