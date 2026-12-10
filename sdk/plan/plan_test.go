package plan

import (
	"bytes"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

func sample() *Builder {
	return New("demo").
		Scenario("constant:1/s", "Drop", 4).
		Step(planv0.Opcode_OP, "get").
		Step(planv0.Opcode_END, "").
		Expr("1 < 2", "bool")
}

func TestBuildDigest(t *testing.T) {
	p, err := sample().Build()
	if err != nil {
		t.Fatal(err)
	}
	if p.Header.ContractVersion != "0.1.0" || p.Header.Name != "demo" || p.Header.Seed != 1 {
		t.Fatalf("header %+v", p.Header)
	}
	if len(p.Scenarios) != 1 || p.Scenarios[0].EntryStep != 0 || p.Scenarios[0].InFlightCeiling != 4 {
		t.Fatalf("scenario %+v", p.Scenarios)
	}
	if len(p.Steps) != 2 || p.Steps[0].Kind != "get" || p.Steps[0].Opcode != planv0.Opcode_OP {
		t.Fatalf("steps %+v", p.Steps)
	}
	if len(p.Expressions) != 1 || p.Expressions[0].Cel != "1 < 2" {
		t.Fatalf("expr %+v", p.Expressions)
	}
	sum, err := canonical.Digest(p)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Header.ContentDigest, sum[:]) {
		t.Fatal("digest bytes differ from canonical.Digest")
	}
	other, err := sample().Build()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Header.ContentDigest, other.Header.ContentDigest) {
		t.Fatal("identical builders differ")
	}
	changed, err := New("demo").
		Scenario("constant:1/s", "Drop", 4).
		Step(planv0.Opcode_OP, "post").
		Step(planv0.Opcode_END, "").
		Expr("1 < 2", "bool").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(p.Header.ContentDigest, changed.Header.ContentDigest) {
		t.Fatal("kind change should change digest")
	}
}

func TestBuildErrors(t *testing.T) {
	if _, err := New("").Scenario("constant:1/s", "Drop", 1).Build(); err == nil {
		t.Fatal("expected empty name error")
	}
	if _, err := New("demo").Scenario("constant:1/s", "Drop", 1).Scenario("constant:2/s", "Queue", 2).Build(); err == nil {
		t.Fatal("expected second scenario error")
	}
}
