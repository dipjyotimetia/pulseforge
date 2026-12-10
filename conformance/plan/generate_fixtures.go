//go:build ignore

// Fixture generator: go run ./conformance/plan/generate_fixtures.go
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/protobuf/encoding/protojson"
)

func main() {
	dir := filepath.Join("conformance", "plan", "fixtures")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		panic(err)
	}
	manifest := make([]manifestEntry, 0, len(fixtures))
	marshalOpts := protojson.MarshalOptions{EmitUnpopulated: false, UseProtoNames: false}
	for i, f := range fixtures {
		name := fmt.Sprintf("%03d_%s", i+1, f.slug)
		digest, err := canonical.DigestHex(f.plan)
		if err != nil {
			panic(err)
		}
		raw, err := marshalOpts.Marshal(f.plan)
		if err != nil {
			panic(err)
		}
		path := filepath.Join(dir, name+".json")
		if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
			panic(err)
		}
		manifest = append(manifest, manifestEntry{File: name + ".json", Digest: digest})
	}
	mb, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), append(mb, '\n'), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %d fixtures to %s\n", len(fixtures), dir)
}

type manifestEntry struct {
	File   string `json:"file"`
	Digest string `json:"digest"`
}

type fixture struct {
	slug string
	plan *planv0.Plan
}

func basePlan(name string, seed uint64) *planv0.Plan {
	return &planv0.Plan{
		Header: &planv0.Header{
			ContractVersion: "0.1.0",
			Name:            name,
			Seed:            seed,
		},
	}
}

var fixtures = func() []fixture {
	var out []fixture
	add := func(slug string, p *planv0.Plan) {
		out = append(out, fixture{slug: slug, plan: p})
	}

	add("minimal", basePlan("minimal", 1))

	for i := 0; i < 5; i++ {
		p := basePlan(fmt.Sprintf("http_smoke_%d", i), uint64(i+10))
		p.Capabilities = []*planv0.Capability{{
			Adapter:            "http",
			MinContractVersion: "0.1.0",
			OperationKinds:     []string{"GET", "POST"},
			ImageDigest:        "sha256:deadbeef",
		}}
		p.Scenarios = []*planv0.Scenario{{
			EntryStep:         0,
			WorkloadModel:     "constant:10/s",
			OverloadPolicy:    []string{"Drop", "Queue", "Abort"}[i%3],
			VariableSlotCount: uint32(i + 1),
			InFlightCeiling:   uint32(64 << i),
			Phases:            []string{"warmup", "steady"},
		}}
		p.Steps = []*planv0.Step{
			{Opcode: planv0.Opcode_OP, AdapterId: 0, Kind: "GET", TimeoutNano: int64(3e9)},
			{Opcode: planv0.Opcode_END},
		}
		add(fmt.Sprintf("http_%d", i), p)
	}

	for i := 0; i < 8; i++ {
		p := basePlan(fmt.Sprintf("grpc_stream_%d", i), uint64(100+i))
		p.Steps = []*planv0.Step{
			{Opcode: planv0.Opcode_STREAM_OPEN, AdapterId: 1, Kind: "Subscribe"},
			{Opcode: planv0.Opcode_STREAM_RECV, HandleSlot: uint32(i)},
			{Opcode: planv0.Opcode_STREAM_CLOSE, HandleSlot: uint32(i)},
			{Opcode: planv0.Opcode_END},
		}
		p.Expressions = []*planv0.Expression{{
			Cel:        fmt.Sprintf(`"key-" + string(shard) + "-" + string(%d)`, i),
			ResultType: "string",
		}}
		add(fmt.Sprintf("stream_%d", i), p)
	}

	for i := 0; i < 6; i++ {
		p := basePlan(fmt.Sprintf("control_flow_%d", i), uint64(200+i))
		p.Steps = []*planv0.Step{
			{Opcode: planv0.Opcode_SET, HandleSlot: 1, ExprId: 0},
			{Opcode: planv0.Opcode_JUMP_IF, ExprId: 0, TargetStep: 4},
			{Opcode: planv0.Opcode_OP, Kind: "POST"},
			{Opcode: planv0.Opcode_JUMP, TargetStep: 5},
			{Opcode: planv0.Opcode_PAUSE, TimeoutNano: int64(i) * 1e6},
			{Opcode: planv0.Opcode_LOOP, BodyStart: 1, BodyEnd: 4, LoopBound: uint32(i + 1)},
			{Opcode: planv0.Opcode_FORK, BodyStart: 1, BodyEnd: 2},
			{Opcode: planv0.Opcode_JOIN, JoinPolicy: 1},
			{Opcode: planv0.Opcode_ASSERT, ExprId: 0},
			{Opcode: planv0.Opcode_TXN_BEGIN, TxnMetricId: 1},
			{Opcode: planv0.Opcode_TXN_END},
			{Opcode: planv0.Opcode_END},
		}
		p.Expressions = []*planv0.Expression{{Cel: "arrival_index > 0", ResultType: "bool"}}
		add(fmt.Sprintf("control_%d", i), p)
	}

	for i := 0; i < 6; i++ {
		p := basePlan(fmt.Sprintf("rich_%d", i), uint64(300+i))
		setHardEnd(p, i)
		p.Templates = []*planv0.Template{{Segments: []*planv0.TemplateSegment{
			{Part: &planv0.TemplateSegment_Literal{Literal: []byte("hello")}},
			{Part: &planv0.TemplateSegment_Slot{Slot: uint32(i)}},
		}}}
		p.Captures = []*planv0.Capture{{RuleType: "jsonpath", Rule: "$.id", TargetSlot: 1}}
		p.Metrics = []*planv0.MetricDef{{Scenario: "s1", Step: "op", Measure: "arrival_latency"}}
		p.DataSources = []*planv0.DataSource{{Location: "file:///data.csv", Format: "csv", SelectionMode: "round_robin"}}
		p.Thresholds = []*planv0.Threshold{{
			MetricId:   1,
			Statistic:  "p99",
			Comparison: "lte",
			Limit:      float64(100 + i),
			Window:     "steady",
		}}
		p.SourceMap = []*planv0.SourceMapEntry{{StepId: 0, File: "journey.yaml", Line: uint32(10 + i), Column: 2}}
		add(fmt.Sprintf("rich_%d", i), p)
	}

	// Pad to at least 30 with opcode permutations.
	for len(out) < 30 {
		n := len(out)
		p := basePlan(fmt.Sprintf("pad_%d", n), uint64(900+n))
		p.Steps = []*planv0.Step{
			{Opcode: planv0.Opcode_AWAIT_REG, KeyExprId: uint32(n)},
			{Opcode: planv0.Opcode_BIND, HandleSlot: uint32(n % 5)},
			{Opcode: planv0.Opcode_AWAIT, SubscriptionId: uint32(n)},
			{Opcode: planv0.Opcode_STREAM_SEND, HandleSlot: 1},
			{Opcode: planv0.Opcode_END},
		}
		add(fmt.Sprintf("pad_%d", n), p)
	}

	return out
}()

func setHardEnd(p *planv0.Plan, i int) {
	if p.Header == nil {
		p.Header = &planv0.Header{}
	}
	p.Header.HardEndUnixNano = int64(1_700_000_000_000_000_000 + int64(i)*int64(1e9))
}
