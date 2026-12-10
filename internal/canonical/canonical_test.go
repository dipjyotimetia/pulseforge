package canonical_test

import (
	"bytes"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

func TestDigestIgnoresContentDigestField(t *testing.T) {
	plan := &planv0.Plan{
		Header: &planv0.Header{
			ContractVersion: "0.1.0",
			Name:            "t",
		},
	}
	d1, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	plan.Header.ContentDigest = []byte{1, 2, 3}
	d2, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 {
		t.Fatalf("digest changed when content_digest set: %x vs %x", d1, d2)
	}
}

func TestCanonicalBytesDeterministic(t *testing.T) {
	plan := &planv0.Plan{
		Header: &planv0.Header{Name: "x", Seed: 42},
		Steps: []*planv0.Step{
			{Opcode: planv0.Opcode_OP, Kind: "GET"},
			{Opcode: planv0.Opcode_END},
		},
	}
	a, err := canonical.CanonicalBytes(plan)
	if err != nil {
		t.Fatal(err)
	}
	b, err := canonical.CanonicalBytes(plan)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("canonical bytes not stable across calls")
	}
}
