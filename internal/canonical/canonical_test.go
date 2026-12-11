package canonical_test

import (
	"bytes"
	"encoding/hex"
	"strings"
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

func TestNilPlanErrors(t *testing.T) {
	if _, err := canonical.CanonicalBytes(nil); err == nil {
		t.Fatal("CanonicalBytes(nil): want error")
	}
	if _, err := canonical.Digest(nil); err == nil {
		t.Fatal("Digest(nil): want error")
	}
	if s, err := canonical.DigestHex(nil); err == nil || s != "" {
		t.Fatalf("DigestHex(nil) = %q, %v; want empty and error", s, err)
	}
}

func TestDigestEdgeCases(t *testing.T) {
	base := func() *planv0.Plan { return &planv0.Plan{Header: &planv0.Header{Name: "x"}} }
	tests := []struct {
		name string
		a, b *planv0.Plan
		same bool
	}{
		{"nil header equals empty header", &planv0.Plan{}, &planv0.Plan{Header: &planv0.Header{}}, true},
		{"digest only header equals empty header", &planv0.Plan{}, &planv0.Plan{Header: &planv0.Header{ContentDigest: []byte{9}}}, true},
		{"name changes digest", base(), &planv0.Plan{Header: &planv0.Header{Name: "y"}}, false},
		{"step order matters", &planv0.Plan{Steps: []*planv0.Step{{Opcode: planv0.Opcode_OP}, {Opcode: planv0.Opcode_END}}},
			&planv0.Plan{Steps: []*planv0.Step{{Opcode: planv0.Opcode_END}, {Opcode: planv0.Opcode_OP}}}, false},
		{"map insertion order ignored",
			&planv0.Plan{Capabilities: []*planv0.Capability{{Adapter: "http", Options: map[string]string{"a": "1", "b": "2", "c": "3"}}}},
			&planv0.Plan{Capabilities: []*planv0.Capability{{Adapter: "http", Options: map[string]string{"c": "3", "b": "2", "a": "1"}}}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			da, err := canonical.Digest(tt.a)
			if err != nil {
				t.Fatal(err)
			}
			db, err := canonical.Digest(tt.b)
			if err != nil {
				t.Fatal(err)
			}
			if (da == db) != tt.same {
				t.Fatalf("same digest = %v, want %v", da == db, tt.same)
			}
		})
	}
}

func TestCanonicalBytesDoesNotMutate(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{Name: "x", ContentDigest: []byte{1, 2}}}
	if _, err := canonical.CanonicalBytes(plan); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(plan.Header.ContentDigest, []byte{1, 2}) {
		t.Fatalf("input content digest changed to %x", plan.Header.ContentDigest)
	}
	empty := &planv0.Plan{}
	if _, err := canonical.CanonicalBytes(empty); err != nil {
		t.Fatal(err)
	}
	if empty.Header != nil {
		t.Fatal("CanonicalBytes set a header on its input")
	}
}

func TestDigestHexMatchesDigest(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{Name: "hex", Seed: 7}}
	d, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	s, err := canonical.DigestHex(plan)
	if err != nil {
		t.Fatal(err)
	}
	if s != hex.EncodeToString(d[:]) {
		t.Fatalf("DigestHex = %s, want %x", s, d)
	}
	if len(s) != 64 || strings.ToLower(s) != s {
		t.Fatalf("DigestHex %q is not 64 lowercase hex digits", s)
	}
}
