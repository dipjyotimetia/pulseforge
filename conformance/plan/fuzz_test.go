package plan_test

import (
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/protobuf/proto"
)

// FuzzPlanDecode fuzzes protobuf unmarshaling and digest computation.
func FuzzPlanDecode(f *testing.F) {
	seed, _ := canonical.CanonicalBytes(&planv0.Plan{
		Header: &planv0.Header{ContractVersion: "0.1.0", Name: "fuzz-seed"},
	})
	f.Add(seed)

	f.Fuzz(func(t *testing.T, data []byte) {
		var p planv0.Plan
		if err := proto.Unmarshal(data, &p); err != nil {
			return
		}
		if _, err := canonical.Digest(&p); err != nil {
			t.Fatalf("digest: %v", err)
		}
		if _, err := canonical.Digest(&p); err != nil {
			t.Fatalf("digest repeat: %v", err)
		}
	})
}
