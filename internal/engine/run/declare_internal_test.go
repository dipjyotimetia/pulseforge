package run

import (
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
)

// A sidecar's get or delete op does not reach the HTTP adapter, so its
// step is not declared with a phantom status="200" series.
func TestSidecarIDs(t *testing.T) {
	plan := &planv0.Plan{Capabilities: []*planv0.Capability{
		{Adapter: "http"},
		{Adapter: "redis", Options: map[string]string{extadapter.KeySocket: "/tmp/x.sock"}},
	}}
	ids := sidecarIDs(plan)
	if !ids[1] || ids[0] {
		t.Fatalf("sidecar ids %v, want only 1", ids)
	}
	if sidecarIDs(&planv0.Plan{}) != nil {
		t.Fatal("a plan without sidecars has none")
	}
}
