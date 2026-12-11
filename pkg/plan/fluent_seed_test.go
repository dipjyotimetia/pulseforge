package plan

import (
	"testing"
	"time"
)

// Seed takes a uint64 and the plan header's seed is a uint64; Build must
// accept the whole range, including seeds >= 2^63 (half of rand.Uint64()).
func TestFluentSeedAboveInt64(t *testing.T) {
	const seed = uint64(1) << 63
	p := NewPlan("x").HardEnd(time.Second).AllowHosts("a.test").Seed(seed)
	p.Scenario("s").HTTP("get", "GET", "https://a.test/")
	built, err := p.Build()
	if err != nil {
		t.Fatalf("Build with seed %d: %v", seed, err)
	}
	if built.GetHeader().GetSeed() != seed {
		t.Fatalf("seed %d", built.GetHeader().GetSeed())
	}
}
