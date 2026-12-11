package compiler

import (
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

// The plan name is the fleet run id, a path component of run output and a
// field of fleet tokens (role:<nonce>|<run>|<exp>:<mac>), so names that
// would break any of those are refused. Spaces stay allowed.
func TestPlanNameRefusesUnsafeCharacters(t *testing.T) {
	withName := func(name string) string {
		return strings.Replace(objBase, "name: t\n", "name: "+strconv.Quote(name)+"\n", 1)
	}
	for _, name := range []string{"a/b", `a\b`, "a|b", "shop:flow", "a\tb", "a\nb", "a\x00b", "a\x7fb", "\u0085x", ".", ".."} {
		wantDiag(t, withName(name), "plan name")
	}
	for _, name := range []string{"shop flow", "checkout", "rich_0", "Demo accuracy", "a.b", "...", "über-test"} {
		plan, diags, err := compilePlan(t, withName(name))
		if err != nil {
			t.Errorf("name %q refused: %v %v", name, err, diags)
			continue
		}
		if plan.GetHeader().GetName() != name {
			t.Errorf("name %q compiled as %q", name, plan.GetHeader().GetName())
		}
	}
}

// A compiled plan read from disk gets the same check, since it never went
// through the YAML lowering.
func TestLoadPlanProtoRefusesUnsafeName(t *testing.T) {
	plan, _, err := compilePlan(t, objBase)
	if err != nil {
		t.Fatal(err)
	}
	plan.Header.Name = "a|b"
	plan.Header.ContentDigest = nil
	data, err := proto.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPlanProto(data); err == nil || !strings.Contains(err.Error(), "plan name") {
		t.Fatalf("LoadPlanProto with name a|b: %v", err)
	}
}

// Header.Seed is a uint64 and the seed field takes its whole range,
// including values >= 2^63 (half of rand.Uint64()).
func TestSeedTakesFullUint64Range(t *testing.T) {
	for _, seed := range []uint64{0, 1 << 63, ^uint64(0)} {
		body := strings.Replace(objBase, "seed: 1\n", "seed: "+strconv.FormatUint(seed, 10)+"\n", 1)
		plan, diags, err := compilePlan(t, body)
		if err != nil {
			t.Errorf("seed %d refused: %v %v", seed, err, diags)
			continue
		}
		if got := plan.GetHeader().GetSeed(); got != seed {
			t.Errorf("seed %d compiled as %d", seed, got)
		}
	}
	wantDiag(t, strings.Replace(objBase, "seed: 1\n", "seed: -1\n", 1), "seed must be a non-negative integer")
	wantDiag(t, strings.Replace(objBase, "seed: 1\n", "seed: 18446744073709551616\n", 1), "seed")
}
