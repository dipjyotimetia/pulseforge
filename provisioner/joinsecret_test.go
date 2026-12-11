package provisioner

import (
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// S6: the join Secret is per run, and a minted join nonce reaches the
// controller.
func TestJoinSecretIsPerRunAndNonceReachesController(t *testing.T) {
	plan := &planv0.Plan{
		Header:    &planv0.Header{HardEndUnixNano: int64(time.Minute)},
		Scenarios: []*planv0.Scenario{{InFlightCeiling: 2}},
	}
	raw, err := Render(RenderInput{
		Image:             "img",
		RunID:             "run-7",
		Workers:           1,
		Plan:              plan,
		Scenarios:         []ScenarioFile{{Name: "a.yaml", Content: []byte("name: run-7\n")}},
		JoinToken:         "join:tok:abc",
		JoinNonce:         "0123456789abcdef",
		InsecurePlaintext: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	out := string(raw)
	if strings.Contains(out, "name: pulseforge-join\n") || strings.Count(out, "pulseforge-run-7-join") < 2 {
		t.Fatalf("join Secret is not per run:\n%s", out)
	}
	if !strings.Contains(out, "PULSEFORGE_JOIN_NONCE") || !strings.Contains(out, "0123456789abcdef") {
		t.Fatalf("controller does not get the join nonce:\n%s", out)
	}
}
