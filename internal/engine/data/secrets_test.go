package data

import (
	"context"
	"strings"
	"testing"
)

// S9: a plan must not read PulseForge's own credentials through secret://env.
func TestEnvResolverDeniesPulseForgeNames(t *testing.T) {
	t.Setenv("PULSEFORGE_TOKEN", "join-token")
	t.Setenv("pulseforge_lower", "x")
	t.Setenv("PF_OK_SECRET", "fine")
	for _, name := range []string{"PULSEFORGE_TOKEN", "pulseforge_lower", "PULSEFORGE_UNSET_ANYTHING"} {
		v, err := EnvResolver{}.Resolve(context.Background(), "secret://env/"+name)
		if err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("%s: want reserved error, got %q, %v", name, v, err)
		}
	}
	if v, err := (EnvResolver{}).Resolve(context.Background(), "secret://env/PF_OK_SECRET"); err != nil || v != "fine" {
		t.Fatalf("ordinary name: %q, %v", v, err)
	}
}
