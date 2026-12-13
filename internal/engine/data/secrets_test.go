package data

import (
	"context"
	"strings"
	"testing"
)

// S9: a plan must not read Typhon's own credentials through secret://env.
func TestEnvResolverDeniesTyphonNames(t *testing.T) {
	t.Setenv("TYPHON_TOKEN", "join-token")
	t.Setenv("typhon_lower", "x")
	t.Setenv("PULSEFORGE_TOKEN", "legacy-token")
	t.Setenv("PF_OK_SECRET", "fine")
	for _, name := range []string{"TYPHON_TOKEN", "typhon_lower", "TYPHON_UNSET_ANYTHING", "PULSEFORGE_TOKEN", "pulseforge_lower"} {
		v, err := EnvResolver{}.Resolve(context.Background(), "secret://env/"+name)
		if err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("%s: want reserved error, got %q, %v", name, v, err)
		}
	}
	if v, err := (EnvResolver{}).Resolve(context.Background(), "secret://env/PF_OK_SECRET"); err != nil || v != "fine" {
		t.Fatalf("ordinary name: %q, %v", v, err)
	}
}
