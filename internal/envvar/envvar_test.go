package envvar

import "testing"

func TestLookupAndGet(t *testing.T) {
	t.Setenv("TYPHON_ENVVAR_T1", "v")
	if v := Get("TYPHON_ENVVAR_T1"); v != "v" {
		t.Fatalf("Get = %q, want v", v)
	}
	t.Setenv("TYPHON_ENVVAR_T2", "")
	if v, ok := Lookup("TYPHON_ENVVAR_T2"); !ok || v != "" {
		t.Fatalf("Lookup = %q, %v; want \"\", true", v, ok)
	}
	if _, ok := Lookup("TYPHON_ENVVAR_UNSET_T3"); ok {
		t.Fatal("unset variable reported as set")
	}
}

func TestOwned(t *testing.T) {
	for name, want := range map[string]bool{
		"TYPHON_TOKEN": true, "typhon_token": true, "TYPHON": false,
		"PULSEFORGE_TOKEN": false, "HOME": false,
	} {
		if got := Owned(name); got != want {
			t.Errorf("Owned(%q) = %v, want %v", name, got, want)
		}
	}
}
