package envvar

import (
	"bytes"
	"strings"
	"testing"
)

func captureWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := warnOut
	warnOut = &buf
	warnMu.Lock()
	warned = map[string]bool{}
	warnMu.Unlock()
	t.Cleanup(func() { warnOut = prev })
	return &buf
}

func TestNewNameWins(t *testing.T) {
	buf := captureWarnings(t)
	t.Setenv("TYPHON_ENVVAR_T1", "new")
	t.Setenv("PULSEFORGE_ENVVAR_T1", "old")
	if v := Get("TYPHON_ENVVAR_T1"); v != "new" {
		t.Fatalf("Get = %q, want new", v)
	}
	if buf.Len() != 0 {
		t.Fatalf("unexpected warning %q", buf.String())
	}
}

func TestEmptyNewNameStillWins(t *testing.T) {
	captureWarnings(t)
	t.Setenv("TYPHON_ENVVAR_T2", "")
	t.Setenv("PULSEFORGE_ENVVAR_T2", "old")
	if v, ok := Lookup("TYPHON_ENVVAR_T2"); !ok || v != "" {
		t.Fatalf("Lookup = %q, %v; want \"\", true", v, ok)
	}
}

func TestLegacyFallbackWarnsOnce(t *testing.T) {
	buf := captureWarnings(t)
	t.Setenv("PULSEFORGE_ENVVAR_T3", "old")
	for range 3 {
		if v := Get("TYPHON_ENVVAR_T3"); v != "old" {
			t.Fatalf("Get = %q, want old", v)
		}
	}
	if n := strings.Count(buf.String(), "PULSEFORGE_ENVVAR_T3 is deprecated; set TYPHON_ENVVAR_T3"); n != 1 {
		t.Fatalf("warned %d times: %q", n, buf.String())
	}
}

func TestUnsetAndForeignNames(t *testing.T) {
	captureWarnings(t)
	if _, ok := Lookup("TYPHON_ENVVAR_UNSET_T4"); ok {
		t.Fatal("unset variable reported as set")
	}
	t.Setenv("PULSEFORGE_ENVVAR_T5", "old")
	if _, ok := Lookup("OTHER_ENVVAR_T5"); ok {
		t.Fatal("a non-Typhon name must not fall back")
	}
	t.Setenv("OTHER_ENVVAR_T6", "x")
	if v := Get("OTHER_ENVVAR_T6"); v != "x" {
		t.Fatalf("plain lookup = %q", v)
	}
}

func TestOwned(t *testing.T) {
	for name, want := range map[string]bool{
		"TYPHON_SECRET": true, "typhon_token": true, "PULSEFORGE_SECRET": true,
		"PulseForge_Token": true, "TYPHO": false, "HOME": false, "PULSE": false,
	} {
		if got := Owned(name); got != want {
			t.Errorf("Owned(%q) = %v, want %v", name, got, want)
		}
	}
}
