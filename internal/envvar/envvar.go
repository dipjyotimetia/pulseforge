// Package envvar reads Typhon's own environment variables.
//
// Typhon was called PulseForge until its first release. Each TYPHON_X
// variable still falls back to its old PULSEFORGE_X name, with a one-time
// warning on stderr, so existing deployments, CI jobs and Secrets keep
// working while they move to the new names. The new name wins when both are
// set, even when it is set to the empty string.
package envvar

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

const (
	// Prefix starts every variable Typhon reads for itself.
	Prefix = "TYPHON_"
	// LegacyPrefix is the prefix the same variables had before the rename.
	LegacyPrefix = "PULSEFORGE_"
)

var (
	warnMu sync.Mutex
	warned = map[string]bool{}
	// warnOut receives the deprecation warnings; tests replace it.
	warnOut io.Writer = os.Stderr
)

// Lookup returns the value of name, a TYPHON_ variable, and whether it is
// set. When name is unset it falls back to the PULSEFORGE_ spelling and
// warns once per variable. A name without the TYPHON_ prefix is a plain
// os.LookupEnv.
func Lookup(name string) (string, bool) {
	if v, ok := os.LookupEnv(name); ok {
		return v, true
	}
	rest, ok := strings.CutPrefix(name, Prefix)
	if !ok {
		return "", false
	}
	legacy := LegacyPrefix + rest
	v, ok := os.LookupEnv(legacy)
	if !ok {
		return "", false
	}
	warnMu.Lock()
	first := !warned[legacy]
	warned[legacy] = true
	warnMu.Unlock()
	if first {
		fmt.Fprintf(warnOut, "warning: %s is deprecated; set %s instead (PulseForge was renamed to Typhon)\n", legacy, name)
	}
	return v, true
}

// Get is Lookup without the flag: unset reads as "".
func Get(name string) string {
	v, _ := Lookup(name)
	return v
}

// Owned reports whether name, compared case-insensitively as Windows
// environment names are, carries Typhon's prefix or the legacy one: a
// variable Typhon reads for itself and keeps from plans and sidecars.
func Owned(name string) bool {
	for _, p := range []string{Prefix, LegacyPrefix} {
		if len(name) >= len(p) && strings.EqualFold(name[:len(p)], p) {
			return true
		}
	}
	return false
}
