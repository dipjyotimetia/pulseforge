// Package envvar reads Typhon's own environment variables, the ones
// named TYPHON_*.
package envvar

import (
	"os"
	"strings"
)

// Prefix starts every variable Typhon reads for itself.
const Prefix = "TYPHON_"

// Lookup returns the value of name and whether it is set.
func Lookup(name string) (string, bool) {
	return os.LookupEnv(name)
}

// Get is Lookup without the flag: unset reads as "".
func Get(name string) string {
	return os.Getenv(name)
}

// Owned reports whether name, compared case-insensitively as Windows
// environment names are, carries Typhon's prefix: a variable Typhon reads
// for itself and keeps from plans and sidecars.
func Owned(name string) bool {
	return len(name) >= len(Prefix) && strings.EqualFold(name[:len(Prefix)], Prefix)
}
