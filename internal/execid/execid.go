// Package execid makes and checks strict-profile execution ids.
//
// An execution id names one strict run: the controller's evidence
// directory, the run id on the wire, every Kubernetes object of the run and
// its labels. It is opaque and random, so two executions of the same
// scenario never share evidence or objects, and the scenario (and so its
// plan digest) is never edited to make a run unique.
package execid

import (
	"crypto/rand"
	"encoding/base32"
	"fmt"
)

// MaxLen keeps pulseforge-<id>-controller within the 63-character limit
// of a Kubernetes label value (a Job's pods carry its name as a label).
const MaxLen = 40

// prefix makes every generated id start with a letter, as a DNS label
// that is also a readable file name.
const prefix = "x"

var lower = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// New returns a fresh execution id: "x" and 24 characters of lowercase
// base32 from 120 random bits.
func New() (string, error) {
	var b [15]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("execution id: %w", err)
	}
	return prefix + lower.EncodeToString(b[:]), nil
}

// Check accepts an RFC 1123 DNS label of at most MaxLen characters:
// lowercase letters, digits and '-', starting and ending with a letter or
// digit. Such an id is one safe path element and a valid label value.
func Check(id string) error {
	if id == "" {
		return fmt.Errorf("execution id is empty")
	}
	if len(id) > MaxLen {
		return fmt.Errorf("execution id %q is longer than %d characters", id, MaxLen)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if alnum || (c == '-' && i > 0 && i < len(id)-1) {
			continue
		}
		return fmt.Errorf("execution id %q must be lowercase letters, digits and inner '-' (a DNS label)", id)
	}
	return nil
}
