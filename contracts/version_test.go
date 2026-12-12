package contracts

import (
	"regexp"
	"testing"
)

func TestVersion(t *testing.T) {
	if !regexp.MustCompile(`^\d+\.\d+\.\d+$`).MatchString(Version) {
		t.Fatalf("contracts/VERSION %q is not MAJOR.MINOR.PATCH", Version)
	}
}
