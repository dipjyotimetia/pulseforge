// Package contracts carries the version shared by the PulseForge wire
// contracts under this directory (adapter, plan, evidence, worker).
package contracts

import (
	_ "embed"
	"strings"
)

//go:embed VERSION
var version string

// Version is contracts/VERSION: the contract_version an adapter reports
// from Describe and a plan carries in its header.
var Version = strings.TrimSpace(version)
