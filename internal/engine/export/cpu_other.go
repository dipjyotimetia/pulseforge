//go:build !unix

package export

import "time"

// processCPU is not measured on this platform; utilisation reports 0.
func processCPU() (time.Duration, bool) { return 0, false }
