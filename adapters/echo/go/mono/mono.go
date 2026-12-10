// Package mono exposes a process-local monotonic clock in nanoseconds.
//
// PulseForge adapters stamp operation phases on the host monotonic timeline.
// Sidecars approximate that timeline with time.Since from a fixed origin
// (equivalent to reading runtime nanotime deltas, without importing runtime internals).
package mono

import "time"

var origin = time.Now()

// Nano returns monotonic nanoseconds since process start.
func Nano() int64 {
	return time.Since(origin).Nanoseconds()
}
