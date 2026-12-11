//go:build !linux

package scheduler

import "time"

// preciseTimingThread is a no-op where there is no precise sleep.
func preciseTimingThread() func() { return func() {} }

// preciseSleep returns at once: without a precise kernel sleep the timing
// thread spins the last slice of each gap.
func preciseSleep(time.Duration) {}
