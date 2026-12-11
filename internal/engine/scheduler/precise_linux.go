//go:build linux

package scheduler

import (
	"runtime"
	"syscall"
	"time"
)

// prSetTimerSlack is prctl's PR_SET_TIMERSLACK.
const prSetTimerSlack = 29

// preciseTimingThread locks the calling goroutine to its OS thread and
// sets that thread's timer slack to 1 ns, so nanosleep wakes within tens
// of microseconds instead of the default 50 us slack. The returned func
// restores the default slack and unlocks the thread.
func preciseTimingThread() func() {
	runtime.LockOSThread()
	_, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, prSetTimerSlack, 1, 0)
	return func() {
		if errno == 0 {
			// 0 restores the thread's default slack.
			_, _, _ = syscall.RawSyscall(syscall.SYS_PRCTL, prSetTimerSlack, 0, 0)
		}
		runtime.UnlockOSThread()
	}
}

// preciseSleep blocks the thread for d with nanosleep, which, unlike a Go
// timer, is not rounded to the runtime's millisecond poll granularity.
func preciseSleep(d time.Duration) {
	ts := syscall.NsecToTimespec(int64(d))
	_ = syscall.Nanosleep(&ts, nil)
}
