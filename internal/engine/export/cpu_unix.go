//go:build unix

package export

import (
	"syscall"
	"time"
)

// processCPU is user plus system CPU time of this process from getrusage.
func processCPU() (time.Duration, bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, false
	}
	tv := func(t syscall.Timeval) time.Duration {
		return time.Duration(int64(t.Sec))*time.Second + time.Duration(int64(t.Usec))*time.Microsecond
	}
	return tv(ru.Utime) + tv(ru.Stime), true
}
