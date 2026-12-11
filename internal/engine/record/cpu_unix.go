//go:build unix

package record

import (
	"bytes"
	"os"
	"runtime"
	"strconv"
	"syscall"
)

func processCPUNanos() uint64 {
	var best uint64
	if runtime.GOOS == "linux" {
		if n, err := cpuNanosProc(); err == nil && n > best {
			best = n
		}
	}
	if n, err := cpuNanosRusage(); err == nil && n > best {
		best = n
	}
	return best
}

// cpuNanosProc reads utime+stime from /proc/self/stat. Clock ticks are USER_HZ (100 on Linux).
func cpuNanosProc() (uint64, error) {
	b, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, err
	}
	rparen := bytes.LastIndexByte(b, ')')
	if rparen < 0 || rparen+2 >= len(b) {
		return 0, strconv.ErrSyntax
	}
	fields := bytes.Fields(b[rparen+2:])
	// After the comm field: state, ppid, pgrp, session, tty, tpgid, flags,
	// minflt, cminflt, majflt, cmajflt, utime, stime.
	if len(fields) < 13 {
		return 0, strconv.ErrSyntax
	}
	utime, err := strconv.ParseUint(string(fields[11]), 10, 64)
	if err != nil {
		return 0, err
	}
	stime, err := strconv.ParseUint(string(fields[12]), 10, 64)
	if err != nil {
		return 0, err
	}
	const ticksPerSec = 100
	return (utime + stime) * (1_000_000_000 / ticksPerSec), nil
}

func cpuNanosRusage() (uint64, error) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, err
	}
	n := timevalNanos(ru.Utime) + timevalNanos(ru.Stime)
	if n < 0 {
		return 0, strconv.ErrRange
	}
	return uint64(n), nil
}

func timevalNanos(tv syscall.Timeval) int64 {
	return int64(tv.Sec)*1_000_000_000 + int64(tv.Usec)*1_000
}
