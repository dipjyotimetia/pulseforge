//go:build linux || darwin || freebsd || netbsd || openbsd

package sysres

import (
	"os"
	"runtime"
	"syscall"
)

// RaiseNoFile raises the soft open-files limit (RLIMIT_NOFILE) to the hard
// limit, as servers and load generators do: the default soft limit (often
// 1,024) is far below what a run with thousands of connections needs, and
// the hard limit is what the administrator allows. It returns the soft
// limit in effect afterwards.
func RaiseNoFile() (uint64, error) {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return 0, err
	}
	want := lim.Max
	if runtime.GOOS == "darwin" && want > darwinOpenMax {
		// macOS refuses a soft limit above OPEN_MAX when the hard
		// limit is "unlimited".
		want = darwinOpenMax
	}
	if lim.Cur >= want {
		return uint64(lim.Cur), nil
	}
	old := lim.Cur
	lim.Cur = want
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return uint64(old), err
	}
	return uint64(want), nil
}

// darwinOpenMax is macOS's kern.maxfilesperproc default ceiling for a
// process's soft limit.
const darwinOpenMax = 24576

// NoFileLimit is the soft open-files limit, or 0 when it cannot be read or
// there is none.
func NoFileLimit() uint64 {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return 0
	}
	if lim.Cur >= 1<<62 { // RLIM_INFINITY
		return 0
	}
	return uint64(lim.Cur)
}

// OpenFiles is how many file descriptors the process has open, or -1 when
// it cannot be counted.
func OpenFiles() int {
	dir := "/proc/self/fd"
	if runtime.GOOS != "linux" {
		dir = "/dev/fd"
	}
	f, err := os.Open(dir)
	if err != nil {
		return -1
	}
	defer f.Close()
	n := 0
	for {
		names, err := f.Readdirnames(4096)
		n += len(names)
		if err != nil || len(names) == 0 {
			break
		}
	}
	// The directory read itself holds one descriptor.
	return max(n-1, 0)
}
