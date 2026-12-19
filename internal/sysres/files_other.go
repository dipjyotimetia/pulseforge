//go:build !(linux || darwin || freebsd || netbsd || openbsd)

package sysres

// RaiseNoFile does nothing where there is no RLIMIT_NOFILE.
func RaiseNoFile() (uint64, error) { return 0, nil }

// NoFileLimit is 0: no open-files limit is known here.
func NoFileLimit() uint64 { return 0 }

// OpenFiles is -1: open descriptors cannot be counted here.
func OpenFiles() int { return -1 }
