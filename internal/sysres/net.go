package sysres

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// portRangeFile is Linux's ephemeral port range. Tests replace it.
var portRangeFile = "/proc/sys/net/ipv4/ip_local_port_range"

// EphemeralPorts is how many local ports the kernel hands out for outgoing
// connections (Linux's ip_local_port_range), and whether it is known. Each
// connection to one destination address and port needs its own local port
// per source address, so this bounds the connections a generator can hold
// open to one target from one source IP.
func EphemeralPorts() (int, bool) {
	raw, err := os.ReadFile(portRangeFile)
	if err != nil {
		return 0, false
	}
	f := strings.Fields(string(raw))
	if len(f) != 2 {
		return 0, false
	}
	lo, err1 := strconv.Atoi(f[0])
	hi, err2 := strconv.Atoi(f[1])
	if err1 != nil || err2 != nil || hi < lo {
		return 0, false
	}
	return hi - lo + 1, true
}

// IsResourceExhausted reports whether err is the generator running out of
// its own resources (file descriptors, local ports or addresses) rather
// than the target failing: EMFILE, ENFILE, EADDRNOTAVAIL, EADDRINUSE, or
// their messages when the error lost its errno.
func IsResourceExhausted(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "too many open files") ||
		strings.Contains(msg, "cannot assign requested address") ||
		strings.Contains(msg, "address already in use")
}
