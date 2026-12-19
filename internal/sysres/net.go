package sysres

import (
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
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
// than the target failing: EMFILE, ENFILE, EADDRNOTAVAIL or EADDRINUSE
// returned by one of this process's own system calls while dialling,
// opening a socket or opening a file.
//
// Only the errno is trusted, never the error text: a server's status
// message, a proxy's error page or a WebSocket close reason can say "too
// many open files" about the server's own limits, and that is the
// target's failure. An errno that reached us through a remote peer's text
// is not an errno, so it cannot match here.
func IsResourceExhausted(err error) bool {
	if err == nil || !exhaustedErrno(err) {
		return false
	}
	if oe, ok := errors.AsType[*net.OpError](err); ok {
		// Accept, read and write failures are not running out of
		// sockets or ports to dial with.
		return oe.Op == "dial" || oe.Op == "listen"
	}
	if se, ok := errors.AsType[*os.SyscallError](err); ok {
		switch se.Syscall {
		case "socket", "bind", "connect", "dup", "pipe", "pipe2", "epollcreate1":
			return true
		}
		return false
	}
	if _, ok := errors.AsType[*os.PathError](err); ok {
		return true
	}
	// A bare errno (no operation recorded) can only have come from a
	// system call of ours.
	var errno syscall.Errno
	return errors.As(err, &errno)
}

func exhaustedErrno(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EADDRINUSE)
}

// DialWatch remembers whether a connection's latest dial ran the generator
// out of file descriptors or local ports. gRPC turns a failed dial into a
// status error that keeps only the dial error's text, which a server can
// also send; a DialWatch on the connection's own dialer keeps the errno
// evidence so the failure can be told apart from a server-sent status.
// The zero value is ready to use.
type DialWatch struct {
	fault atomic.Bool
}

// Observe records the outcome of one dial: err is the dial's error, nil
// when it connected.
func (w *DialWatch) Observe(err error) {
	w.fault.Store(err != nil && IsResourceExhausted(err))
}

// Faulted reports whether the latest dial failed because the generator
// was out of file descriptors or local ports.
func (w *DialWatch) Faulted() bool {
	return w.fault.Load()
}
