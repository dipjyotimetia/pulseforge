package httpadapter

import (
	"syscall"
)

// ipBindAddressNoPort is Linux's IP_BIND_ADDRESS_NO_PORT (since 4.2; the
// syscall package does not name it).
const ipBindAddressNoPort = 24

// bindNoPort is a Dialer.Control that sets IP_BIND_ADDRESS_NO_PORT before a
// dial with a source address (localAddrs). Without it, bind() picks the
// local port before connect() knows the destination, so each source
// address can hold only one connection per ephemeral port across every
// target, and binding runs out of ports (EADDRINUSE) long before the
// per-destination 4-tuples do. With it the kernel picks the port at
// connect(), per destination. A kernel that does not know the option
// keeps the old behaviour.
func bindNoPort(_, _ string, c syscall.RawConn) error {
	return c.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, ipBindAddressNoPort, 1)
	})
}
