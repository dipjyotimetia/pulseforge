package httpadapter

import (
	"context"
	"net"
	"syscall"
	"testing"
)

// A dial from a localAddrs source address sets IP_BIND_ADDRESS_NO_PORT, so
// the kernel picks the source port per destination at connect (M7).
func TestLocalAddrDialSetsBindNoPort(t *testing.T) {
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "local_addrs": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	c, err := a.dialContext(context.Background(), "tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	raw, err := c.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var gerr error
	if err := raw.Control(func(fd uintptr) {
		v, gerr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_IP, ipBindAddressNoPort)
	}); err != nil {
		t.Fatal(err)
	}
	if gerr != nil {
		t.Skipf("kernel does not report IP_BIND_ADDRESS_NO_PORT: %v", gerr)
	}
	if v != 1 {
		t.Fatalf("IP_BIND_ADDRESS_NO_PORT = %d, want 1", v)
	}
}
