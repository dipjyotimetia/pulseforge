package netguard

import (
	"context"
	"net"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	for addr, blocked := range map[string]bool{
		"169.254.169.254": true, "fe80::1": true, "0.0.0.0": true, "::": true, "224.0.0.1": true,
		"fd00:ec2::254": true, "127.0.0.1": false, "10.0.0.5": false, "93.184.216.34": false, "::1": false,
	} {
		if err := Check(net.ParseIP(addr)); (err != nil) != blocked {
			t.Errorf("%s: err %v, blocked %v", addr, err, blocked)
		}
	}
	if Check(nil) == nil {
		t.Error("nil address allowed")
	}
}

func TestDialerVetsResolvedAddresses(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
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
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	names := map[string][]net.IP{
		"good.test":  {net.ParseIP("127.0.0.1")},
		"meta.test":  {net.ParseIP("169.254.169.254")},
		"mixed.test": {net.ParseIP("127.0.0.1"), net.ParseIP("169.254.169.254")},
	}
	d := &Dialer{Resolve: func(_ context.Context, host string) ([]net.IP, error) { return names[host], nil }}
	c, err := d.DialContext(context.Background(), "tcp", "good.test:"+port)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	for _, host := range []string{"meta.test", "mixed.test", "none.test"} {
		if _, err := d.DialContext(context.Background(), "tcp", host+":"+port); err == nil {
			t.Errorf("%s dialled", host)
		}
	}
	if _, err := d.DialContext(context.Background(), "tcp", "no-port"); err == nil || !strings.Contains(err.Error(), "port") {
		t.Errorf("bad address: %v", err)
	}
}

func TestMetadataForms(t *testing.T) {
	for _, s := range []string{"169.254.169.254", "::ffff:169.254.169.254", "64:ff9b::a9fe:a9fe", "fd00:ec2::254", "100.100.100.200"} {
		if err := Check(net.ParseIP(s)); err == nil {
			t.Errorf("%s not blocked", s)
		}
	}
	for _, s := range []string{"10.0.0.1", "64:ff9b::a00:1", "2001:db8::1", "127.0.0.1"} {
		if err := Check(net.ParseIP(s)); err != nil {
			t.Errorf("%s blocked: %v", s, err)
		}
	}
}
