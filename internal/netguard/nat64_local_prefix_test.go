package netguard

import (
	"net"
	"testing"
)

// RFC 8215 lets an operator carve the local-use NAT64 prefix
// 64:ff9b:1::/48 into longer prefixes, and RFC 6052 places the IPv4
// address differently for /56 and /64 prefixes. A DNS answer in the /56 or
// /64 layout that maps to 169.254.169.254 must be refused, or it would
// reach the metadata service through such a NAT64 gateway.
func TestNAT64LocalUseLongerPrefixesEmbedMetadata(t *testing.T) {
	for _, s := range []string{
		"64:ff9b:1:a9:fe:a9fe::",     // /56 layout: v4 in bytes 7,9,10,11
		"64:ff9b:1:0:a9:fea9:fe00:0", // /64 layout: v4 in bytes 9..12
	} {
		if err := Check(net.ParseIP(s)); err == nil {
			t.Errorf("%s (NAT64 local-use of 169.254.169.254) was not blocked", s)
		}
	}
}
