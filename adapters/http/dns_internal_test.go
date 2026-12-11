package httpadapter

import (
	"context"
	"net/http/httptrace"
	"testing"

	"github.com/dipjyotimetia/pulseforge/adapters/internal/httpobs"
)

// The adapter resolves names itself, so it must report the lookup to the
// request's trace or the dns phase is always zero. A cached answer is not a
// lookup and reports nothing.
func TestLookupReportsDNSPhase(t *testing.T) {
	a := New()
	p := httpobs.New(a.now)
	ctx := httptrace.WithClientTrace(context.Background(), p.ClientTrace())
	if _, err := a.lookup(ctx, "localhost"); err != nil {
		t.Skipf("no resolver for localhost: %v", err)
	}
	done := a.now()
	if dns := p.Phases(done)["dns"]; dns <= 0 {
		t.Fatalf("dns trace not reported: %v", p.Phases(done))
	}
	// The lookup is closed: dns does not grow with the op.
	if p.Phases(done)["dns"] != p.Phases(done + 1e9)["dns"] {
		t.Fatal("lookup still open after it returned")
	}
	again := httpobs.New(a.now)
	if _, err := a.lookup(httptrace.WithClientTrace(context.Background(), again.ClientTrace()), "localhost"); err != nil {
		t.Fatal(err)
	}
	if dns := again.Phases(a.now())["dns"]; dns != 0 {
		t.Fatal("a cache hit is not a lookup")
	}
}
