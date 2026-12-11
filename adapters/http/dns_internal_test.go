package httpadapter

import (
	"context"
	"net/http/httptrace"
	"testing"
)

// The adapter resolves names itself, so it must report the lookup to the
// request's trace or the dns phase is always zero. A cached answer is not a
// lookup and reports nothing.
func TestLookupReportsDNSPhase(t *testing.T) {
	a := New()
	p := &phaseTrace{}
	ctx := httptrace.WithClientTrace(context.Background(), p.trace())
	if _, err := a.lookup(ctx, "localhost"); err != nil {
		t.Skipf("no resolver for localhost: %v", err)
	}
	if p.dnsStart == 0 || p.dnsDone == 0 || p.dnsDone < p.dnsStart {
		t.Fatalf("dns trace not reported: start %d done %d", p.dnsStart, p.dnsDone)
	}
	again := &phaseTrace{}
	if _, err := a.lookup(httptrace.WithClientTrace(context.Background(), again.trace()), "localhost"); err != nil {
		t.Fatal(err)
	}
	if again.dnsStart != 0 {
		t.Fatal("a cache hit is not a lookup")
	}
}
