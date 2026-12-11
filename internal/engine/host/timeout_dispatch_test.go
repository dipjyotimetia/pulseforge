package host_test

import (
	"context"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// errBuiltin returns the context's error when it ends, like an HTTP client.
type errBuiltin struct{ noopBuiltin }

func (errBuiltin) Execute(ctx context.Context, _ string, _ *adapterv0.Operation) (*adapterv0.Outcome, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A timed-out op keeps the time it was dispatched, so the wait shows up as
// service time and not as scheduler lag with a service time of zero.
func TestTimeoutKeepsDispatchTime(t *testing.T) {
	const timeout = 150 * time.Millisecond
	for name, b := range map[string]port.Builtin{
		"ignores-ctx": &blockBuiltin{release: make(chan struct{})},
		"returns-err": errBuiltin{},
	} {
		t.Run(name, func(t *testing.T) {
			clock := port.NewSystem()
			h := host.New(host.Options{Clock: clock})
			h.Register("b", b)
			p, err := h.Port("b")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			before := clock.Mono()
			out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "b", Clock: clock})
			if err != nil {
				t.Fatal(err)
			}
			if bb, ok := b.(*blockBuiltin); ok {
				close(bb.release)
			}
			if out.GetStatus() != adapterv0.Status_TIMEOUT {
				t.Fatalf("status = %s, want TIMEOUT", out.GetStatus())
			}
			if d := out.GetDispatchedMonoNano(); d < before || d-before > int64(timeout/2) {
				t.Fatalf("dispatched %dns after the call, want about 0", d-before)
			}
			if svc := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); svc < int64(timeout*9/10) {
				t.Fatalf("service time %s, want about the %s timeout", time.Duration(svc), timeout)
			}
		})
	}
}
