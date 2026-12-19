package ws

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"syscall"
	"testing"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
)

// A server that closes with a reason naming a resource limit is the target
// failing, not the generator (H1).
func TestCloseReasonAboutResourcesIsTargetError(t *testing.T) {
	for _, reason := range []string{"too many open files", "cannot assign requested address", "address already in use"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
			if err != nil {
				return
			}
			defer c.CloseNow()
			if _, _, err := c.Read(context.Background()); err != nil {
				return
			}
			_ = c.Close(websocket.StatusInternalError, reason)
		}))
		a := New()
		if err := a.Prepare(context.Background(), nil, nil); err != nil {
			t.Fatal(err)
		}
		payload, _ := json.Marshal(map[string]string{"url": srv.URL, "message": "ping"})
		out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{OpId: 1, Kind: "websocket", Payload: payload})
		srv.Close()
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() == adapterv0.Status_OK || out.GetStatus() == adapterv0.Status_GENERATOR_FAULT {
			t.Fatalf("%q: status %s (%s), want a target error", reason, out.GetStatus(), out.GetErrorMessage())
		}
	}
}

func TestClassifyGeneratorFaultNeedsErrno(t *testing.T) {
	ctx := context.Background()
	closeErr := websocket.CloseError{Code: websocket.StatusInternalError, Reason: "too many open files"}
	if st, _, _ := classify(ctx, closeErr); st == adapterv0.Status_GENERATOR_FAULT {
		t.Fatal("close reason classified as generator fault")
	}
	local := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("socket", syscall.EMFILE)}
	if st, _, _ := classify(ctx, local); st != adapterv0.Status_GENERATOR_FAULT {
		t.Fatalf("local errno: %s", st)
	}
}
