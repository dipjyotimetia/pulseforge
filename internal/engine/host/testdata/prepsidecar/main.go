// Command prepsidecar is a test sidecar that reports the Prepare config and
// the sessions it has seen, and exits on request, so tests can check that a
// restarted sidecar gets its Prepare and sessions back.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"sync"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
)

type server struct {
	adapterv0.UnimplementedAdapterServer
	mu       sync.Mutex
	mode     string
	sessions map[string]bool
}

func (s *server) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "prep", ContractVersion: "0.1.0", Kinds: []*adapterv0.OperationKind{
		{Name: "state", InteractionShape: "Call"}, {Name: "crash", InteractionShape: "Call"},
	}}, nil
}

func (s *server) Prepare(_ context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	s.mu.Lock()
	s.mode = req.GetConfig()["mode"]
	s.mu.Unlock()
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (s *server) Sessions(stream grpc.BidiStreamingServer[adapterv0.SessionCommand, adapterv0.SessionEvent]) error {
	for {
		cmd, err := stream.Recv()
		if err != nil {
			return nil
		}
		if o := cmd.GetOpen(); o != nil {
			s.mu.Lock()
			s.sessions[o.GetSessionKey()] = true
			s.mu.Unlock()
			_ = stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Ready{Ready: &adapterv0.SessionReady{SessionKey: o.GetSessionKey()}}})
		}
		if c := cmd.GetClose(); c != nil {
			s.mu.Lock()
			delete(s.sessions, c.GetSessionKey())
			s.mu.Unlock()
			return nil
		}
	}
}

func (s *server) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	for {
		fr, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		op := fr.GetOp()
		if op == nil {
			continue
		}
		if op.GetKind() == "crash" {
			fmt.Fprintln(os.Stderr, "boom: crash requested")
			os.Exit(3)
		}
		s.mu.Lock()
		capt, _ := json.Marshal(map[string]any{"mode": s.mode, "sessions": len(s.sessions)})
		s.mu.Unlock()
		if err := stream.Send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Outcome{Outcome: &adapterv0.Outcome{
			OpId: op.GetOpId(), Status: adapterv0.Status_OK, CapturesJson: capt,
		}}}); err != nil {
			return err
		}
	}
}

func (s *server) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}

func main() {
	sock := flag.String("socket", "", "socket")
	flag.Parse()
	_ = os.Remove(*sock)
	lis, err := net.Listen("unix", *sock)
	if err != nil {
		panic(err)
	}
	g := grpc.NewServer()
	adapterv0.RegisterAdapterServer(g, &server{sessions: map[string]bool{}})
	_ = g.Serve(lis)
}
