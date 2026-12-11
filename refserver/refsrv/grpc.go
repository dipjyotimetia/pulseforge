package refsrv

import (
	"context"
	"net"
	"time"

	refserverv0 "github.com/dipjyotimetia/pulseforge/refserver/gen/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type echoGRPC struct {
	refserverv0.UnimplementedEchoServer
	srv *Server
}

func (e *echoGRPC) Echo(ctx context.Context, req *refserverv0.EchoRequest) (*refserverv0.EchoResponse, error) {
	start := time.Now()
	e.srv.script.waitStall()
	serviceSleep := e.srv.script.sampleServiceTime()
	if serviceSleep > 0 {
		timer := time.NewTimer(serviceSleep)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, status.Error(codes.Canceled, ctx.Err().Error())
		case <-timer.C:
		}
	}
	serviceNS := time.Since(start).Nanoseconds()

	if e.srv.script.shouldError() {
		e.srv.truth.append(TruthRecord{
			Transport:     "grpc",
			Method:        "Echo",
			ServiceTimeNS: serviceNS,
			GRPCCode:      codes.Internal.String(),
		})
		return nil, status.Error(codes.Internal, "scripted error")
	}

	body := req.GetBody()
	sb := e.srv.script.slowBody()
	if sb.Enabled && sb.BodyBytes > 0 && len(body) == 0 {
		body = make([]byte, sb.BodyBytes)
	}

	e.srv.truth.append(TruthRecord{
		Transport:     "grpc",
		Method:        "Echo",
		ServiceTimeNS: serviceNS,
		StatusCode:    200,
	})

	return &refserverv0.EchoResponse{Body: body}, nil
}

func (s *Server) serveGRPC(lis net.Listener) error {
	grpcSrv := grpc.NewServer()
	refserverv0.RegisterEchoServer(grpcSrv, &echoGRPC{srv: s})
	return grpcSrv.Serve(lis)
}
