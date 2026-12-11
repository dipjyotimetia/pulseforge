package mockserver

import (
	"context"
	"io"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/adapters/grpcstream"
	refserverv0 "github.com/dipjyotimetia/pulseforge/refserver/gen/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TalkMethod is the bidi stream method the grpcstream adapter calls by
// default: each frame is answered with the same bytes.
const TalkMethod = "/pulseforge.stream.v0.Echo/Talk"

// EchoMethod is the unary echo (protobuf, so `json` requests work through
// server reflection).
const EchoMethod = "/pulseforge.refserver.v0.Echo/Echo"

type echoGRPC struct {
	refserverv0.UnimplementedEchoServer
	s *Server
}

func (e *echoGRPC) Echo(ctx context.Context, req *refserverv0.EchoRequest) (*refserverv0.EchoResponse, error) {
	start := time.Now()
	failed, err := e.s.work(ctx, EPGRPCEcho)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	in := proto.Size(req)
	if failed {
		e.s.stats.Record(EPGRPCEcho, time.Since(start), true, in, 0)
		return nil, status.Error(codes.Unavailable, "scripted failure")
	}
	resp := &refserverv0.EchoResponse{Body: req.GetBody()}
	e.s.stats.Record(EPGRPCEcho, time.Since(start), false, in, proto.Size(resp))
	return resp, nil
}

// talkDesc mirrors grpcstream.EchoServiceDesc with a service time per
// frame. Frames use the grpcstream adapter's raw codec.
func (s *Server) talkDesc() *grpc.ServiceDesc {
	d := grpcstream.EchoServiceDesc
	d.Streams = []grpc.StreamDesc{{
		StreamName:    "Talk",
		ServerStreams: true,
		ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			for {
				var frame []byte
				err := stream.RecvMsg(&frame)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				start := time.Now()
				failed, err := s.work(stream.Context(), EPGRPCTalk)
				if err != nil {
					return status.FromContextError(err).Err()
				}
				if failed {
					s.stats.Record(EPGRPCTalk, time.Since(start), true, len(frame), 0)
					return status.Error(codes.Unavailable, "scripted failure")
				}
				service := time.Since(start)
				if err := stream.SendMsg(&frame); err != nil {
					return err
				}
				s.stats.Record(EPGRPCTalk, service, false, len(frame), len(frame))
			}
		},
	}}
	return &d
}

func (s *Server) newGRPC() *grpc.Server {
	g := grpc.NewServer()
	refserverv0.RegisterEchoServer(g, &echoGRPC{s: s})
	// A nil implementation skips the handler type check: talkDesc's handler
	// needs none.
	g.RegisterService(s.talkDesc(), nil)
	reflection.Register(g)
	return g
}
