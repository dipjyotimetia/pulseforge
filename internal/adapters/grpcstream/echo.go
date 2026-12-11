package grpcstream

import (
	"io"

	"google.golang.org/grpc"
)

const defaultMethod = "/pulseforge.stream.v0.Echo/Talk"

// EchoServiceDesc is a hand-written bidi service. Talk echoes each client frame.
var EchoServiceDesc = grpc.ServiceDesc{
	ServiceName: "pulseforge.stream.v0.Echo",
	HandlerType: (*echoService)(nil),
	Streams: []grpc.StreamDesc{{
		StreamName:    "Talk",
		Handler:       echoTalk,
		ServerStreams: true,
		ClientStreams: true,
	}},
	Metadata: "pulseforge/stream/v0/echo.proto",
}

// echoService exists so RegisterService can type-check a non-nil implementation.
// EchoServiceDesc does not dispatch through it.
type echoService interface {
	Talk(grpc.ServerStream) error
}

func echoTalk(_ any, stream grpc.ServerStream) error {
	for {
		var req []byte
		err := stream.RecvMsg(&req)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.SendMsg(&req); err != nil {
			return err
		}
	}
}
