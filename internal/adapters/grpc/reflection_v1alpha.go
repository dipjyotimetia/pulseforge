//lint:file-ignore SA1019 v1alpha reflection is deprecated, but some older servers expose nothing else; this file is the only place it is used.

package grpcadapter

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/descriptorpb"
)

// reflectV1alpha is the fallback for servers that only implement the
// pre-v1 reflection service; fetchReflection calls it only when v1 answers
// Unimplemented.
func reflectV1alpha(ctx context.Context, conn *grpc.ClientConn, service string) (*descriptorpb.FileDescriptorSet, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	st, err := reflectionv1alpha.NewServerReflectionClient(conn).ServerReflectionInfo(ctx, grpc.ForceCodec(protoCodec{}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = st.CloseSend() }()
	return collect(service, func(symbol, filename string) ([][]byte, error) {
		req := &reflectionv1alpha.ServerReflectionRequest{}
		if symbol != "" {
			req.MessageRequest = &reflectionv1alpha.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: symbol}
		} else {
			req.MessageRequest = &reflectionv1alpha.ServerReflectionRequest_FileByFilename{FileByFilename: filename}
		}
		if err := st.Send(req); err != nil {
			return nil, err
		}
		resp, err := st.Recv()
		if err != nil {
			return nil, err
		}
		if e := resp.GetErrorResponse(); e != nil {
			return nil, status.Error(codes.Code(e.GetErrorCode()), e.GetErrorMessage())
		}
		return resp.GetFileDescriptorResponse().GetFileDescriptorProto(), nil
	})
}
