package grpcadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// schema is a set of files that describes some methods, with the types
// protojson needs to resolve Any fields.
type schema struct {
	files *protoregistry.Files
	types *dynamicpb.Types
}

func newSchema(set *descriptorpb.FileDescriptorSet) (*schema, error) {
	files, err := protodesc.NewFiles(set)
	if err != nil {
		return nil, err
	}
	return &schema{files: files, types: dynamicpb.NewTypes(files)}, nil
}

// loadProtosets reads FileDescriptorSet files (protoc --descriptor_set_out
// --include_imports, or buf build -o x.binpb) into one schema.
func loadProtosets(paths []string) (*schema, error) {
	merged := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("protoset: %w", err)
		}
		var set descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(raw, &set); err != nil {
			return nil, fmt.Errorf("protoset %s: %w", p, err)
		}
		for _, f := range set.GetFile() {
			if !seen[f.GetName()] {
				seen[f.GetName()] = true
				merged.File = append(merged.File, f)
			}
		}
	}
	s, err := newSchema(merged)
	if err != nil {
		return nil, fmt.Errorf("protoset: %w", err)
	}
	return s, nil
}

// method finds the descriptor for a full method name "/pkg.Svc/Method".
func (s *schema) method(fullMethod string) (protoreflect.MethodDescriptor, error) {
	svc, m, err := splitMethod(fullMethod)
	if err != nil {
		return nil, err
	}
	d, err := s.files.FindDescriptorByName(protoreflect.FullName(svc))
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", svc, err)
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("%s is not a service", svc)
	}
	md := sd.Methods().ByName(protoreflect.Name(m))
	if md == nil {
		return nil, fmt.Errorf("service %s has no method %s", svc, m)
	}
	return md, nil
}

func splitMethod(fullMethod string) (string, string, error) {
	s := strings.TrimPrefix(fullMethod, "/")
	i := strings.LastIndex(s, "/")
	if i <= 0 || i == len(s)-1 {
		return "", "", fmt.Errorf("method %q: want /package.Service/Method", fullMethod)
	}
	return s[:i], s[i+1:], nil
}

// encodeJSON turns a JSON request into the method's input message bytes.
func (s *schema) encodeJSON(md protoreflect.MethodDescriptor, raw []byte) ([]byte, error) {
	msg := dynamicpb.NewMessage(md.Input())
	if err := (protojson.UnmarshalOptions{Resolver: s.types}).Unmarshal(raw, msg); err != nil {
		return nil, fmt.Errorf("json request for %s: %w", md.Input().FullName(), err)
	}
	return proto.Marshal(msg)
}

// decodeJSON turns response bytes into JSON, or nil when they do not parse.
func (s *schema) decodeJSON(md protoreflect.MethodDescriptor, raw []byte) json.RawMessage {
	msg := dynamicpb.NewMessage(md.Output())
	if err := proto.Unmarshal(raw, msg); err != nil {
		return nil
	}
	out, err := (protojson.MarshalOptions{Resolver: s.types, UseProtoNames: true}).Marshal(msg)
	if err != nil {
		return nil
	}
	return out
}

// reflectionCache holds schemas fetched by server reflection, per target
// and service, so each is fetched once per run.
type reflectionCache struct {
	mu      sync.Mutex
	entries map[string]*reflectEntry
}

type reflectEntry struct {
	done chan struct{}
	s    *schema
	err  error
}

func (c *reflectionCache) get(ctx context.Context, key string, conn *grpc.ClientConn, service string) (*schema, error) {
	c.mu.Lock()
	if c.entries == nil {
		c.entries = map[string]*reflectEntry{}
	}
	e := c.entries[key]
	if e == nil {
		e = &reflectEntry{done: make(chan struct{})}
		c.entries[key] = e
		c.mu.Unlock()
		e.s, e.err = fetchReflection(ctx, conn, service)
		close(e.done)
		if e.err != nil {
			// A failed lookup (a timeout, a server still starting) is
			// retried by the next op rather than cached for the run.
			c.mu.Lock()
			delete(c.entries, key)
			c.mu.Unlock()
		}
		return e.s, e.err
	}
	c.mu.Unlock()
	select {
	case <-e.done:
		return e.s, e.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// fetchReflection asks the server for the file that defines service and
// every file it imports, over reflection v1 and then v1alpha.
func fetchReflection(ctx context.Context, conn *grpc.ClientConn, service string) (*schema, error) {
	set, err := reflectV1(ctx, conn, service)
	if status.Code(err) == codes.Unimplemented {
		set, err = reflectV1alpha(ctx, conn, service)
	}
	if err != nil {
		return nil, fmt.Errorf("server reflection: %w", err)
	}
	return newSchema(set)
}

// fileFetcher asks for one symbol or file name and returns serialized
// FileDescriptorProtos.
type fileFetcher func(symbol, filename string) ([][]byte, error)

func collect(service string, fetch fileFetcher) (*descriptorpb.FileDescriptorSet, error) {
	have := map[string]*descriptorpb.FileDescriptorProto{}
	var order []string
	add := func(raws [][]byte) error {
		for _, raw := range raws {
			fd := &descriptorpb.FileDescriptorProto{}
			if err := proto.Unmarshal(raw, fd); err != nil {
				return err
			}
			if _, ok := have[fd.GetName()]; !ok {
				have[fd.GetName()] = fd
				order = append(order, fd.GetName())
			}
		}
		return nil
	}
	raws, err := fetch(service, "")
	if err != nil {
		return nil, err
	}
	if err := add(raws); err != nil {
		return nil, err
	}
	// Servers may send only the requested file; fetch missing imports.
	for i := 0; i < len(order); i++ {
		for _, dep := range have[order[i]].GetDependency() {
			if _, ok := have[dep]; ok {
				continue
			}
			if _, err := protoregistry.GlobalFiles.FindFileByPath(dep); err == nil {
				// Well-known types are linked in; use those.
				fd := protodesc.ToFileDescriptorProto(mustFile(dep))
				have[dep] = fd
				order = append(order, dep)
				continue
			}
			raws, err := fetch("", dep)
			if err != nil {
				return nil, err
			}
			if err := add(raws); err != nil {
				return nil, err
			}
			if _, ok := have[dep]; !ok {
				return nil, fmt.Errorf("server did not send %s", dep)
			}
		}
	}
	set := &descriptorpb.FileDescriptorSet{}
	for _, name := range order {
		set.File = append(set.File, have[name])
	}
	return set, nil
}

func mustFile(path string) protoreflect.FileDescriptor {
	fd, _ := protoregistry.GlobalFiles.FindFileByPath(path)
	return fd
}

func reflectV1(ctx context.Context, conn *grpc.ClientConn, service string) (*descriptorpb.FileDescriptorSet, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	st, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx, grpc.ForceCodec(protoCodec{}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = st.CloseSend() }()
	return collect(service, func(symbol, filename string) ([][]byte, error) {
		req := &reflectionv1.ServerReflectionRequest{}
		if symbol != "" {
			req.MessageRequest = &reflectionv1.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: symbol}
		} else {
			req.MessageRequest = &reflectionv1.ServerReflectionRequest_FileByFilename{FileByFilename: filename}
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

// protoCodec is the standard proto codec. The adapter's connections default
// to nothing (calls force rawCodec), so reflection names its codec.
type protoCodec struct{}

func (protoCodec) Name() string { return "proto" }

func (protoCodec) Marshal(v any) ([]byte, error) {
	m, ok := v.(proto.Message)
	if !ok {
		return nil, errors.New("grpcadapter: not a proto message")
	}
	return proto.Marshal(m)
}

func (protoCodec) Unmarshal(data []byte, v any) error {
	m, ok := v.(proto.Message)
	if !ok {
		return errors.New("grpcadapter: not a proto message")
	}
	return proto.Unmarshal(data, m)
}
