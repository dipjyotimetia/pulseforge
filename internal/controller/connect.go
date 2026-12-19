package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/contracts/worker/v0/workerv0connect"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// connectService serves WorkerControl through ConnectRPC. Connect handlers
// speak the Connect, gRPC and gRPC-Web protocols on one port, so grpc-go
// workers, Connect clients and browsers all reach the same Manager. The
// Manager's methods stay written against grpc-go types; this adapter moves
// request headers into incoming gRPC metadata and gRPC status errors into
// Connect errors (the codes are the same numbers).
type connectService struct {
	workerv0connect.UnimplementedWorkerControlHandler
	m *Manager
}

func (m *Manager) mountConnect(mux *http.ServeMux) {
	limit := m.maxUp
	if limit <= 0 {
		limit = DefaultMaxUploadBytes
	}
	srv := connect.NewServer()
	workerv0connect.RegisterWorkerControlHandler(srv, &connectService{m: m})
	inner := http.NewServeMux()
	connecthttp.Mount(inner, srv, connecthttp.WithReadMaxBytes(limit+uploadEnvelopeBytes))
	mux.Handle("/typhon.worker.v0.WorkerControl/", m.guardBodies(inner, limit))
}

// uploadEnvelopeBytes is the room the transport read limit leaves above
// max_upload_bytes for the rest of an UploadEvidence request (run id,
// worker id, fencing token, framing). UploadEvidence holds the bundle
// itself to max_upload_bytes exactly.
const uploadEnvelopeBytes = 64 << 10

// smallRequestBytes bounds a unary request other than UploadEvidence.
// Register and Watch requests are a few hundred bytes.
const smallRequestBytes = 1 << 20

// guardBodies keeps an unauthenticated client from making the controller
// buffer a large request. Connect reads a unary body before the handler
// can check the token, so UploadEvidence, the only large request, is
// authenticated here from its headers first, and the other unary calls are
// held to smallRequestBytes. Session checks its token before it reads a
// frame, and each frame is still held to the Connect read limit.
func (m *Manager) guardBodies(next http.Handler, limit int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workerv0connect.WorkerControlUploadEvidenceProcedure, workerv0connect.WorkerControlUploadEvidenceStreamProcedure:
			if !m.headerAuthorized(r.Context(), r.Header, ActionUpload) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"code":"unauthenticated","message":"bad token"}`)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, int64(limit)+(1<<20))
			// Connect buffers the whole bundle before the handler runs, so
			// a fleet uploading at the hard end would hold every bundle in
			// memory at once. Admit a few at a time; the rest wait here,
			// before their bodies are read.
			if m.uploads != nil {
				select {
				case m.uploads <- struct{}{}:
					defer func() { <-m.uploads }()
				case <-r.Context().Done():
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, `{"code":"unavailable","message":"upload queue: client went away"}`)
					return
				}
			}
		case workerv0connect.WorkerControlSessionProcedure:
		default:
			r.Body = http.MaxBytesReader(w, r.Body, smallRequestBytes)
		}
		next.ServeHTTP(w, r)
	})
}

// headerAuthorized is authorizeCtx on raw HTTP headers.
func (m *Manager) headerAuthorized(ctx context.Context, h http.Header, action string) bool {
	md := metadata.MD{}
	for k, vs := range h {
		md[strings.ToLower(k)] = vs
	}
	_, err := m.authorizeCtx(metadata.NewIncomingContext(ctx, md), action)
	return err == nil
}

// incoming copies the Connect request headers into gRPC incoming metadata,
// lower-casing keys as gRPC does.
func incoming(ctx context.Context) context.Context {
	md := metadata.MD{}
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		for k, vs := range info.RequestHeader().All() {
			md[strings.ToLower(k)] = append(md[strings.ToLower(k)], vs...)
		}
	}
	return metadata.NewIncomingContext(ctx, md)
}

func toConnect(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*connect.Error](err); ok {
		return err
	}
	if s, ok := status.FromError(err); ok {
		return connect.NewError(connect.Code(s.Code()), s.Message())
	}
	if errors.Is(err, context.Canceled) {
		return connect.NewError(connect.CodeCanceled, err.Error())
	}
	return connect.NewError(connect.CodeUnknown, err.Error())
}

func (c *connectService) Register(ctx context.Context, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	res, err := c.m.Register(incoming(ctx), req)
	return res, toConnect(err)
}

func (c *connectService) UploadEvidence(ctx context.Context, req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	res, err := c.m.UploadEvidence(incoming(ctx), req)
	return res, toConnect(err)
}

func (c *connectService) UploadEvidenceStream(ctx context.Context, stream workerv0connect.WorkerControlUploadEvidenceStreamServerStream) (*workerv0.UploadEvidenceResponse, error) {
	res, err := c.m.uploadEvidenceStream(incoming(ctx), stream.Receive)
	return res, toConnect(err)
}

func (c *connectService) Session(ctx context.Context, stream workerv0connect.WorkerControlSessionServerStream) error {
	return toConnect(c.m.Session(&sessionStream{ctx: incoming(ctx), s: stream}))
}

func (c *connectService) Watch(ctx context.Context, req *workerv0.WatchRequest, stream workerv0connect.WorkerControlWatchServerStream) error {
	ctx = incoming(ctx)
	if _, err := c.m.authorizeCtx(ctx, ActionRead); err != nil {
		return toConnect(err)
	}
	if err := c.m.checkWatchRun(req.GetRunId()); err != nil {
		return toConnect(err)
	}
	return toConnect(c.m.watch(ctx, time.Duration(req.GetIntervalNano()), stream.Send))
}

// sessionStream presents a Connect bidi stream as the grpc-go server stream
// Manager.Session is written against. Only Context, Send and Recv are used.
type sessionStream struct {
	ctx context.Context
	s   workerv0connect.WorkerControlSessionServerStream
}

func (s *sessionStream) Context() context.Context              { return s.ctx }
func (s *sessionStream) Send(f *workerv0.SessionFrame) error   { return s.s.Send(f) }
func (s *sessionStream) Recv() (*workerv0.SessionFrame, error) { return s.s.Receive() }
func (s *sessionStream) SetHeader(metadata.MD) error           { return nil }
func (s *sessionStream) SendHeader(metadata.MD) error          { return s.s.SendHeaders() }
func (s *sessionStream) SetTrailer(metadata.MD)                {}
func (s *sessionStream) SendMsg(m any) error {
	f, ok := m.(*workerv0.SessionFrame)
	if !ok {
		return fmt.Errorf("controller: SendMsg wants *SessionFrame, got %T", m)
	}
	return s.s.Send(f)
}

func (s *sessionStream) RecvMsg(m any) error { return errors.New("controller: RecvMsg unsupported") }
