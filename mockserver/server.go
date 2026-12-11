package mockserver

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Server runs every mocked protocol whose listen address is set.
type Server struct {
	cfg   Config
	beh   *behaviour
	stats *Stats

	// Bound addresses, set by Start (port 0 resolved).
	HTTPAddr     string
	GRPCAddr     string
	PubSubAddr   string
	TemporalAddr string

	pubsub   *pubsubState
	temporal *temporalState

	httpSrvs []*http.Server
	grpcSrv  *grpc.Server
	wg       sync.WaitGroup
	once     sync.Once
	// done is closed by Close, ending Start's watcher of its context.
	done chan struct{}
}

// New builds a server from a validated config.
func New(cfg Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Endpoints left out of a hand-built config behave as the defaults.
	def := DefaultConfig()
	eps := make(map[string]Endpoint, len(def.Endpoints))
	for k, v := range def.Endpoints {
		eps[k] = v
	}
	for k, v := range cfg.Endpoints {
		eps[k] = v
	}
	cfg.Endpoints = eps
	if cfg.QueueLimit == 0 {
		cfg.QueueLimit = def.QueueLimit
	}
	return &Server{
		cfg:      cfg,
		beh:      newBehaviour(cfg),
		stats:    newStats(),
		pubsub:   newPubSub(cfg.Subscriptions, cfg.QueueLimit),
		temporal: newTemporal(),
		done:     make(chan struct{}),
	}, nil
}

// Stats is the server-side record of every request.
func (s *Server) Stats() *Stats { return s.stats }

// Config is the effective configuration.
func (s *Server) Config() Config { return s.cfg }

// Start listens on every configured address and serves until Close or ctx
// ends.
func (s *Server) Start(ctx context.Context) error {
	type listener struct {
		addr *string
		h    http.Handler
	}
	// The data plane must keep up with the load generator: no per-request
	// logging, and idle keep-alive connections are kept two minutes.
	var lns []net.Listener
	fail := func(err error) error {
		for _, l := range lns {
			_ = l.Close()
		}
		return err
	}
	httpOnes := []listener{
		{&s.HTTPAddr, s.httpRoutes()},
		{&s.PubSubAddr, s.pubsubRoutes()},
		{&s.TemporalAddr, s.temporalRoutes()},
	}
	addrs := []string{s.cfg.Listen.HTTP, s.cfg.Listen.PubSub, s.cfg.Listen.Temporal}
	var serve []func()
	for i, l := range httpOnes {
		if addrs[i] == "" {
			continue
		}
		ln, err := net.Listen("tcp", addrs[i])
		if err != nil {
			return fail(err)
		}
		lns = append(lns, ln)
		*l.addr = ln.Addr().String()
		hs := &http.Server{Handler: l.h, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
		s.httpSrvs = append(s.httpSrvs, hs)
		serve = append(serve, func() { _ = hs.Serve(ln) })
	}
	if s.cfg.Listen.GRPC != "" {
		ln, err := net.Listen("tcp", s.cfg.Listen.GRPC)
		if err != nil {
			return fail(err)
		}
		lns = append(lns, ln)
		s.GRPCAddr = ln.Addr().String()
		s.grpcSrv = s.newGRPC()
		serve = append(serve, func() { _ = s.grpcSrv.Serve(ln) })
	}
	for _, f := range serve {
		s.wg.Go(f)
	}
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-s.done:
		}
	}()
	return nil
}

// Close stops every listener, giving requests in flight up to 5s.
func (s *Server) Close() error {
	s.once.Do(func() {
		close(s.done)
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, hs := range s.httpSrvs {
			_ = hs.Shutdown(shCtx)
		}
		if s.grpcSrv != nil {
			done := make(chan struct{})
			go func() { s.grpcSrv.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-shCtx.Done():
				s.grpcSrv.Stop()
			}
		}
	})
	s.wg.Wait()
	return nil
}

// work sleeps endpoint ep's drawn service time and reports whether the
// request is a scripted error. It returns early, as an error, when ctx
// ends.
func (s *Server) work(ctx context.Context, ep string) (failed bool, err error) {
	d, failed := s.beh.draw(ep)
	if d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-t.C:
		}
	}
	return failed, nil
}
