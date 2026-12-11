package export

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ContentType is the Prometheus text exposition format version 0.0.4.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// WriteText renders families in the Prometheus text exposition format.
func WriteText(w io.Writer, fams []Family) error {
	bw := bufio.NewWriter(w)
	for _, f := range fams {
		fmt.Fprintf(bw, "# HELP %s %s\n# TYPE %s %s\n", f.Name, escapeHelp(f.Help), f.Name, f.Type)
		for _, s := range f.Samples {
			writeSample(bw, f.Name, s.Labels, nil, s.Value)
		}
		for _, h := range f.Hists {
			for i, b := range h.Bounds {
				writeSample(bw, f.Name+"_bucket", h.Labels, &Label{"le", formatFloat(b)}, float64(h.Cumulative[i]))
			}
			writeSample(bw, f.Name+"_bucket", h.Labels, &Label{"le", "+Inf"}, float64(h.Count))
			writeSample(bw, f.Name+"_sum", h.Labels, nil, h.Sum)
			writeSample(bw, f.Name+"_count", h.Labels, nil, float64(h.Count))
		}
	}
	return bw.Flush()
}

func writeSample(w *bufio.Writer, name string, labels []Label, extra *Label, v float64) {
	w.WriteString(name)
	if len(labels) > 0 || extra != nil {
		w.WriteByte('{')
		n := 0
		write := func(l Label) {
			if n > 0 {
				w.WriteByte(',')
			}
			n++
			w.WriteString(l.Name)
			w.WriteString(`="`)
			w.WriteString(escapeLabel(l.Value))
			w.WriteByte('"')
		}
		for _, l := range labels {
			write(l)
		}
		if extra != nil {
			write(*extra)
		}
		w.WriteByte('}')
	}
	w.WriteByte(' ')
	w.WriteString(formatFloat(v))
	w.WriteByte('\n')
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
var helpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`)

func escapeLabel(s string) string { return labelEscaper.Replace(s) }
func escapeHelp(s string) string  { return helpEscaper.Replace(s) }

// Handler serves the registry at any path in the text format.
func Handler(r *Registry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ContentType)
		_ = WriteText(w, r.Gather())
	})
}

// Server is the /metrics endpoint of one run.
type Server struct {
	addr   string
	srv    *http.Server
	once   sync.Once
	closed chan struct{}
}

// Serve listens on addr and serves GET /metrics from r until Close or
// CloseAfter. It returns once the listener is bound.
func Serve(addr string, r *Registry) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("metrics listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", Handler(r))
	s := &Server{
		addr:   lis.Addr().String(),
		srv:    &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		closed: make(chan struct{}),
	}
	go func() {
		if err := s.srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Close()
		}
	}()
	return s, nil
}

// Addr is the bound address.
func (s *Server) Addr() string { return s.addr }

// Done closes once the endpoint has stopped serving.
func (s *Server) Done() <-chan struct{} { return s.closed }

// Close stops serving now. It is safe to call more than once.
func (s *Server) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(ctx)
		close(s.closed)
	})
}

// CloseAfter keeps serving for linger (so a scraper gets the final values),
// then closes; ctx ending closes it early. It does not block.
func (s *Server) CloseAfter(ctx context.Context, linger time.Duration) {
	if s == nil {
		return
	}
	if linger <= 0 {
		s.Close()
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		t := time.NewTimer(linger)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		case <-s.closed:
		}
		s.Close()
	}()
}
