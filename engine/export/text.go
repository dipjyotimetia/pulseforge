package export

import (
	"bufio"
	"context"
	"encoding/hex"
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

// OpenMetricsContentType is the OpenMetrics 1.0.0 text format, served when
// the scrape asks for it (see Handler).
const OpenMetricsContentType = "application/openmetrics-text; version=1.0.0; charset=utf-8"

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
	writeSeries(w, name, labels, extra, formatFloat(v))
	w.WriteByte('\n')
}

// writeSeries writes a sample's name, labels and value, without the line end.
func writeSeries(w *bufio.Writer, name string, labels []Label, extra *Label, value string) {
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
	w.WriteString(value)
}

// WriteOpenMetrics renders families in the OpenMetrics 1.0.0 text format:
// counter families are named without their _total suffix in the metadata,
// histogram buckets carry their exemplars, and the output ends in # EOF.
func WriteOpenMetrics(w io.Writer, fams []Family) error {
	bw := bufio.NewWriter(w)
	for _, f := range fams {
		name := f.Name
		sample := f.Name
		if f.Type == "counter" {
			name = strings.TrimSuffix(f.Name, "_total")
			sample = name + "_total"
		}
		fmt.Fprintf(bw, "# TYPE %s %s\n# HELP %s %s\n", name, f.Type, name, escapeOMHelp(f.Help))
		for _, s := range f.Samples {
			writeSeries(bw, sample, s.Labels, nil, formatFloat(s.Value))
			bw.WriteByte('\n')
		}
		for _, h := range f.Hists {
			for i := 0; i <= len(h.Bounds); i++ {
				le, count := "+Inf", h.Count
				if i < len(h.Bounds) {
					le, count = formatOMFloat(h.Bounds[i]), h.Cumulative[i]
				}
				writeSeries(bw, name+"_bucket", h.Labels, &Label{"le", le}, strconv.FormatUint(count, 10))
				if i < len(h.Exemplars) && h.Exemplars[i] != nil {
					writeExemplar(bw, h.Exemplars[i])
				}
				bw.WriteByte('\n')
			}
			writeSeries(bw, name+"_count", h.Labels, nil, strconv.FormatUint(h.Count, 10))
			bw.WriteByte('\n')
			writeSeries(bw, name+"_sum", h.Labels, nil, formatFloat(h.Sum))
			bw.WriteByte('\n')
		}
	}
	bw.WriteString("# EOF\n")
	return bw.Flush()
}

func writeExemplar(w *bufio.Writer, e *Exemplar) {
	var id [32]byte
	hex.Encode(id[:], e.TraceID[:])
	w.WriteString(` # {trace_id="`)
	w.Write(id[:])
	w.WriteString(`"} `)
	w.WriteString(formatFloat(e.Value))
	if !e.Time.IsZero() {
		w.WriteByte(' ')
		w.WriteString(strconv.FormatFloat(float64(e.Time.UnixNano())/1e9, 'f', 3, 64))
	}
}

// formatOMFloat formats a bucket bound as an OpenMetrics canonical float:
// integral values keep a ".0" (le="1.0").
func formatOMFloat(v float64) string {
	s := formatFloat(v)
	if !math.IsInf(v, 0) && !math.IsNaN(v) && !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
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
var omHelpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

func escapeLabel(s string) string  { return labelEscaper.Replace(s) }
func escapeHelp(s string) string   { return helpEscaper.Replace(s) }
func escapeOMHelp(s string) string { return omHelpEscaper.Replace(s) }

// Handler serves the registry at any path. The Prometheus text format is
// the default; a scrape whose Accept header prefers
// application/openmetrics-text gets OpenMetrics 1.0.0, which is the only
// format that carries the request-duration exemplars.
func Handler(r *Registry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Add("Vary", "Accept")
		if WantsOpenMetrics(req.Header.Get("Accept")) {
			w.Header().Set("Content-Type", OpenMetricsContentType)
			_ = WriteOpenMetrics(w, r.Gather())
			return
		}
		w.Header().Set("Content-Type", ContentType)
		_ = WriteText(w, r.Gather())
	})
}

// WantsOpenMetrics reports whether an Accept header asks for OpenMetrics
// at least as strongly (q value) as for the text format: text/plain, or
// */* standing in for it. An empty header gets the text format.
func WantsOpenMetrics(accept string) bool {
	om, text := -1.0, -1.0
	for part := range strings.SplitSeq(accept, ",") {
		params := strings.Split(part, ";")
		media := strings.ToLower(strings.TrimSpace(params[0]))
		q := 1.0
		for _, p := range params[1:] {
			k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
					q = f
				}
			}
		}
		switch media {
		case "application/openmetrics-text":
			om = max(om, q)
		case "text/plain", "text/*", "*/*":
			text = max(text, q)
		}
	}
	return om > 0 && om >= text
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
