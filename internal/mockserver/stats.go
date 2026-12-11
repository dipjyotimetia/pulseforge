package mockserver

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"sync"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
)

// bucketBounds are the /metrics histogram bounds, in seconds: the load
// generator's request-duration buckets, so the two histograms estimate
// percentiles with the same resolution and a dashboard compares like with
// like.
var bucketBounds = export.DurationBuckets

// endpointStats is one endpoint's server-side record: every request's
// service time (handler entry to the response being handed to the
// transport), exact to three significant digits.
type endpointStats struct {
	hist     *hdr.Histogram
	count    int64
	errors   int64
	bytesIn  int64
	bytesOut int64
	sumNS    int64
	buckets  []int64 // cumulative counts per bucketBounds, +Inf is count
}

func newEndpointStats() *endpointStats {
	return &endpointStats{
		hist:    hdr.New(1_000, int64(time.Hour), 3),
		buckets: make([]int64, len(bucketBounds)),
	}
}

// Stats keeps per-endpoint server-side truth.
type Stats struct {
	mu      sync.Mutex
	started time.Time
	eps     map[string]*endpointStats
}

func newStats() *Stats {
	s := &Stats{}
	s.Reset()
	return s
}

// Reset forgets everything recorded.
func (s *Stats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = time.Now()
	s.eps = make(map[string]*endpointStats, len(EndpointNames))
	for _, n := range EndpointNames {
		s.eps[n] = newEndpointStats()
	}
}

// Record adds one handled request.
func (s *Stats) Record(ep string, service time.Duration, failed bool, in, out int) {
	ns := service.Nanoseconds()
	sec := service.Seconds()
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.eps[ep]
	if e == nil {
		e = newEndpointStats()
		s.eps[ep] = e
	}
	_ = e.hist.RecordValue(max(ns, 1_000))
	e.count++
	if failed {
		e.errors++
	}
	e.bytesIn += int64(in)
	e.bytesOut += int64(out)
	e.sumNS += ns
	for i, b := range bucketBounds {
		if sec <= b {
			e.buckets[i]++
		}
	}
}

// EndpointSnapshot is one endpoint's totals, in milliseconds.
type EndpointSnapshot struct {
	Count    int64   `json:"count"`
	Errors   int64   `json:"errors"`
	BytesIn  int64   `json:"bytes_in"`
	BytesOut int64   `json:"bytes_out"`
	RatePerS float64 `json:"rate_per_s"`
	MeanMS   float64 `json:"mean_ms"`
	P50MS    float64 `json:"p50_ms"`
	P90MS    float64 `json:"p90_ms"`
	P95MS    float64 `json:"p95_ms"`
	P99MS    float64 `json:"p99_ms"`
	MaxMS    float64 `json:"max_ms"`
}

// Snapshot is every endpoint that served at least one request.
type Snapshot struct {
	Since     time.Time                   `json:"since"`
	ElapsedS  float64                     `json:"elapsed_s"`
	Endpoints map[string]EndpointSnapshot `json:"endpoints"`
}

func ms(ns int64) float64 { return math.Round(float64(ns)/1e3) / 1e3 }

// Snapshot returns the current totals.
func (s *Stats) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	el := time.Since(s.started).Seconds()
	out := Snapshot{Since: s.started.UTC(), ElapsedS: math.Round(el*1000) / 1000, Endpoints: map[string]EndpointSnapshot{}}
	for name, e := range s.eps {
		if e.count == 0 {
			continue
		}
		out.Endpoints[name] = EndpointSnapshot{
			Count:    e.count,
			Errors:   e.errors,
			BytesIn:  e.bytesIn,
			BytesOut: e.bytesOut,
			RatePerS: math.Round(float64(e.count)/max(el, 1e-9)*100) / 100,
			MeanMS:   ms(e.sumNS / e.count),
			P50MS:    ms(e.hist.ValueAtQuantile(50)),
			P90MS:    ms(e.hist.ValueAtQuantile(90)),
			P95MS:    ms(e.hist.ValueAtQuantile(95)),
			P99MS:    ms(e.hist.ValueAtQuantile(99)),
			MaxMS:    ms(e.hist.Max()),
		}
	}
	return out
}

func fmtFloat(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

// WritePrometheus writes the server-side metrics in the Prometheus text
// format: requests by outcome, a service-time histogram and bytes, all
// labelled by endpoint and protocol.
func (s *Stats) WritePrometheus(w io.Writer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Fprintln(w, "# HELP pulseforge_mock_requests_total Requests the mock server handled, by endpoint and outcome.")
	fmt.Fprintln(w, "# TYPE pulseforge_mock_requests_total counter")
	for _, name := range EndpointNames {
		e := s.eps[name]
		fmt.Fprintf(w, "pulseforge_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"ok\"} %d\n", name, protocolOf(name), e.count-e.errors)
		fmt.Fprintf(w, "pulseforge_mock_requests_total{endpoint=%q,protocol=%q,outcome=\"error\"} %d\n", name, protocolOf(name), e.errors)
	}
	fmt.Fprintln(w, "# HELP pulseforge_mock_service_seconds Server-side service time: handler entry to the response handed to the transport.")
	fmt.Fprintln(w, "# TYPE pulseforge_mock_service_seconds histogram")
	for _, name := range EndpointNames {
		e := s.eps[name]
		p := protocolOf(name)
		for i, b := range bucketBounds {
			fmt.Fprintf(w, "pulseforge_mock_service_seconds_bucket{endpoint=%q,protocol=%q,le=%q} %d\n", name, p, fmtFloat(b), e.buckets[i])
		}
		fmt.Fprintf(w, "pulseforge_mock_service_seconds_bucket{endpoint=%q,protocol=%q,le=\"+Inf\"} %d\n", name, p, e.count)
		fmt.Fprintf(w, "pulseforge_mock_service_seconds_sum{endpoint=%q,protocol=%q} %s\n", name, p, fmtFloat(float64(e.sumNS)/1e9))
		fmt.Fprintf(w, "pulseforge_mock_service_seconds_count{endpoint=%q,protocol=%q} %d\n", name, p, e.count)
	}
	fmt.Fprintln(w, "# HELP pulseforge_mock_bytes_total Request (in) and response (out) payload bytes, by endpoint.")
	fmt.Fprintln(w, "# TYPE pulseforge_mock_bytes_total counter")
	for _, name := range EndpointNames {
		e := s.eps[name]
		fmt.Fprintf(w, "pulseforge_mock_bytes_total{endpoint=%q,protocol=%q,direction=\"in\"} %d\n", name, protocolOf(name), e.bytesIn)
		fmt.Fprintf(w, "pulseforge_mock_bytes_total{endpoint=%q,protocol=%q,direction=\"out\"} %d\n", name, protocolOf(name), e.bytesOut)
	}
}

func protocolOf(ep string) string {
	for i := 0; i < len(ep); i++ {
		if ep[i] == '.' {
			return ep[:i]
		}
	}
	return ep
}
