package mockserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"google.golang.org/protobuf/proto"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"

	"github.com/goccy/go-yaml"
)

// Mapping ties one mock endpoint to the plan steps whose requests it
// served, so a run's report can be checked against the server's truth.
type Mapping struct {
	Endpoint string `json:"endpoint" yaml:"endpoint"`
	// Steps are "<scenario>.<step>" names, as in summary.json's metric keys.
	Steps []string `json:"steps" yaml:"steps"`
	// PerOp is how many server requests one client op makes (a stream that
	// sends three frames is 3). Default 1.
	PerOp int `json:"perOp,omitempty" yaml:"perOp,omitempty"`
	// Latency false skips the latency comparison, for ops that are not one
	// server request (a stream of several frames).
	Latency *bool `json:"latency,omitempty" yaml:"latency,omitempty"`
}

// LoadMappings reads a YAML or JSON list of Mapping.
func LoadMappings(path string) ([]Mapping, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m []Mapping
	if err := yaml.UnmarshalWithOptions(raw, &m, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for i, x := range m {
		if x.Endpoint == "" || len(x.Steps) == 0 {
			return nil, fmt.Errorf("%s: entry %d needs endpoint and steps", path, i)
		}
	}
	return m, nil
}

// clientMetric is the part of a summary.json metric the check reads.
type clientMetric struct {
	Count  int64   `json:"count"`
	Errors int64   `json:"errors"`
	MeanMS float64 `json:"mean_ms"`
	P50MS  float64 `json:"p50_ms"`
	P90MS  float64 `json:"p90_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// ClientSummary is the subset of summary.json (summary/v1) used here.
type ClientSummary struct {
	Metrics map[string]clientMetric `json:"metrics"`
	// Histograms are the run's latency histograms by metric key, from the
	// evidence directory (LoadHistograms). With them an endpoint that
	// several steps call is compared on the merged histogram: the steps'
	// percentiles cannot be combined from the summary's figures.
	Histograms map[string]*hdr.Histogram `json:"-"`
}

// LoadHistograms reads, from the evidence directory beside summary.json,
// the latency histogram of every step that shares an endpoint with
// another. A step without one is left out; Compare then checks only that
// endpoint's mean, the one figure the summary lets it combine exactly.
func (s *ClientSummary) LoadHistograms(evidenceDir string, maps []Mapping) error {
	for _, m := range maps {
		if len(m.Steps) < 2 {
			continue
		}
		for _, step := range m.Steps {
			key := step + ".latency_nano"
			raw, err := os.ReadFile(filepath.Join(evidenceDir, "histograms", key+".pb"))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			var msg evidencev0.Histogram
			if err := proto.Unmarshal(raw, &msg); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			h, err := iev.Decompress(msg.GetHdrCompressed())
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			if s.Histograms == nil {
				s.Histograms = map[string]*hdr.Histogram{}
			}
			s.Histograms[key] = h
		}
	}
	return nil
}

// merged is the steps' combined latency histogram, or nil unless every
// step has one.
func (s ClientSummary) merged(steps []string) *hdr.Histogram {
	var out *hdr.Histogram
	for _, step := range steps {
		h := s.Histograms[step+".latency_nano"]
		if h == nil {
			return nil
		}
		if out == nil {
			out = hdr.Import(h.Export())
			continue
		}
		out.Merge(h)
	}
	return out
}

// ReadClientSummary reads a run's summary.json.
func ReadClientSummary(r io.Reader) (ClientSummary, error) {
	var s ClientSummary
	err := json.NewDecoder(r).Decode(&s)
	return s, err
}

// Tolerance bounds how far a client figure may sit from the server's.
type Tolerance struct {
	// OverheadMS is the most a client percentile may exceed the server's:
	// the network, the server's own HTTP or gRPC stack and the client.
	OverheadMS float64
	// TailOverheadMS, when set, replaces OverheadMS for p95 and p99, which
	// a few slow requests (a first connection, a pause on a busy machine)
	// move most.
	TailOverheadMS float64
	// UnderMS is how far a client percentile may fall below the server's:
	// the two histograms round each value to three significant digits.
	UnderMS float64
}

// DefaultTolerance suits a load generator and mock server on one machine
// or one Docker network.
var DefaultTolerance = Tolerance{OverheadMS: 5, UnderMS: 0.25}

// Row is one endpoint's comparison.
type Row struct {
	Endpoint    string
	Steps       []string
	ServerCount int64
	ClientCount int64 // client ops x PerOp
	ServerErrs  int64
	ClientErrs  int64
	Latency     bool
	// Server and client p50, p95, p99 and mean, in ms. With several steps
	// the client figures come from the steps' merged histogram; without
	// histograms only the mean (request-weighted) is exact, and only it is
	// checked (MeanOnly).
	Server, Client [4]float64
	MeanOnly       bool
	Problems       []string
}

// OK reports a row with no problems.
func (r Row) OK() bool { return len(r.Problems) == 0 }

// Compare checks each mapping: request and error counts must match, and
// each client latency figure must be within tol of the server's.
func Compare(sum ClientSummary, snap Snapshot, maps []Mapping, tol Tolerance) []Row {
	rows := make([]Row, 0, len(maps))
	for _, m := range maps {
		per := int64(max(m.PerOp, 1))
		row := Row{Endpoint: m.Endpoint, Steps: m.Steps, Latency: m.Latency == nil || *m.Latency}
		srv, ok := snap.Endpoints[m.Endpoint]
		if !ok {
			row.Problems = append(row.Problems, "the server recorded no requests")
		}
		row.ServerCount, row.ServerErrs = srv.Count, srv.Errors
		row.Server = [4]float64{srv.P50MS, srv.P95MS, srv.P99MS, srv.MeanMS}
		var weights float64
		for _, step := range m.Steps {
			c, ok := sum.Metrics[step+".latency_nano"]
			if !ok {
				row.Problems = append(row.Problems, "no client metric for "+step)
				continue
			}
			row.ClientCount += c.Count * per
			row.ClientErrs += c.Errors * per
			w := float64(c.Count)
			weights += w
			for i, v := range [4]float64{c.P50MS, c.P95MS, c.P99MS, c.MeanMS} {
				row.Client[i] += v * w
			}
		}
		if weights > 0 {
			for i := range row.Client {
				row.Client[i] /= weights
			}
		}
		if len(m.Steps) > 1 {
			if h := sum.merged(m.Steps); h != nil {
				ms := func(ns float64) float64 { return ns / 1e6 }
				row.Client = [4]float64{
					ms(float64(h.ValueAtQuantile(50))), ms(float64(h.ValueAtQuantile(95))),
					ms(float64(h.ValueAtQuantile(99))), ms(h.Mean()),
				}
			} else {
				row.MeanOnly = true
			}
		}
		if row.ClientCount != row.ServerCount {
			row.Problems = append(row.Problems, fmt.Sprintf("requests: client %d, server %d", row.ClientCount, row.ServerCount))
		}
		if m.PerOp <= 1 && row.ClientErrs != row.ServerErrs {
			row.Problems = append(row.Problems, fmt.Sprintf("errors: client %d, server %d", row.ClientErrs, row.ServerErrs))
		}
		if row.Latency && weights > 0 && ok {
			for i, name := range []string{"p50", "p95", "p99", "mean"} {
				if row.MeanOnly && name != "mean" {
					continue
				}
				d := row.Client[i] - row.Server[i]
				over := tol.OverheadMS
				if tol.TailOverheadMS > 0 && (name == "p95" || name == "p99") {
					over = tol.TailOverheadMS
				}
				if d > over || d < -tol.UnderMS {
					row.Problems = append(row.Problems, fmt.Sprintf("%s: client %.2f ms, server %.2f ms (%+.2f ms)", name, row.Client[i], row.Server[i], d))
				}
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// WriteRows prints the comparison as a table and returns the problem count.
func WriteRows(w io.Writer, rows []Row) int {
	fmt.Fprintf(w, "%-16s %9s %9s %7s  %-26s %-26s %s\n", "endpoint", "server n", "client n", "errors", "server p50/p95/p99 ms", "client p50/p95/p99 ms", "p95 gap")
	bad := 0
	for _, r := range rows {
		mark := "ok"
		if !r.OK() {
			mark = "MISMATCH"
			bad += len(r.Problems)
		}
		lat := func(v [4]float64) string { return fmt.Sprintf("%.2f / %.2f / %.2f", v[0], v[1], v[2]) }
		gap := "-"
		cl := "(not one request per op)"
		if r.Latency && r.MeanOnly {
			cl = fmt.Sprintf("mean %.2f (no histograms)", r.Client[3])
		} else if r.Latency {
			gap = fmt.Sprintf("%+.2f ms", r.Client[1]-r.Server[1])
			cl = lat(r.Client)
		}
		fmt.Fprintf(w, "%-16s %9d %9d %3d/%-3d  %-26s %-26s %-10s %s\n", r.Endpoint, r.ServerCount, r.ClientCount, r.ServerErrs, r.ClientErrs, lat(r.Server), cl, gap, mark)
		for _, p := range r.Problems {
			fmt.Fprintf(w, "    %s\n", p)
		}
	}
	return bad
}

// FetchSnapshot reads a mock server's /mock/stats.
func FetchSnapshot(ctx context.Context, url string) (Snapshot, error) {
	var snap Snapshot
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return snap, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return snap, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return snap, fmt.Errorf("%s: HTTP %d", url, res.StatusCode)
	}
	return snap, json.NewDecoder(res.Body).Decode(&snap)
}
