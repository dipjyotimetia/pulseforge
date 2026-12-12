package export

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

// DefaultRemoteWriteInterval is how often the remote writer pushes.
const DefaultRemoteWriteInterval = 5 * time.Second

// RemoteWriteConfig is a Prometheus remote-write (1.0) target.
type RemoteWriteConfig struct {
	URL      string
	Headers  map[string]string
	Interval time.Duration
	Timeout  time.Duration
	Client   *http.Client
	// OnError reports a failed push. Nil drops errors silently.
	OnError func(error)
}

// RemoteWriter periodically pushes a registry's families.
type RemoteWriter struct {
	cfg  RemoteWriteConfig
	reg  *Registry
	stop chan struct{}
	done chan struct{}
	once sync.Once
	// cancel aborts an in-flight periodic push; Stop calls it first so the
	// final push is not queued behind a periodic one.
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	pushes int
	fails  int
}

// ParseHeaders reads repeated K=V header flags.
func ParseHeaders(raw []string) (map[string]string, error) {
	out := map[string]string{}
	for _, kv := range raw {
		k, v, ok := strings.Cut(kv, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("remote-write header %q must look like Name=value", kv)
		}
		out[k] = v
	}
	return out, nil
}

// StartRemoteWrite begins pushing reg to cfg.URL every interval. Stop makes
// the final push.
func StartRemoteWrite(reg *Registry, cfg RemoteWriteConfig) *RemoteWriter {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultRemoteWriteInterval
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	w := &RemoteWriter{cfg: cfg, reg: reg, stop: make(chan struct{}), done: make(chan struct{})}
	w.ctx, w.cancel = context.WithCancel(context.Background())
	go w.loop()
	return w
}

func (w *RemoteWriter) loop() {
	defer close(w.done)
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(w.ctx, w.cfg.Timeout)
			w.push(ctx)
			cancel()
		}
	}
}

// Stop ends the periodic pushes and makes a final push with the run's last
// values, bounded by ctx and cfg.Timeout, whichever ends first. It is safe
// to call more than once.
//
// A periodic push still in flight is canceled (its samples are superseded
// by the final push's), so the final push gets the whole of ctx rather than
// what is left after a periodic push against a slow endpoint times out.
func (w *RemoteWriter) Stop(ctx context.Context) {
	if w == nil {
		return
	}
	w.once.Do(func() {
		w.cancel()
		close(w.stop)
		<-w.done // prompt: the loop's push, if any, was just canceled
		if ctx == nil {
			ctx = context.Background()
		}
		ctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
		defer cancel()
		w.push(ctx)
	})
}

// Stats reports pushes attempted and failed.
func (w *RemoteWriter) Stats() (pushes, fails int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pushes, w.fails
}

func (w *RemoteWriter) push(ctx context.Context) {
	err := PushOnce(ctx, w.cfg, w.reg.Gather(), time.Now())
	w.mu.Lock()
	w.pushes++
	if err != nil {
		w.fails++
	}
	w.mu.Unlock()
	if err != nil && w.cfg.OnError != nil {
		w.cfg.OnError(err)
	}
}

// PushOnce sends one snappy-compressed WriteRequest built from fams.
func PushOnce(ctx context.Context, cfg RemoteWriteConfig, fams []Family, at time.Time) error {
	body := snappy.Encode(nil, EncodeWriteRequest(fams, at))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("remote-write: %w", err)
	}
	for k, v := range cfg.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("User-Agent", "pulseforge")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	client := cfg.Client
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("remote-write: %w", err)
	}
	defer res.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("remote-write: %s: %s", res.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// Series is one remote-write time series: sorted labels including __name__.
type Series struct {
	Labels []Label
	Value  float64
}

// Flatten expands families into remote-write series: histograms become
// _bucket (with le), _sum and _count series, as Prometheus stores them.
func Flatten(fams []Family) []Series {
	var out []Series
	add := func(name string, labels []Label, extra *Label, v float64) {
		ls := make([]Label, 0, len(labels)+2)
		ls = append(ls, Label{"__name__", name})
		for _, l := range labels {
			// An empty value is the same as no label to Prometheus, and
			// remote-write 1.0 forbids sending one.
			if l.Value != "" {
				ls = append(ls, l)
			}
		}
		if extra != nil {
			ls = append(ls, *extra)
		}
		slices.SortFunc(ls, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
		out = append(out, Series{Labels: ls, Value: v})
	}
	for _, f := range fams {
		for _, s := range f.Samples {
			add(f.Name, s.Labels, nil, s.Value)
		}
		for _, h := range f.Hists {
			for i, b := range h.Bounds {
				add(f.Name+"_bucket", h.Labels, &Label{"le", formatFloat(b)}, float64(h.Cumulative[i]))
			}
			add(f.Name+"_bucket", h.Labels, &Label{"le", "+Inf"}, float64(h.Count))
			add(f.Name+"_sum", h.Labels, nil, h.Sum)
			add(f.Name+"_count", h.Labels, nil, float64(h.Count))
		}
	}
	return out
}

// EncodeWriteRequest hand-encodes prometheus.WriteRequest (remote-write 1.0):
//
//	WriteRequest { repeated TimeSeries timeseries = 1; }
//	TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
//	Label        { string name = 1; string value = 2; }
//	Sample       { double value = 1; int64 timestamp = 2; } // ms since epoch
func EncodeWriteRequest(fams []Family, at time.Time) []byte {
	ts := at.UnixMilli()
	var buf []byte
	for _, s := range Flatten(fams) {
		var series []byte
		for _, l := range s.Labels {
			var lb []byte
			lb = protowire.AppendTag(lb, 1, protowire.BytesType)
			lb = protowire.AppendString(lb, l.Name)
			lb = protowire.AppendTag(lb, 2, protowire.BytesType)
			lb = protowire.AppendString(lb, l.Value)
			series = protowire.AppendTag(series, 1, protowire.BytesType)
			series = protowire.AppendBytes(series, lb)
		}
		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
		sb = protowire.AppendFixed64(sb, math.Float64bits(s.Value))
		sb = protowire.AppendTag(sb, 2, protowire.VarintType)
		sb = protowire.AppendVarint(sb, uint64(ts))
		series = protowire.AppendTag(series, 2, protowire.BytesType)
		series = protowire.AppendBytes(series, sb)

		buf = protowire.AppendTag(buf, 1, protowire.BytesType)
		buf = protowire.AppendBytes(buf, series)
	}
	return buf
}
