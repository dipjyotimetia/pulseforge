package mockserver

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/goccy/go-yaml"
)

// Duration is a time.Duration written as text ("15ms", "1.5s") in config
// files.
type Duration time.Duration

// UnmarshalText parses a Go duration string.
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(strings.TrimSpace(string(b)))
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalText writes the duration as Go duration text.
func (d Duration) MarshalText() ([]byte, error) { return []byte(time.Duration(d).String()), nil }

// Latency is an endpoint's service-time distribution.
//
//	fixed:     every request takes fixed
//	uniform:   drawn evenly from [min, max]
//	lognormal: median and p99 set the shape (a long right tail, like real
//	           services); max caps the draw (default 20 x p99)
type Latency struct {
	Kind   string   `json:"kind" yaml:"kind"`
	Fixed  Duration `json:"fixed,omitempty" yaml:"fixed,omitempty"`
	Min    Duration `json:"min,omitempty" yaml:"min,omitempty"`
	Max    Duration `json:"max,omitempty" yaml:"max,omitempty"`
	Median Duration `json:"median,omitempty" yaml:"median,omitempty"`
	P99    Duration `json:"p99,omitempty" yaml:"p99,omitempty"`
}

// z99 is the standard normal quantile at 0.99.
const z99 = 2.3263478740408408

func (l Latency) validate() error {
	switch l.Kind {
	case "", "fixed":
		if l.Fixed < 0 {
			return fmt.Errorf("fixed must not be negative")
		}
	case "uniform":
		if l.Min < 0 || l.Max < l.Min {
			return fmt.Errorf("uniform needs 0 <= min <= max")
		}
	case "lognormal":
		if l.Median <= 0 || l.P99 < l.Median {
			return fmt.Errorf("lognormal needs 0 < median <= p99")
		}
		if l.Max != 0 && l.Max < l.P99 {
			return fmt.Errorf("lognormal max must be at least p99")
		}
	default:
		return fmt.Errorf("kind %q: want fixed, uniform or lognormal", l.Kind)
	}
	return nil
}

// sample draws one service time. u is uniform in [0,1) and n standard
// normal, so a seeded source gives a repeatable sequence.
func (l Latency) sample(u, n float64) time.Duration {
	switch l.Kind {
	case "uniform":
		return l.Min.d() + time.Duration(u*float64(l.Max-l.Min))
	case "lognormal":
		sigma := 0.0
		if l.P99 > l.Median {
			sigma = math.Log(float64(l.P99)/float64(l.Median)) / z99
		}
		v := float64(l.Median) * math.Exp(sigma*n)
		ceiling := float64(l.Max)
		if ceiling == 0 {
			ceiling = 20 * float64(l.P99)
		}
		return time.Duration(math.Min(v, ceiling))
	default:
		return l.Fixed.d()
	}
}

// Quantile is the distribution's q quantile (0 < q < 1), before the
// server's own overhead: what a report of this endpoint should come close
// to.
func (l Latency) Quantile(q float64) time.Duration {
	switch l.Kind {
	case "uniform":
		return l.Min.d() + time.Duration(q*float64(l.Max-l.Min))
	case "lognormal":
		sigma := 0.0
		if l.P99 > l.Median {
			sigma = math.Log(float64(l.P99)/float64(l.Median)) / z99
		}
		return time.Duration(float64(l.Median) * math.Exp(sigma*normQuantile(q)))
	default:
		return l.Fixed.d()
	}
}

func (d Duration) d() time.Duration { return time.Duration(d) }

// normQuantile is the standard normal inverse CDF (Acklam's approximation,
// relative error under 1.2e-9).
func normQuantile(p float64) float64 {
	a := [...]float64{-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02, 1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00}
	b := [...]float64{-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02, 6.680131188771972e+01, -1.328068155288572e+01}
	c := [...]float64{-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00, -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00}
	d := [...]float64{7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00, 3.754408661907416e+00}
	const lo = 0.02425
	switch {
	case p <= 0:
		return math.Inf(-1)
	case p >= 1:
		return math.Inf(1)
	case p < lo:
		q := math.Sqrt(-2 * math.Log(p))
		return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
	case p > 1-lo:
		q := math.Sqrt(-2 * math.Log(1-p))
		return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
	}
	q := p - 0.5
	r := q * q
	return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r + a[5]) * q / (((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r + 1)
}

// Endpoint is how one mocked operation behaves.
type Endpoint struct {
	Latency Latency `json:"latency" yaml:"latency"`
	// ErrorRate is the fraction of requests answered with an error
	// (ErrorStatus for HTTP; UNAVAILABLE for gRPC; an error frame for
	// WebSocket; a 503 for the Pub/Sub and Temporal APIs).
	ErrorRate float64 `json:"errorRate,omitempty" yaml:"errorRate,omitempty"`
	// ErrorStatus is the HTTP status of a scripted error (default 503).
	ErrorStatus int `json:"errorStatus,omitempty" yaml:"errorStatus,omitempty"`
}

// Listen holds the listen address of each protocol. An empty address
// turns that protocol off. Port 0 picks a free port.
type Listen struct {
	// HTTP serves the shop API, WebSocket chat, /metrics and /mock/*.
	HTTP     string `json:"http" yaml:"http"`
	GRPC     string `json:"grpc" yaml:"grpc"`
	PubSub   string `json:"pubsub" yaml:"pubsub"`
	Temporal string `json:"temporal" yaml:"temporal"`
}

// Config is the whole mock server's behaviour.
type Config struct {
	// Seed makes latency and error draws repeatable; 0 seeds from the clock.
	Seed   uint64 `json:"seed" yaml:"seed"`
	Listen Listen `json:"listen" yaml:"listen"`
	// Endpoints is keyed by endpoint name (see EndpointNames). Endpoints
	// left out keep their defaults.
	Endpoints map[string]Endpoint `json:"endpoints" yaml:"endpoints"`
	// Subscriptions binds Pub/Sub subscription IDs to topic IDs. A publish
	// to a topic delivers to every subscription bound to it.
	Subscriptions map[string]string `json:"subscriptions" yaml:"subscriptions"`
	// QueueLimit bounds each Pub/Sub subscription's backlog; the oldest
	// message is dropped past it (default 100000).
	QueueLimit int `json:"queueLimit,omitempty" yaml:"queueLimit,omitempty"`
}

// Endpoint names. Stats, /metrics and the config file use these.
const (
	EPLogin          = "http.login"
	EPProducts       = "http.products"
	EPProduct        = "http.product"
	EPCart           = "http.cart"
	EPCheckout       = "http.checkout"
	EPWSConnect      = "ws.connect"
	EPWSMessage      = "ws.message"
	EPGRPCEcho       = "grpc.echo"
	EPGRPCTalk       = "grpc.talk"
	EPPubSubPublish  = "pubsub.publish"
	EPPubSubPull     = "pubsub.pull"
	EPTemporalStart  = "temporal.start"
	EPTemporalSignal = "temporal.signal"
	EPTemporalQuery  = "temporal.query"
)

// EndpointNames lists every endpoint the server mocks.
var EndpointNames = []string{
	EPLogin, EPProducts, EPProduct, EPCart, EPCheckout,
	EPWSConnect, EPWSMessage,
	EPGRPCEcho, EPGRPCTalk,
	EPPubSubPublish, EPPubSubPull,
	EPTemporalStart, EPTemporalSignal, EPTemporalQuery,
}

func lognormal(median, p99 time.Duration) Latency {
	return Latency{Kind: "lognormal", Median: Duration(median), P99: Duration(p99)}
}

// DefaultConfig is a small shop backend: fast reads, slower writes, a
// checkout that fails 1% of the time, and quick message brokers.
func DefaultConfig() Config {
	ms := time.Millisecond
	return Config{
		Seed: 1,
		Listen: Listen{
			HTTP:     ":8080",
			GRPC:     ":50051",
			PubSub:   ":8085",
			Temporal: ":7243",
		},
		Endpoints: map[string]Endpoint{
			EPLogin:          {Latency: lognormal(25*ms, 80*ms)},
			EPProducts:       {Latency: lognormal(12*ms, 45*ms)},
			EPProduct:        {Latency: lognormal(6*ms, 25*ms)},
			EPCart:           {Latency: lognormal(18*ms, 60*ms)},
			EPCheckout:       {Latency: lognormal(60*ms, 220*ms), ErrorRate: 0.01, ErrorStatus: 503},
			EPWSConnect:      {Latency: Latency{Kind: "fixed", Fixed: Duration(2 * ms)}},
			EPWSMessage:      {Latency: Latency{Kind: "uniform", Min: Duration(3 * ms), Max: Duration(9 * ms)}},
			EPGRPCEcho:       {Latency: lognormal(4*ms, 15*ms)},
			EPGRPCTalk:       {Latency: Latency{Kind: "uniform", Min: Duration(1 * ms), Max: Duration(5 * ms)}},
			EPPubSubPublish:  {Latency: lognormal(3*ms, 12*ms)},
			EPPubSubPull:     {Latency: lognormal(4*ms, 15*ms)},
			EPTemporalStart:  {Latency: lognormal(15*ms, 50*ms)},
			EPTemporalSignal: {Latency: lognormal(8*ms, 30*ms)},
			EPTemporalQuery:  {Latency: lognormal(5*ms, 20*ms)},
		},
		Subscriptions: map[string]string{
			"orders-audit": "orders",
			"payments-sub": "payments",
		},
		QueueLimit: 100_000,
	}
}

// LoadConfig reads a YAML or JSON file over DefaultConfig: fields and
// endpoints the file leaves out keep their defaults.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	if path == "" {
		return cfg, cfg.Validate()
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	var file Config
	if err := yaml.UnmarshalWithOptions(raw, &file, yaml.Strict()); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if file.Seed != 0 {
		cfg.Seed = file.Seed
	}
	if file.Listen != (Listen{}) {
		cfg.Listen = file.Listen
	}
	for k, v := range file.Endpoints {
		cfg.Endpoints[k] = v
	}
	if file.Subscriptions != nil {
		cfg.Subscriptions = file.Subscriptions
	}
	if file.QueueLimit != 0 {
		cfg.QueueLimit = file.QueueLimit
	}
	return cfg, cfg.Validate()
}

// Validate refuses unknown endpoints and impossible distributions.
func (c Config) Validate() error {
	names := make([]string, 0, len(c.Endpoints))
	for k := range c.Endpoints {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		if !slices.Contains(EndpointNames, k) {
			return fmt.Errorf("endpoint %q: unknown (known: %s)", k, strings.Join(EndpointNames, ", "))
		}
		e := c.Endpoints[k]
		if err := e.Latency.validate(); err != nil {
			return fmt.Errorf("endpoint %s latency: %w", k, err)
		}
		if e.ErrorRate < 0 || e.ErrorRate > 1 {
			return fmt.Errorf("endpoint %s: errorRate must be within 0..1", k)
		}
		if e.ErrorStatus != 0 && (e.ErrorStatus < 400 || e.ErrorStatus > 599) {
			return fmt.Errorf("endpoint %s: errorStatus must be 4xx or 5xx", k)
		}
	}
	if c.QueueLimit < 0 {
		return fmt.Errorf("queueLimit must not be negative")
	}
	return nil
}

// JSON is the config as indented JSON, for /mock/config.
func (c Config) JSON() []byte {
	b, _ := json.MarshalIndent(c, "", "  ")
	return b
}

// behaviour draws service times and scripted errors from one seeded
// source, shared by every protocol.
type behaviour struct {
	mu  sync.Mutex
	rng *rand.Rand
	eps map[string]Endpoint
}

func newBehaviour(c Config) *behaviour {
	seed := c.Seed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	return &behaviour{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), eps: c.Endpoints}
}

// draw returns endpoint ep's service time for one request and whether the
// request is a scripted error.
func (b *behaviour) draw(ep string) (time.Duration, bool) {
	e := b.eps[ep]
	b.mu.Lock()
	u, n, f := b.rng.Float64(), b.rng.NormFloat64(), b.rng.Float64()
	b.mu.Unlock()
	return e.Latency.sample(u, n), e.ErrorRate > 0 && f < e.ErrorRate
}

func (b *behaviour) errorStatus(ep string) int {
	if s := b.eps[ep].ErrorStatus; s != 0 {
		return s
	}
	return 503
}
