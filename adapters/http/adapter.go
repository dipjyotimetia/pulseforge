package httpadapter

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/dipjyotimetia/pulseforge/internal/netguard"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptrace"
	"net/textproto"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
)

const (
	contractVersion = "0.1.0"
	defaultMaxBody  = 1 << 20
	maxRedirects    = 5
	syntheticHeader = "X-PulseForge-Synthetic"
)

const payloadSchema = `{"type":"object","properties":{"url":{"type":"string"},"method":{"type":"string"},"headers":{"type":"object","additionalProperties":{"type":"string"}},"body":{"type":"string"}},"required":["url"]}`

// Adapter is an in-process HTTP client with a cookie jar per session.
type Adapter struct {
	mu       sync.Mutex
	sessions map[string]http.CookieJar

	pol atomic.Value // policy
	tr  atomic.Value // *http.Transport

	dnsMu sync.Mutex
	dns   map[string]dnsEntry

	clock port.Clock
}

// SetClock selects the monotonic clock used for phase timestamps.
// A nil clock keeps wall-clock nanoseconds.
func (a *Adapter) SetClock(c port.Clock) {
	a.mu.Lock()
	a.clock = c
	a.mu.Unlock()
}

func (a *Adapter) now() int64 {
	a.mu.Lock()
	c := a.clock
	a.mu.Unlock()
	if c != nil {
		return c.Mono()
	}
	return time.Now().UnixNano()
}

type dnsEntry struct {
	ips []net.IP
	exp time.Time
}

type policy struct {
	allow       map[string]struct{}
	lab         bool
	synthetic   bool
	idempotency string
	maxBody     int64
	// timeout bounds a request whose op carries no deadline of its own.
	timeout time.Duration
}

// defaultRequestTimeout bounds requests from steps that set no timeout, as
// k6 does, so a black-holed target cannot hold a user until the hard end.
const defaultRequestTimeout = 60 * time.Second

func intConfig(config map[string]string, key string, def int) (int, error) {
	raw := strings.TrimSpace(config[key])
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s: invalid", key)
	}
	return n, nil
}

type requestPayload struct {
	URL          string            `json:"url"`
	Method       string            `json:"method"`
	Headers      map[string]string `json:"headers"`
	Body         string            `json:"body"`
	ExpectStatus []string          `json:"expect_status"`
}

// statusExpected reports whether code is an expected response status. With
// no expectation, any status below 400 is expected, as in k6 and JMeter.
// An entry is an exact code ("404") or a class ("2xx").
func statusExpected(code int, expect []string) bool {
	if len(expect) == 0 {
		return code > 0 && code < 400
	}
	c := strconv.Itoa(code)
	for _, e := range expect {
		if e == c || (len(e) == 3 && strings.HasSuffix(e, "xx") && len(c) == 3 && e[0] == c[0]) {
			return true
		}
	}
	return false
}

type captured struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

type policyError struct{ msg string }

func (e *policyError) Error() string { return e.msg }

// New returns an HTTP adapter. Prepare must run before Execute.
func New() *Adapter {
	a := &Adapter{sessions: make(map[string]http.CookieJar)}
	a.pol.Store(policy{
		allow:     map[string]struct{}{},
		synthetic: true,
		maxBody:   defaultMaxBody,
	})
	return a
}

// Descriptor publishes the http Call kinds and payload schema.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	names := []string{"get", "post", "put", "patch", "delete", "request"}
	kinds := make([]*adapterv0.OperationKind, 0, len(names))
	for _, name := range names {
		kinds = append(kinds, &adapterv0.OperationKind{
			Name:             name,
			InteractionShape: "Call",
			JsonSchema:       payloadSchema,
		})
	}
	return &adapterv0.AdapterDescriptor{
		Name:            "http",
		ContractVersion: contractVersion,
		SessionModel:    "session",
		Kinds:           kinds,
		Limits: map[string]string{
			"max_redirects": "5",
			"max_body":      strconv.Itoa(defaultMaxBody),
			"dns_ttl":       "5s",
		},
	}
}

// Prepare applies allow lists, lab mode, and transport limits.
// secrets are accepted for the adapter contract and are not logged or stored.
func (a *Adapter) Prepare(_ context.Context, secrets, config map[string]string) error {
	_ = secrets
	if config == nil {
		config = map[string]string{}
	}
	allow := map[string]struct{}{}
	for _, part := range strings.Split(config["allow_hosts"], ",") {
		host := normHost(part)
		if host != "" {
			allow[host] = struct{}{}
		}
	}
	maxBody := int64(defaultMaxBody)
	if raw := strings.TrimSpace(config["max_body"]); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			return fmt.Errorf("max_body: invalid")
		}
		maxBody = n
	}
	proxy := http.ProxyFromEnvironment
	if raw := strings.TrimSpace(config["proxy"]); raw != "" {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("proxy: invalid url")
		}
		proxy = http.ProxyURL(u)
	}
	http2 := flagTrue(config["http2"])
	pol := policy{
		allow:       allow,
		lab:         flagTrue(config["lab"]),
		synthetic:   !flagFalsePresent(config, "synthetic"),
		idempotency: config["idempotency_key"],
		maxBody:     maxBody,
		timeout:     defaultRequestTimeout,
	}
	if raw := strings.TrimSpace(config["default_timeout"]); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return fmt.Errorf("default_timeout: invalid")
		}
		pol.timeout = d
	}
	// No per-host connection cap by default: a load generator must open as
	// many connections as it has requests in flight, or the pool queue is
	// charged to the target's latency. Idle connections kept per host follow
	// the run's concurrency so they are reused rather than churned.
	maxConns, err := intConfig(config, "max_conns_per_host", 0)
	if err != nil {
		return err
	}
	maxIdle, err := intConfig(config, "max_idle_per_host", 256)
	if err != nil {
		return err
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if http2 {
		tlsCfg.NextProtos = []string{"h2", "http/1.1"}
	}
	tr := &http.Transport{
		Proxy:                 proxy,
		DialContext:           a.dialContext,
		MaxIdleConns:          0,
		MaxIdleConnsPerHost:   maxIdle,
		MaxConnsPerHost:       maxConns,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     http2,
		ExpectContinueTimeout: time.Second,
	}
	if old := a.transport(); old != nil {
		old.CloseIdleConnections()
	}
	a.pol.Store(pol)
	a.tr.Store(tr)
	return nil
}

// OpenSession creates the session cookie jar.
func (a *Adapter) OpenSession(_ context.Context, key string, _ map[string]string) error {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessions == nil {
		a.sessions = make(map[string]http.CookieJar)
	}
	a.sessions[key] = jar
	return nil
}

// CloseSession drops the session cookie jar.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, key)
	return nil
}

// Execute performs one HTTP call. Kind selects the method except for request.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := a.now()
	if err := ctx.Err(); err != nil {
		return a.finish(ctx, op, nil, err, nil, dispatched, nil), nil
	}
	var payload requestPayload
	if len(op.GetPayload()) > 0 {
		if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
			raw := strings.TrimSpace(string(op.GetPayload()))
			if strings.Contains(raw, "://") {
				payload.URL = raw
			} else {
				return a.finish(ctx, op, nil, &policyError{msg: "invalid payload"}, nil, dispatched, nil), nil
			}
		}
	}
	method, err := methodFor(op.GetKind(), payload.Method)
	if err != nil {
		return a.finish(ctx, op, nil, err, nil, dispatched, nil), nil
	}
	u, err := url.Parse(payload.URL)
	if err != nil || u.Scheme == "" {
		return a.finish(ctx, op, nil, &policyError{msg: "invalid url"}, nil, dispatched, nil), nil
	}
	pol := a.policy()
	if _, has := ctx.Deadline(); !has && pol.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, pol.timeout)
		defer cancel()
	}
	if strings.EqualFold(u.Scheme, "file") {
		if err := a.authorize(ctx, u); err != nil {
			return a.finish(ctx, op, nil, err, nil, dispatched, nil), nil
		}
		return a.readFile(ctx, op, u, pol, dispatched), nil
	}

	tr := a.transport()
	if tr == nil {
		return a.finish(ctx, op, nil, errors.New("adapter not prepared"), nil, dispatched, nil), nil
	}

	var body io.Reader
	if payload.Body != "" {
		body = bytes.NewReader([]byte(payload.Body))
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return a.finish(ctx, op, nil, err, nil, dispatched, nil), nil
	}
	for k, v := range payload.Headers {
		req.Header.Set(k, v)
	}
	if pol.synthetic {
		req.Header.Set(syntheticHeader, "1")
	}
	if pol.idempotency != "" {
		req.Header.Set("Idempotency-Key", pol.idempotency)
	}

	pt := &phaseTrace{now: a.now}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), pt.trace()))

	if err := a.authorize(req.Context(), req.URL); err != nil {
		return a.finish(ctx, op, nil, err, pt, dispatched, nil), nil
	}

	client := &http.Client{
		Transport:     tr,
		Jar:           a.jar(sessionKey),
		CheckRedirect: a.checkRedirect,
	}
	resp, err := client.Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return a.finish(ctx, op, nil, err, pt, dispatched, nil), nil
	}
	defer resp.Body.Close()

	buf, tooBig, rerr := readLimited(resp.Body, pol.maxBody)
	done := a.now()
	phases := pt.phases(done)
	capBody := capture(resp, buf)
	if rerr != nil {
		out := a.finish(ctx, op, nil, rerr, pt, dispatched, capBody)
		out.PhasesNano = phases
		out.CompletedMonoNano = done
		return out, nil
	}
	if tooBig {
		out := &adapterv0.Outcome{
			OpId:               op.GetOpId(),
			Status:             adapterv0.Status_ERROR,
			ErrorClass:         "body_limit",
			ErrorMessage:       "response exceeds max_body",
			CapturesJson:       capBody,
			PhasesNano:         phases,
			DispatchedMonoNano: dispatched,
			FirstByteMonoNano:  firstOr(pt, dispatched),
			CompletedMonoNano:  done,
		}
		return out, nil
	}
	out := &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             adapterv0.Status_OK,
		NativeCode:         int32(resp.StatusCode),
		CapturesJson:       capBody,
		PhasesNano:         phases,
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  firstOr(pt, dispatched),
		CompletedMonoNano:  done,
	}
	if !statusExpected(resp.StatusCode, payload.ExpectStatus) {
		out.Status = adapterv0.Status_ERROR
		out.ErrorClass = "http_status"
		out.ErrorMessage = "unexpected status " + resp.Status
	}
	return out, nil
}

// Shutdown closes idle connections.
func (a *Adapter) Shutdown(context.Context) error {
	if tr := a.transport(); tr != nil {
		tr.CloseIdleConnections()
	}
	return nil
}

func (a *Adapter) readFile(ctx context.Context, op *adapterv0.Operation, u *url.URL, pol policy, dispatched int64) *adapterv0.Outcome {
	path := u.Path
	if path == "" {
		return a.finish(ctx, op, nil, &policyError{msg: "file url has no path"}, nil, dispatched, nil)
	}
	f, err := os.Open(path)
	if err != nil {
		return a.finish(ctx, op, nil, err, nil, dispatched, nil)
	}
	defer f.Close()
	buf, tooBig, rerr := readLimited(f, pol.maxBody)
	done := a.now()
	body, _ := json.Marshal(captured{Status: 200, Headers: map[string]string{}, Body: string(buf)})
	if rerr != nil {
		return a.finish(ctx, op, nil, rerr, nil, dispatched, body)
	}
	if tooBig {
		return &adapterv0.Outcome{
			OpId:               op.GetOpId(),
			Status:             adapterv0.Status_ERROR,
			ErrorClass:         "body_limit",
			ErrorMessage:       "response exceeds max_body",
			CapturesJson:       body,
			PhasesNano:         emptyPhases(),
			DispatchedMonoNano: dispatched,
			CompletedMonoNano:  done,
		}
	}
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             adapterv0.Status_OK,
		CapturesJson:       body,
		PhasesNano:         emptyPhases(),
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  dispatched,
		CompletedMonoNano:  done,
	}
}

func (a *Adapter) finish(ctx context.Context, op *adapterv0.Operation, _ *http.Response, err error, pt *phaseTrace, dispatched int64, captures []byte) *adapterv0.Outcome {
	done := a.now()
	out := &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		DispatchedMonoNano: dispatched,
		CompletedMonoNano:  done,
		CapturesJson:       captures,
		PhasesNano:         emptyPhases(),
	}
	if pt != nil {
		out.PhasesNano = pt.phases(done)
		out.FirstByteMonoNano = firstOr(pt, dispatched)
	}
	if err == nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		} else {
			out.Status = adapterv0.Status_OK
			return out
		}
	}
	st, class, msg := classify(ctx, err)
	out.Status = st
	out.ErrorClass = class
	out.ErrorMessage = msg
	if out.CompletedMonoNano < out.DispatchedMonoNano {
		out.CompletedMonoNano = out.DispatchedMonoNano
	}
	return out
}

func (a *Adapter) checkRedirect(req *http.Request, via []*http.Request) error {
	// via includes the requests already issued. Allowing len(via) <= maxRedirects
	// follows at most that many redirects.
	if len(via) > maxRedirects {
		return fmt.Errorf("too many redirects")
	}
	return a.authorize(req.Context(), req.URL)
}

func (a *Adapter) authorize(ctx context.Context, u *url.URL) error {
	if u == nil {
		return &policyError{msg: "missing url"}
	}
	pol := a.policy()
	switch strings.ToLower(u.Scheme) {
	case "file":
		if pol.lab && pol.allows("file") {
			return nil
		}
		return &policyError{msg: "file url blocked"}
	case "http", "https":
	default:
		return &policyError{msg: "unsupported scheme"}
	}
	host := normHost(u.Hostname())
	if host == "" || !pol.allows(host) {
		return &policyError{msg: "host not allowlisted"}
	}
	ips, err := a.lookup(ctx, host)
	if err != nil {
		return err
	}
	for _, ip := range ips {
		if err := pol.vet(host, ip); err != nil {
			return err
		}
	}
	return nil
}

func (a *Adapter) jar(key string) http.CookieJar {
	if key == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	j := a.sessions[key]
	if j != nil {
		return j
	}
	j, err := cookiejar.New(nil)
	if err != nil {
		return nil
	}
	a.sessions[key] = j
	return j
}

func (a *Adapter) policy() policy {
	v := a.pol.Load()
	if v == nil {
		return policy{synthetic: true, maxBody: defaultMaxBody, allow: map[string]struct{}{}}
	}
	return v.(policy)
}

func (a *Adapter) transport() *http.Transport {
	v := a.tr.Load()
	if v == nil {
		return nil
	}
	return v.(*http.Transport)
}

func (p policy) allows(host string) bool {
	_, ok := p.allow[normHost(host)]
	return ok
}

func (p policy) vet(host string, ip net.IP) error {
	if ip == nil {
		return &policyError{msg: "missing address"}
	}
	if ip.IsLoopback() {
		return nil
	}
	if ip.IsUnspecified() || ip.IsMulticast() {
		return &policyError{msg: "blocked address " + ip.String()}
	}
	if ip.IsLinkLocalUnicast() || isMetadata(ip) {
		if p.lab && p.allows(host) {
			return nil
		}
		return &policyError{msg: "link-local address blocked"}
	}
	return nil
}

func isMetadata(ip net.IP) bool {
	return netguard.IsMetadata(ip)
}

func methodFor(kind, payloadMethod string) (string, error) {
	switch strings.ToLower(kind) {
	case "get":
		return http.MethodGet, nil
	case "post":
		return http.MethodPost, nil
	case "put":
		return http.MethodPut, nil
	case "patch":
		return http.MethodPatch, nil
	case "delete":
		return http.MethodDelete, nil
	case "request":
		m := strings.ToUpper(strings.TrimSpace(payloadMethod))
		if m == "" {
			m = http.MethodGet
		}
		return m, nil
	default:
		return "", &policyError{msg: "unknown kind " + kind}
	}
}

func flagTrue(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "t", "true", "y", "yes":
		return true
	default:
		return false
	}
}

func flagFalsePresent(config map[string]string, key string) bool {
	v, ok := config[key]
	if !ok {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "0", "f", "false", "n", "no":
		return true
	default:
		return false
	}
}

func normHost(h string) string {
	h = strings.TrimSpace(strings.ToLower(h))
	h = strings.TrimSuffix(h, ".")
	h = strings.Trim(h, "[]")
	if h == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(h); err == nil {
		return strings.Trim(strings.ToLower(host), "[]")
	}
	return h
}

func readLimited(r io.Reader, n int64) ([]byte, bool, error) {
	if n < 0 {
		n = 0
	}
	buf, err := io.ReadAll(io.LimitReader(r, n+1))
	if int64(len(buf)) > n {
		return buf[:n], true, nil
	}
	if err != nil {
		return buf, false, err
	}
	return buf, false, nil
}

func capture(resp *http.Response, body []byte) []byte {
	headers := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		headers[textproto.CanonicalMIMEHeaderKey(k)] = strings.Join(vals, ", ")
	}
	raw, err := json.Marshal(captured{Status: resp.StatusCode, Headers: headers, Body: string(body)})
	if err != nil {
		raw, _ = json.Marshal(captured{Status: resp.StatusCode, Headers: map[string]string{}, Body: string(body)})
	}
	return raw
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
	var pe *policyError
	if errors.As(err, &pe) {
		return adapterv0.Status_REJECTED, "rejected", pe.Error()
	}
	if isGeneratorFault(err) {
		return adapterv0.Status_GENERATOR_FAULT, "generator_fault", err.Error()
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adapterv0.Status_TIMEOUT, "timeout", err.Error()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return adapterv0.Status_CANCELLED, "cancelled", err.Error()
	}
	return adapterv0.Status_ERROR, "transport", err.Error()
}

func isGeneratorFault(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.EADDRNOTAVAIL) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "too many open files") || strings.Contains(msg, "cannot assign requested address")
}

func emptyPhases() map[string]int64 {
	return map[string]int64{
		"dns": 0, "connect": 0, "tls": 0, "pool_wait": 0, "ttfb": 0, "transfer": 0,
	}
}

func firstOr(pt *phaseTrace, fallback int64) int64 {
	if pt == nil {
		return fallback
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.first > 0 {
		return pt.first
	}
	return fallback
}

var _ port.Builtin = (*Adapter)(nil)
