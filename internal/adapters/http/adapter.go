package httpadapter

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptrace"
	"net/textproto"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/netguard"
	"github.com/dipjyotimetia/typhon/internal/sysres"
	"github.com/dipjyotimetia/typhon/internal/tlsconf"
)

const (
	defaultMaxBody = 1 << 20
	// drainLimit bounds how much of a response past max_body is read and
	// thrown away to keep the connection reusable. A longer body closes
	// the connection instead.
	drainLimit      = 64 << 20
	maxRedirects    = 5
	syntheticHeader = "X-Typhon-Synthetic"
)

const payloadSchema = `{"type":"object","properties":{"url":{"type":"string"},"method":{"type":"string"},"headers":{"type":"object","additionalProperties":{"type":"string"}},"body":{"type":"string"}},"required":["url"]}`

// Adapter is an in-process HTTP client with a cookie jar per session.
type Adapter struct {
	// sessions maps a journey's session key to its cookie jar. A journey
	// writes its entry once and the runner deletes it when the journey
	// ends, so a sync.Map keeps requests off a shared lock.
	sessions sync.Map // string -> http.CookieJar

	pol atomic.Pointer[policy]
	tr  atomic.Pointer[transports]

	dns dnsCache

	// clock is read for every phase timestamp (several per request), so
	// it is an atomic, not a field under mu: an adapter-wide lock there
	// was the run's most contended mutex at a few thousand requests/s.
	clock atomic.Pointer[port.Clock]

	debug atomic.Pointer[debugHook] // --http-debug; see debug.go
}

// SetClock selects the monotonic clock used for phase timestamps.
// A nil clock keeps wall-clock nanoseconds.
func (a *Adapter) SetClock(c port.Clock) {
	if c == nil {
		a.clock.Store(nil)
		return
	}
	a.clock.Store(&c)
}

func (a *Adapter) now() int64 {
	if c := a.clock.Load(); c != nil {
		return (*c).Mono()
	}
	return time.Now().UnixNano()
}

type policy struct {
	allow     netguard.Allowlist
	lab       bool
	synthetic bool
	// idempotency, when set, gives every request without an
	// Idempotency-Key header a fresh random one.
	idempotency bool
	maxBody     int64
	// captureAlways builds capture JSON for every response; otherwise
	// only for ops that carry capture rules.
	captureAlways bool
	// timeout bounds a request whose op carries no deadline of its own.
	timeout time.Duration
	// local rotates connections over source addresses (localAddrs); nil
	// lets the kernel pick.
	local *localAddrs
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
	// Query holds parameters appended to the URL's query string, and Form
	// fields sent as an application/x-www-form-urlencoded body. Their
	// values are URL-encoded here, after substitution, so a slot value
	// holding "&", "=", "+" or a space stays one value.
	Query paramMap `json:"query"`
	Form  paramMap `json:"form"`
	// JSON is a structured body sent as application/json. The compiler
	// escapes substituted values inside its strings, so a slot holding a
	// quote cannot break the document, which a templated body can.
	JSON json.RawMessage `json:"json"`
	// Multipart is a multipart/form-data body: text fields and file parts
	// whose bytes the compiler embedded, base64-encoded.
	Multipart map[string]multipartField `json:"multipart"`
}

// multipartField is one multipart/form-data field: Text, or a file part
// with a filename, a content type and its bytes.
type multipartField struct {
	Text        string
	File        bool
	Filename    string
	ContentType string
	Data        []byte
}

// UnmarshalJSON reads "text" or {"filename":..,"content_type":..,"data":base64}.
func (f *multipartField) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &f.Text); err == nil {
		return nil
	}
	var part struct {
		Filename    string `json:"filename"`
		ContentType string `json:"content_type"`
		Data        []byte `json:"data"`
	}
	if err := json.Unmarshal(b, &part); err != nil {
		return fmt.Errorf("multipart field: want a string or a file part")
	}
	f.File, f.Filename, f.ContentType, f.Data = true, part.Filename, part.ContentType, part.Data
	return nil
}

// encodeMultipart writes fields as a multipart/form-data body, names
// sorted, and returns it with its Content-Type (which carries the
// boundary).
func encodeMultipart(fields map[string]multipartField) (string, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	names := make([]string, 0, len(fields))
	for k := range fields {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, name := range names {
		f := fields[name]
		if !f.File {
			if err := w.WriteField(name, f.Text); err != nil {
				return "", "", err
			}
			continue
		}
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": name, "filename": f.Filename}))
		h.Set("Content-Type", cmp.Or(f.ContentType, "application/octet-stream"))
		part, err := w.CreatePart(h)
		if err != nil {
			return "", "", err
		}
		if _, err := part.Write(f.Data); err != nil {
			return "", "", err
		}
	}
	if err := w.Close(); err != nil {
		return "", "", err
	}
	return buf.String(), w.FormDataContentType(), nil
}

// paramMap is a query or form mapping: each name takes one string or a
// list of strings (a repeated parameter).
type paramMap map[string][]string

// UnmarshalJSON reads {"name": "v"} and {"name": ["v1", "v2"]}.
func (p *paramMap) UnmarshalJSON(b []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	out := make(paramMap, len(raw))
	for k, v := range raw {
		var one string
		if err := json.Unmarshal(v, &one); err == nil {
			out[k] = []string{one}
			continue
		}
		var many []string
		if err := json.Unmarshal(v, &many); err != nil {
			return fmt.Errorf("parameter %q: want a string or a list of strings", k)
		}
		out[k] = many
	}
	*p = out
	return nil
}

// encode is p in URL query form, names sorted.
func (p paramMap) encode() string { return url.Values(p).Encode() }

// withQuery appends q to u's query string, keeping what the URL already
// had (and its order) in front.
func withQuery(u *url.URL, q paramMap) {
	if len(q) == 0 {
		return
	}
	enc := q.encode()
	if u.RawQuery == "" {
		u.RawQuery = enc
	} else {
		u.RawQuery += "&" + enc
	}
}

// buildBody turns a form or json field into the body, with a Content-Type
// unless the step set one. Only one of body, form and json may be set.
func (p *requestPayload) buildBody() error {
	hasJSON := len(p.JSON) > 0 && string(p.JSON) != "null"
	n := 0
	for _, set := range []bool{p.Body != "", len(p.Form) > 0, hasJSON, len(p.Multipart) > 0} {
		if set {
			n++
		}
	}
	if n > 1 {
		return &policyError{msg: "body, form, json and multipart are exclusive"}
	}
	ctype := ""
	switch {
	case len(p.Multipart) > 0:
		body, mtype, err := encodeMultipart(p.Multipart)
		if err != nil {
			return &policyError{msg: "multipart: " + err.Error()}
		}
		// The boundary is in the Content-Type, so it always comes from
		// here: a step's own Content-Type would not match the body.
		for k := range p.Headers {
			if strings.EqualFold(k, "Content-Type") {
				delete(p.Headers, k)
			}
		}
		p.Body, ctype = body, mtype
	case len(p.Form) > 0:
		p.Body, ctype = p.Form.encode(), "application/x-www-form-urlencoded"
	case hasJSON:
		p.Body, ctype = string(p.JSON), "application/json"
	default:
		return nil
	}
	if !hasHeaderFold(p.Headers, "Content-Type") {
		if p.Headers == nil {
			p.Headers = map[string]string{}
		}
		p.Headers["Content-Type"] = ctype
	}
	return nil
}

// hasHeaderFold reports whether h names header k in any case.
func hasHeaderFold(h map[string]string, k string) bool {
	for name := range h {
		if strings.EqualFold(name, k) {
			return true
		}
	}
	return false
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
	// BodyEncoding is "base64" when the body is not UTF-8 text and Body
	// holds it base64-encoded.
	BodyEncoding string `json:"body_encoding,omitempty"`
	// Truncated reports a body longer than max_body: Body holds its first
	// max_body bytes. It is a capture limit, not a failed request.
	Truncated bool `json:"truncated,omitempty"`
}

// policyError is an op the adapter refuses before sending it (REJECTED).
// err, when set, is the cause: netguard.ErrBlocked for a host or address
// the run may not reach.
type policyError struct {
	msg string
	err error
}

func (e *policyError) Error() string { return e.msg }
func (e *policyError) Unwrap() error { return e.err }

// New returns an HTTP adapter. Prepare must run before Execute.
func New() *Adapter {
	a := &Adapter{}
	a.pol.Store(&policy{
		allow:         netguard.Allowlist{},
		synthetic:     true,
		maxBody:       defaultMaxBody,
		captureAlways: true,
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
		ContractVersion: contracts.Version,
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
	allow := netguard.ParseAllowlist(config["allow_hosts"])
	maxBody := int64(defaultMaxBody)
	if raw := strings.TrimSpace(config["max_body"]); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			return errors.New("max_body: invalid")
		}
		maxBody = n
	}
	proxy := http.ProxyFromEnvironment
	if raw := strings.TrimSpace(config["proxy"]); raw != "" {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return errors.New("proxy: invalid url")
		}
		proxy = http.ProxyURL(u)
	}
	// HTTP/2 is negotiated over TLS unless the plan turns it off, as
	// browsers and k6 do; plain http:// stays HTTP/1.1.
	http2, err := tlsconf.Enabled(config, "http2", true)
	if err != nil {
		return err
	}
	tlsSet, err := tlsconf.Parse(config)
	if err != nil {
		return err
	}
	local, err := parseLocalAddrs(config["local_addrs"])
	if err != nil {
		return err
	}
	pol := policy{
		local:         local,
		allow:         allow,
		lab:           netguard.Lab(config),
		synthetic:     !flagFalsePresent(config, "synthetic"),
		idempotency:   strings.TrimSpace(config["idempotency_key"]) != "" && !flagFalsePresent(config, "idempotency_key"),
		maxBody:       maxBody,
		timeout:       defaultRequestTimeout,
		captureAlways: strings.TrimSpace(config["captures"]) != "on_rules",
	}
	if raw := strings.TrimSpace(config["default_timeout"]); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return errors.New("default_timeout: invalid")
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
	newTransport := func(host string) *http.Transport {
		return &http.Transport{
			Proxy:                 proxy,
			DialContext:           a.dialContext,
			MaxIdleConns:          0,
			MaxIdleConnsPerHost:   maxIdle,
			MaxConnsPerHost:       maxConns,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			TLSClientConfig:       tlsSet.For(host),
			ForceAttemptHTTP2:     http2,
			ExpectContinueTimeout: time.Second,
			// The adapter asks for gzip itself and inflates after the
			// byte counter, so bytes received are wire bytes, not the
			// decompressed size (see askGzip).
			DisableCompression: true,
		}
	}
	shards, err := intConfig(config, "transport_shards", runtime.GOMAXPROCS(0))
	if err != nil {
		return err
	}
	_, shardsSet := config["transport_shards"]
	if maxConns > 0 && !shardsSet {
		// max_conns_per_host caps each transport: keep one, so the cap is
		// the adapter's, as written.
		shards = 1
	}
	shards = max(shards, 1)
	perUser := false
	switch mode := strings.TrimSpace(config["connection_mode"]); mode {
	case "", "shared":
	case "per_user":
		perUser = true
	default:
		return fmt.Errorf("connection_mode: %q is not shared or per_user", mode)
	}
	trs := &transports{hosts: map[string][]*http.Transport{}, tls: tlsSet, mk: newTransport, perUser: perUser}
	for range shards {
		trs.shards = append(trs.shards, newTransport(""))
	}
	// Without an explicit transport_shards, requests start on one shard
	// and spread over more only as concurrency grows (see grow).
	trs.adaptive = !shardsSet
	trs.active.Store(int32(shards))
	if trs.adaptive {
		trs.active.Store(1)
	}
	if old := a.transport(); old != nil {
		old.CloseIdleConnections()
	}
	a.pol.Store(&pol)
	a.tr.Store(trs)
	return nil
}

// transports keeps the adapter's http.Transports: shards of them for the
// adapter-wide TLS settings, and shards per host that has its own
// tls.hosts.<host> block, and routes each request (and each redirect hop)
// by its host. A journey (or a closed-loop user, by its connection group)
// sticks to one shard, so its connections are reused, while the shards
// spread the transports' idle-pool locks and HTTP/2 connections: one
// shared transport was the run's most contended lock at 20,000 requests a
// second, and multiplexed 200 TLS users over two connections. With
// connectionMode perUser every group gets transports of its own instead.
//
// Each shard has its own idle pool, so a journey hashed to a shard whose
// pool is empty dials even when another shard holds idle connections. A
// fixed shard per CPU made a 20 requests/s run on a 64-core box dial for
// most journeys. So, unless the plan sets transportShards, requests use
// only the first active shards, starting at one, and active grows (never
// shrinks, so journeys keep finding their pool) by one shard per
// shardLoad requests in flight, up to one shard per CPU.
type transports struct {
	shards []*http.Transport
	// active is how many of shards requests are spread over; adaptive is
	// whether it grows with the requests in flight (inflight).
	active   atomic.Int32
	adaptive bool
	inflight atomic.Int64
	tls      *tlsconf.Set
	mk       func(host string) *http.Transport
	mu       sync.Mutex
	hosts    map[string][]*http.Transport
	// perUser gives each connection group its own transports.
	perUser bool
	users   sync.Map // group -> *userTransports
}

// userTransports are one connection group's own transports (perUser).
type userTransports struct {
	def   atomic.Pointer[http.Transport]
	mu    sync.Mutex
	hosts map[string]*http.Transport
}

// route is the transport choice of one request: a shard, or a group's
// own transports. It is the http.Client's RoundTripper, so redirects
// follow the same choice.
type route struct {
	t     *transports
	shard int
	user  *userTransports
}

// RoundTrip sends req on the route's transport for req's host.
func (r route) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.user == nil && r.t.adaptive {
		r.t.grow(r.t.inflight.Add(1))
		defer r.t.inflight.Add(-1)
	}
	return r.t.pick(req.URL.Hostname(), r).RoundTrip(req)
}

// shardLoad is how many requests in flight one shard carries before an
// adaptive transports opens another: well under the point where one
// transport's idle-pool lock was the contended one (thousands of
// requests in flight), and enough that a run of tens of concurrent
// journeys keeps all of them on one pool.
const shardLoad = 64

// grow raises active to fit inflight requests at shardLoad per shard.
func (t *transports) grow(inflight int64) {
	want := int32(min(int64(len(t.shards)), inflight/shardLoad+1))
	for {
		cur := t.active.Load()
		if want <= cur || t.active.CompareAndSwap(cur, want) {
			return
		}
	}
}

// route picks the transports for a request of group (a closed-loop
// user's connection group, else the journey's session key).
func (t *transports) route(group string) route {
	if group == "" {
		// No session: the first shard, so such requests still reuse
		// each other's connections.
		return route{t: t}
	}
	if t.perUser {
		v, ok := t.users.Load(group)
		if !ok {
			v, _ = t.users.LoadOrStore(group, &userTransports{})
		}
		return route{t: t, user: v.(*userTransports)}
	}
	return route{t: t, shard: int(fnv32(group) % uint32(max(t.active.Load(), 1)))}
}

func (t *transports) pick(host string, r route) *http.Transport {
	host = netguard.Host(host)
	override := t.tls.HostOverride(host)
	if u := r.user; u != nil {
		if !override {
			if tr := u.def.Load(); tr != nil {
				return tr
			}
			tr := t.mk("")
			if !u.def.CompareAndSwap(nil, tr) {
				return u.def.Load()
			}
			return tr
		}
		u.mu.Lock()
		defer u.mu.Unlock()
		if u.hosts == nil {
			u.hosts = map[string]*http.Transport{}
		}
		tr := u.hosts[host]
		if tr == nil {
			tr = t.mk(host)
			u.hosts[host] = tr
		}
		return tr
	}
	if !override {
		return t.shards[r.shard]
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	trs := t.hosts[host]
	if trs == nil {
		trs = make([]*http.Transport, len(t.shards))
		t.hosts[host] = trs
	}
	if trs[r.shard] == nil {
		trs[r.shard] = t.mk(host)
	}
	return trs[r.shard]
}

// closeGroup closes a perUser group's connections when its journey ends.
func (t *transports) closeGroup(group string) {
	if !t.perUser {
		return
	}
	if v, ok := t.users.LoadAndDelete(group); ok {
		v.(*userTransports).closeIdle()
	}
}

func (u *userTransports) closeIdle() {
	if tr := u.def.Load(); tr != nil {
		tr.CloseIdleConnections()
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, tr := range u.hosts {
		tr.CloseIdleConnections()
	}
}

// CloseIdleConnections closes idle connections on every transport.
func (t *transports) CloseIdleConnections() {
	for _, tr := range t.shards {
		tr.CloseIdleConnections()
	}
	t.mu.Lock()
	for _, trs := range t.hosts {
		for _, tr := range trs {
			if tr != nil {
				tr.CloseIdleConnections()
			}
		}
	}
	t.mu.Unlock()
	t.users.Range(func(_, v any) bool {
		v.(*userTransports).closeIdle()
		return true
	})
}

// fnv32 is the FNV-1a hash of s.
func fnv32(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// parseLocalAddrs reads local_addrs: comma-separated source IP addresses
// new connections are spread over.
func parseLocalAddrs(raw string) (*localAddrs, error) {
	var l localAddrs
	for s := range strings.SplitSeq(raw, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		ip := net.ParseIP(s)
		if ip == nil {
			return nil, fmt.Errorf("local_addrs: %q is not an IP address", s)
		}
		if ip.To4() != nil {
			l.v4 = append(l.v4, ip)
		} else {
			l.v6 = append(l.v6, ip)
		}
	}
	if len(l.v4)+len(l.v6) == 0 {
		return nil, nil
	}
	return &l, nil
}

// OpenSession needs no work: a session's cookie jar is made when its
// first response sets a cookie.
func (a *Adapter) OpenSession(context.Context, string, map[string]string) error {
	return nil
}

// CloseSession drops the session's cookie jar and, with connectionMode
// perUser, its own connections.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.sessions.Delete(key)
	if tr := a.transport(); tr != nil {
		tr.closeGroup(key)
	}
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
	withQuery(u, payload.Query)
	if err := payload.buildBody(); err != nil {
		return a.finish(ctx, op, nil, err, nil, dispatched, nil), nil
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
		if strings.EqualFold(k, "Host") {
			// net/http sends req.Host, not a Host header: an override
			// set as a header would be dropped silently.
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	if pol.synthetic {
		req.Header.Set(syntheticHeader, "1")
	}
	// The run's idempotency key for this call (the engine sets one per
	// op), unless the step set its own.
	if key := opmeta.IdempotencyKey(ctx); key != "" && req.Header.Get("Idempotency-Key") == "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if pol.idempotency && req.Header.Get("Idempotency-Key") == "" {
		// A templated key wins; otherwise each request gets its own, as a
		// shared key would make the target deduplicate every request.
		req.Header.Set("Idempotency-Key", newUUID())
	}

	injectTrace(req, op.GetTraceContext())
	askedGzip := askGzip(req)

	pt := httpobs.New(a.now)
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), pt.ClientTrace()))

	if err := a.authorize(req.Context(), req.URL); err != nil {
		return a.finish(ctx, op, nil, err, pt, dispatched, nil), nil
	}

	group := opmeta.ConnGroup(ctx)
	if group == "" {
		group = sessionKey
	}
	client := &http.Client{
		Transport:     tr.route(group),
		Jar:           a.jar(sessionKey),
		CheckRedirect: a.checkRedirect,
	}
	resp, err := client.Do(req)
	dbg := a.debugTake()
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		dbg.report(req, payload.Body, nil, nil, false, err)
		return a.finish(ctx, op, nil, err, pt, dispatched, nil), nil
	}
	defer resp.Body.Close()
	counted := countBody(resp)
	wire := resp
	if askedGzip {
		wire = inflateGzip(resp)
	}
	defer reportBytes(ctx, req, len(payload.Body), wire, counted)

	// The response is captured for the op's own capture rules, and, when
	// the plan has bind steps, for any op whose outcome a bind may read:
	// the run marks the others Unbound.
	wantCapture := len(op.GetCaptures()) > 0 || (pol.captureAlways && !opmeta.Unbound(ctx))
	keep := pol.maxBody
	if !wantCapture {
		keep = dbg.bodyLimit()
	}
	buf, tooBig, rerr := readLimited(resp.Body, keep)
	dbg.report(req, payload.Body, resp, buf, tooBig, rerr)
	if rerr == nil && tooBig {
		// Read the rest so the response is timed to its end and the
		// connection can be reused; past drainLimit, give up and let
		// Close drop the connection.
		_, rerr = io.Copy(io.Discard, io.LimitReader(resp.Body, max(drainLimit, pol.maxBody)))
		tooBig = wantCapture
	}
	done := a.now()
	phases := pt.Phases(done)
	var capBody []byte
	if wantCapture {
		capBody = capture(resp, buf, tooBig)
	}
	if rerr != nil {
		out := a.finish(ctx, op, nil, rerr, pt, dispatched, capBody)
		out.NativeCode = int32(resp.StatusCode)
		out.PhasesNano = phases
		out.CompletedMonoNano = done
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
	text, enc := bodyText(buf)
	body, _ := json.Marshal(captured{Status: 200, Headers: map[string]string{}, Body: text, BodyEncoding: enc, Truncated: tooBig})
	if rerr != nil {
		return a.finish(ctx, op, nil, rerr, nil, dispatched, body)
	}
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             adapterv0.Status_OK,
		CapturesJson:       body,
		PhasesNano:         httpobs.Empty(),
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  dispatched,
		CompletedMonoNano:  done,
	}
}

func (a *Adapter) finish(ctx context.Context, op *adapterv0.Operation, _ *http.Response, err error, pt *httpobs.Trace, dispatched int64, captures []byte) *adapterv0.Outcome {
	done := a.now()
	out := &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		DispatchedMonoNano: dispatched,
		CompletedMonoNano:  done,
		CapturesJson:       captures,
		PhasesNano:         httpobs.Empty(),
	}
	if pt != nil {
		out.PhasesNano = pt.Phases(done)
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
		return errors.New("too many redirects")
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
	host := netguard.Host(u.Hostname())
	if host == "" || !pol.allows(host) {
		return &policyError{msg: "host not allowlisted", err: netguard.ErrBlocked}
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

// jar is the session's cookie jar. The jar itself is made when the first
// response sets a cookie, so a cookie-less plan never builds one.
func (a *Adapter) jar(key string) http.CookieJar {
	if key == "" {
		return nil
	}
	return sessionJar{a: a, key: key}
}

// sessionJar is a session's cookie jar, made on first use.
type sessionJar struct {
	a   *Adapter
	key string
}

// SetCookies stores cookies in the session's jar, making it if needed.
func (s sessionJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	if len(cookies) == 0 {
		return
	}
	j, ok := s.a.sessions.Load(s.key)
	if !ok {
		nj, err := cookiejar.New(nil)
		if err != nil {
			return
		}
		j, _ = s.a.sessions.LoadOrStore(s.key, http.CookieJar(nj))
	}
	j.(http.CookieJar).SetCookies(u, cookies)
}

// Cookies are the session's cookies for u; none before any was set.
func (s sessionJar) Cookies(u *url.URL) []*http.Cookie {
	j, ok := s.a.sessions.Load(s.key)
	if !ok {
		return nil
	}
	return j.(http.CookieJar).Cookies(u)
}

func (a *Adapter) policy() policy {
	p := a.pol.Load()
	if p == nil {
		return policy{synthetic: true, maxBody: defaultMaxBody, allow: netguard.Allowlist{}}
	}
	return *p
}

func (a *Adapter) transport() *transports {
	return a.tr.Load()
}

func (p policy) allows(host string) bool {
	return p.allow.Allows(host)
}

// vet applies netguard's address checks (link-local, metadata, unspecified,
// multicast, and IPv6 forms that embed one of those). A lab run may still
// reach a link-local or metadata address whose name it allowlisted.
func (p policy) vet(host string, ip net.IP) error {
	if ip == nil {
		return &policyError{msg: "missing address"}
	}
	if err := p.allow.VetAddr(host, ip, p.lab); err != nil {
		return &policyError{msg: "blocked address: " + err.Error(), err: err}
	}
	return nil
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

func capture(resp *http.Response, body []byte, truncated bool) []byte {
	headers := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		headers[textproto.CanonicalMIMEHeaderKey(k)] = strings.Join(vals, ", ")
	}
	text, enc := bodyText(body)
	c := captured{Status: resp.StatusCode, Headers: headers, Body: text, BodyEncoding: enc, Truncated: truncated}
	raw, err := json.Marshal(c)
	if err != nil {
		c.Headers = map[string]string{}
		raw, _ = json.Marshal(c)
	}
	return raw
}

// bodyText returns body as a JSON-safe string: as is when it is UTF-8,
// otherwise base64 with encoding "base64", since JSON would replace every
// invalid byte and corrupt binary bodies.
func bodyText(body []byte) (string, string) {
	if utf8.Valid(body) {
		return string(body), ""
	}
	return base64.StdEncoding.EncodeToString(body), "base64"
}

// newUUID returns a random (version 4) UUID.
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
	if pe, ok := errors.AsType[*policyError](err); ok {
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

// isGeneratorFault reports an error that is the generator running out of
// its own resources (file descriptors, local ports), not the target.
func isGeneratorFault(err error) bool {
	return sysres.IsResourceExhausted(err)
}

func firstOr(pt *httpobs.Trace, fallback int64) int64 {
	if pt == nil {
		return fallback
	}
	if f := pt.First(); f > 0 {
		return f
	}
	return fallback
}

var _ port.Builtin = (*Adapter)(nil)
