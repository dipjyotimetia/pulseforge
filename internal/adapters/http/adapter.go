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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/netguard"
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

	dnsMu sync.Mutex
	dns   map[string]dnsEntry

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

type dnsEntry struct {
	ips []net.IP
	exp time.Time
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
	pol := policy{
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
	trs := &transports{def: newTransport(""), hosts: map[string]*http.Transport{}, tls: tlsSet, mk: newTransport}
	if old := a.transport(); old != nil {
		old.CloseIdleConnections()
	}
	a.pol.Store(&pol)
	a.tr.Store(trs)
	return nil
}

// transports keeps one http.Transport for the adapter-wide TLS settings
// and one per host that has its own tls.hosts.<host> block, and routes
// each request (and each redirect hop) by its host.
type transports struct {
	def   *http.Transport
	tls   *tlsconf.Set
	mk    func(host string) *http.Transport
	mu    sync.Mutex
	hosts map[string]*http.Transport
}

func (t *transports) pick(host string) *http.Transport {
	host = netguard.Host(host)
	if !t.tls.HostOverride(host) {
		return t.def
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tr := t.hosts[host]
	if tr == nil {
		tr = t.mk(host)
		t.hosts[host] = tr
	}
	return tr
}

func (t *transports) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.pick(req.URL.Hostname()).RoundTrip(req)
}

// CloseIdleConnections closes idle connections on every transport.
func (t *transports) CloseIdleConnections() {
	t.def.CloseIdleConnections()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tr := range t.hosts {
		tr.CloseIdleConnections()
	}
}

// OpenSession creates the session cookie jar.
func (a *Adapter) OpenSession(_ context.Context, key string, _ map[string]string) error {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return err
	}
	a.sessions.Store(key, jar)
	return nil
}

// CloseSession drops the session cookie jar.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.sessions.Delete(key)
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

	client := &http.Client{
		Transport:     tr,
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

	wantCapture := pol.captureAlways || len(op.GetCaptures()) > 0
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

func (a *Adapter) jar(key string) http.CookieJar {
	if key == "" {
		return nil
	}
	if j, ok := a.sessions.Load(key); ok {
		return j.(http.CookieJar)
	}
	j, err := cookiejar.New(nil)
	if err != nil {
		return nil
	}
	got, _ := a.sessions.LoadOrStore(key, http.CookieJar(j))
	return got.(http.CookieJar)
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
