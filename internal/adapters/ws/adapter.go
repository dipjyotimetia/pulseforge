package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/dipjyotimetia/typhon/contracts"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/httpobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/netguard"
	"github.com/dipjyotimetia/typhon/internal/sysres"
	"github.com/dipjyotimetia/typhon/internal/tlsconf"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

const (
	payloadSchema = `{"type":"object","properties":{"url":{"type":"string"},"message":{"type":"string"}},"required":["url"]}`
	connectSchema = `{"type":"object","properties":{"url":{"type":"string"},"headers":{"type":"object","additionalProperties":{"type":"string"}},"subprotocols":{"type":"array","items":{"type":"string"}},"conn":{"type":"string"}},"required":["url"]}`
	sendSchema    = `{"type":"object","properties":{"conn":{"type":"string"},"message":{"type":"string"},"body":{"type":"string"},"message_b64":{"type":"string"},"binary":{"type":"boolean"}}}`
	receiveSchema = `{"type":"object","properties":{"conn":{"type":"string"},"count":{"type":"integer","minimum":1},"match":{"type":"string"}}}`
	closeSchema   = `{"type":"object","properties":{"conn":{"type":"string"},"code":{"type":"integer"},"reason":{"type":"string"}}}`

	// Session kinds. They are prefixed because the run routes ops to
	// adapters by kind.
	KindConnect = "ws_connect"
	KindSend    = "ws_send"
	KindReceive = "ws_receive"
	KindClose   = "ws_close"
	// KindOneShot dials, sends one text frame, reads one frame and closes.
	KindOneShot = "websocket"

	defaultTimeout    = 60 * time.Second
	defaultMaxMessage = 1 << 20
	// inboxSize bounds messages read but not yet received by an op; a
	// full inbox stops reading, so the server sees backpressure.
	inboxSize = 1024
	// maxRedirects bounds the redirects a handshake follows, as the http
	// adapter's.
	maxRedirects = 5
)

// Canonical phase names (engine/opmeta.Phases) this adapter reports
// itself; the handshake's come from httpobs.
const (
	phSending   = "sending"
	phWaiting   = "waiting"
	phReceiving = "receiving"
	// phRTT is ws_receive's round trip from the session's last ws_send to
	// the last wanted message, which may start before the op.
	phRTT = "rtt"
)

// Adapter is the WebSocket client. The one-shot kind "websocket" dials,
// writes one text frame and reads one frame. The session kinds keep a
// connection per session (and optional name) across ops: ws_connect,
// ws_send, ws_receive and ws_close.
type Adapter struct {
	mu       sync.Mutex
	allow    netguard.Allowlist
	conns    map[*websocket.Conn]struct{}
	sessions map[string]map[string]*session
	shut     bool
	timeout  time.Duration
	maxMsg   int64
	tlsSet   *tlsconf.Set
	// dial vets the addresses a host resolves to, so an allowlisted name
	// cannot lead to a metadata or other link-local address.
	dial *http.Client
	// closing counts one-shot close handshakes still running after their
	// op returned.
	closing sync.WaitGroup
}

type requestPayload struct {
	URL          string            `json:"url"`
	Message      string            `json:"message"`
	Body         string            `json:"body"`
	MessageB64   string            `json:"message_b64"`
	Binary       bool              `json:"binary"`
	Headers      map[string]string `json:"headers"`
	Subprotocols []string          `json:"subprotocols"`
	Conn         string            `json:"conn"`
	Count        int               `json:"count"`
	Match        string            `json:"match"`
	Code         int               `json:"code"`
	Reason       string            `json:"reason"`
}

type captured struct {
	Body string `json:"body"`
	// BodyEncoding is "base64" when the last message was binary.
	BodyEncoding string   `json:"body_encoding,omitempty"`
	Messages     []string `json:"messages,omitempty"`
	Count        int      `json:"count,omitempty"`
	Subprotocol  string   `json:"subprotocol,omitempty"`
}

// session is one persistent connection and its reader.
type session struct {
	c     *websocket.Conn
	inbox *inbox
	done  chan struct{}
	err   error // reader's end, valid once done is closed
	stop  context.CancelFunc

	mu       sync.Mutex
	lastSend int64 // the last ws_send began writing (rtt starts here)
	sentAt   int64 // and finished (waiting starts here)
}

type inbound struct {
	typ  websocket.MessageType
	data []byte
	at   int64
}

// New returns a WebSocket adapter.
func New() *Adapter {
	a := &Adapter{
		allow:    netguard.Allowlist{},
		conns:    map[*websocket.Conn]struct{}{},
		sessions: map[string]map[string]*session{},
		timeout:  defaultTimeout,
		maxMsg:   defaultMaxMessage,
	}
	a.dial = a.client(nil)
	return a
}

func (a *Adapter) client(set *tlsconf.Set) *http.Client {
	guard := &netguard.Dialer{}
	mk := func(host string) *http.Transport {
		return &http.Transport{
			DialContext:       guard.DialContext,
			ForceAttemptHTTP2: false,
			TLSClientConfig:   set.For(host),
		}
	}
	return &http.Client{
		Transport:     &router{def: mk(""), set: set, mk: mk, hosts: map[string]*http.Transport{}},
		CheckRedirect: a.checkRedirect,
	}
}

// checkRedirect vets each redirect hop of a handshake against the
// allowlist, as open vets the first URL.
func (a *Adapter) checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) > maxRedirects {
		return &rejectErr{"too many redirects"}
	}
	host, err := hostOfURL(req.URL.String())
	if err != nil {
		return &rejectErr{"redirect: " + err.Error()}
	}
	if err := a.vet(host); err != nil {
		return &rejectErr{"redirect: " + err.Error()}
	}
	return nil
}

// router sends a handshake through the transport for its host's TLS block.
type router struct {
	def   *http.Transport
	set   *tlsconf.Set
	mk    func(string) *http.Transport
	mu    sync.Mutex
	hosts map[string]*http.Transport
}

func (r *router) RoundTrip(req *http.Request) (*http.Response, error) {
	host := netguard.Host(req.URL.Hostname())
	if !r.set.HostOverride(host) {
		return r.def.RoundTrip(req)
	}
	r.mu.Lock()
	tr := r.hosts[host]
	if tr == nil {
		tr = r.mk(host)
		r.hosts[host] = tr
	}
	r.mu.Unlock()
	return tr.RoundTrip(req)
}

// Descriptor publishes the websocket kinds.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "websocket",
		ContractVersion: contracts.Version,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{
			{Name: KindOneShot, InteractionShape: "Call", JsonSchema: payloadSchema},
			{Name: KindConnect, InteractionShape: "Call", JsonSchema: connectSchema},
			{Name: KindSend, InteractionShape: "Send", JsonSchema: sendSchema},
			{Name: KindReceive, InteractionShape: "Call", JsonSchema: receiveSchema},
			{Name: KindClose, InteractionShape: "Call", JsonSchema: closeSchema},
		},
	}
}

// Prepare installs the host allowlist, TLS block, default_timeout and
// max_message. Loopback URLs stay allowed when the list is empty. secrets
// are accepted and not stored.
func (a *Adapter) Prepare(_ context.Context, secrets, config map[string]string) error {
	_ = secrets
	if config == nil {
		config = map[string]string{}
	}
	allow := netguard.ParseAllowlist(config["allow_hosts"])
	timeout := defaultTimeout
	if raw := strings.TrimSpace(config["default_timeout"]); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return errors.New("default_timeout: invalid")
		}
		timeout = d
	}
	maxMsg := int64(defaultMaxMessage)
	if raw := strings.TrimSpace(config["max_message"]); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 {
			return errors.New("max_message: invalid")
		}
		maxMsg = n
	}
	set, err := tlsconf.Parse(config)
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.allow = allow
	a.timeout = timeout
	a.maxMsg = maxMsg
	a.tlsSet = set
	a.dial = a.client(set)
	a.mu.Unlock()
	return nil
}

// OpenSession is a no-op: ws_connect opens a session's connection.
func (a *Adapter) OpenSession(context.Context, string, map[string]string) error {
	return nil
}

// CloseSession closes the session's connections. An unknown key is not an
// error.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	named := a.sessions[key]
	delete(a.sessions, key)
	a.mu.Unlock()
	for _, s := range named {
		s.close(websocket.StatusNormalClosure, "")
	}
	return nil
}

// Execute runs one op. See the kind constants.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	switch op.GetKind() {
	case KindOneShot, KindConnect, KindSend, KindReceive, KindClose:
	default:
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+op.GetKind()), nil
	}
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	var payload requestPayload
	if len(op.GetPayload()) > 0 {
		if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
			// A step that sets only a url compiles to the bare URL.
			raw := strings.TrimSpace(string(op.GetPayload()))
			if !strings.Contains(raw, "://") {
				return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
			}
			payload.URL = raw
		}
	}
	a.mu.Lock()
	timeout := a.timeout
	a.mu.Unlock()
	if _, has := ctx.Deadline(); !has && timeout > 0 {
		// Only when the step set no timeout, so a deadline is never
		// wrapped twice.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	switch op.GetKind() {
	case KindConnect:
		return a.connect(ctx, sessionKey, op, payload, dispatched), nil
	case KindSend:
		return a.send(ctx, sessionKey, op, payload, dispatched), nil
	case KindReceive:
		return a.receive(ctx, sessionKey, op, payload, dispatched), nil
	case KindClose:
		return a.closeConn(sessionKey, op, payload, dispatched), nil
	}
	return a.oneShot(ctx, op, payload, dispatched), nil
}

// open dials the handshake. tr, when not nil, times it (httptrace).
func (a *Adapter) open(ctx context.Context, payload requestPayload, tr *httpobs.Trace) (*websocket.Conn, *http.Response, error) {
	payload.URL = strings.TrimSpace(payload.URL)
	host, err := hostOfURL(payload.URL)
	if err != nil {
		return nil, nil, &rejectErr{err.Error()}
	}
	if err := a.vet(host); err != nil {
		return nil, nil, &rejectErr{err.Error()}
	}
	hdr := http.Header{}
	for k, v := range payload.Headers {
		hdr.Set(k, v)
	}
	// The run's idempotency key, unless the step set its own.
	if key := opmeta.IdempotencyKey(ctx); key != "" && hdr.Get("Idempotency-Key") == "" {
		hdr.Set("Idempotency-Key", key)
	}
	a.mu.Lock()
	client := a.dial
	maxMsg := a.maxMsg
	a.mu.Unlock()
	opts := &websocket.DialOptions{HTTPClient: client, HTTPHeader: hdr, Subprotocols: payload.Subprotocols}
	if h := hdr.Get("Host"); h != "" {
		opts.Host = h
		hdr.Del("Host")
	}
	if tr != nil {
		ctx = httptrace.WithClientTrace(ctx, tr.ClientTrace())
	}
	c, resp, err := websocket.Dial(ctx, payload.URL, opts)
	if err != nil {
		return nil, resp, err
	}
	c.SetReadLimit(maxMsg)
	return c, resp, nil
}

type rejectErr struct{ msg string }

func (e *rejectErr) Error() string { return e.msg }

func (a *Adapter) failed(ctx context.Context, op *adapterv0.Operation, dispatched int64, err error) *adapterv0.Outcome {
	if re, ok := errors.AsType[*rejectErr](err); ok {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", re.msg)
	}
	st, class, msg := classify(ctx, err)
	return finish(op, dispatched, st, nil, class, msg)
}

// oneShot dials url, writes message as text, and returns the next frame in
// captures_json field body.
//
// Phases: the handshake's (see connect), plus the exchange added to them,
// as two requests in one op: writing the frame to sending, and frame
// written -> reply read to waiting (the library reads a message whole, so
// its first byte is not seen and receiving gets nothing for it). Bytes: the
// handshake's plus both frames' payloads.
func (a *Adapter) oneShot(ctx context.Context, op *adapterv0.Operation, payload requestPayload, dispatched int64) *adapterv0.Outcome {
	tr := httpobs.New(adaptersdk.MonoNano)
	conn, resp, err := a.open(ctx, payload, tr)
	reportHandshake(ctx, resp)
	if err != nil {
		return withPhases(a.failed(ctx, op, dispatched, err), tr, 0, nil)
	}
	shaken := adaptersdk.MonoNano()
	if !a.track(conn) {
		_ = conn.Close(websocket.StatusGoingAway, "shutdown")
		return withPhases(finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), tr, shaken, nil)
	}
	defer a.release(conn)

	var x exchange
	x.writeStart = adaptersdk.MonoNano()
	err = conn.Write(ctx, websocket.MessageText, []byte(payload.Message))
	x.written = adaptersdk.MonoNano()
	if err != nil {
		return withPhases(a.failed(ctx, op, dispatched, err), tr, shaken, &x)
	}
	opmeta.AddBytes(ctx, int64(len(payload.Message)), 0)
	typ, data, err := conn.Read(ctx)
	if err != nil {
		return withPhases(a.failed(ctx, op, dispatched, err), tr, shaken, &x)
	}
	x.read = adaptersdk.MonoNano()
	opmeta.AddBytes(ctx, 0, int64(len(data)))
	body, enc := text(typ, data)
	out := finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Body: body, BodyEncoding: enc}), "", "")
	out.FirstByteMonoNano = min(max(x.read, dispatched), out.CompletedMonoNano)
	return withPhases(out, tr, shaken, &x)
}

// exchange is a one-shot op's frame write and reply read, in mono.
type exchange struct{ writeStart, written, read int64 }

// withPhases sets out's phases: the handshake's, which ended at shaken (0:
// it was still running when the op ended), plus x's frame exchange when
// there was one. A step still open when the op ended runs to its end.
func withPhases(out *adapterv0.Outcome, tr *httpobs.Trace, shaken int64, x *exchange) *adapterv0.Outcome {
	done := out.CompletedMonoNano
	if shaken <= 0 || shaken > done {
		shaken = done
	}
	ph := tr.Phases(shaken)
	if x != nil && x.writeStart > 0 {
		written := x.written
		if written == 0 || written > done {
			written = done
		}
		ph[phSending] += span(x.writeStart, written)
		if x.written > 0 {
			read := x.read
			if read == 0 || read > done {
				read = done
			}
			ph[phWaiting] += span(x.written, read)
		}
	}
	out.PhasesNano = ph
	return out
}

// reportHandshake reports the upgrade request and response to opmeta, as
// the http adapter counts a request. The 101 response has no body.
func reportHandshake(ctx context.Context, resp *http.Response) {
	if resp == nil {
		return
	}
	var sent int64
	if resp.Request != nil {
		sent = httpobs.RequestBytes(resp.Request, 0)
	}
	opmeta.AddBytes(ctx, sent, httpobs.ResponseHeadBytes(resp))
}

func span(start, end int64) int64 {
	if start <= 0 || end < start {
		return 0
	}
	return end - start
}

// connect opens the session's connection (or its named one). A connection
// already open under that name is closed first.
//
// The handshake is an HTTP request, timed with httptrace as the http adapter
// times one: blocked, dns, connect, tls, then sending the upgrade request,
// waiting for the 101 and receiving it. Bytes are the upgrade request and
// response heads.
func (a *Adapter) connect(ctx context.Context, key string, op *adapterv0.Operation, payload requestPayload, dispatched int64) *adapterv0.Outcome {
	tr := httpobs.New(adaptersdk.MonoNano)
	conn, resp, err := a.open(ctx, payload, tr)
	reportHandshake(ctx, resp)
	if err != nil {
		return withPhases(a.failed(ctx, op, dispatched, err), tr, 0, nil)
	}
	shaken := adaptersdk.MonoNano()
	// The reader outlives this op: it belongs to the session and stops
	// in session.close, so it does not derive from ctx.
	rctx, stop := context.WithCancel(context.Background())
	s := &session{c: conn, inbox: newInbox(), done: make(chan struct{}), stop: stop}
	go s.read(rctx)
	a.mu.Lock()
	if a.shut {
		a.mu.Unlock()
		s.close(websocket.StatusGoingAway, "shutdown")
		return withPhases(finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), tr, shaken, nil)
	}
	if a.sessions[key] == nil {
		a.sessions[key] = map[string]*session{}
	}
	prev := a.sessions[key][payload.Conn]
	a.sessions[key][payload.Conn] = s
	a.mu.Unlock()
	if prev != nil {
		prev.close(websocket.StatusNormalClosure, "replaced")
	}
	cap := captured{Subprotocol: conn.Subprotocol()}
	out := withPhases(finish(op, dispatched, adapterv0.Status_OK, mustJSON(cap), "", ""), tr, shaken, nil)
	if f := tr.First(); f > 0 {
		out.FirstByteMonoNano = min(max(f, dispatched), out.CompletedMonoNano)
	}
	if resp != nil {
		out.NativeCode = int32(resp.StatusCode)
	}
	return out
}

func (a *Adapter) session(key, name string) *session {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sessions[key][name]
}

func (a *Adapter) send(ctx context.Context, key string, op *adapterv0.Operation, payload requestPayload, dispatched int64) *adapterv0.Outcome {
	s := a.session(key, payload.Conn)
	if s == nil {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "no_connection", "ws_send before ws_connect")
	}
	typ := websocket.MessageText
	data := []byte(payload.Message)
	if payload.Message == "" && payload.Body != "" {
		data = []byte(payload.Body)
	}
	if payload.MessageB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(payload.MessageB64)
		if err != nil {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid message_b64")
		}
		data = raw
		typ = websocket.MessageBinary
	}
	if payload.Binary {
		typ = websocket.MessageBinary
	}
	start := adaptersdk.MonoNano()
	s.mu.Lock()
	s.lastSend = start
	s.sentAt = 0
	s.mu.Unlock()
	err := s.c.Write(ctx, typ, data)
	end := adaptersdk.MonoNano()
	var out *adapterv0.Outcome
	if err != nil {
		out = a.failed(ctx, op, dispatched, err)
	} else {
		s.mu.Lock()
		s.sentAt = end
		s.mu.Unlock()
		opmeta.AddBytes(ctx, int64(len(data)), 0)
		out = finish(op, dispatched, adapterv0.Status_OK, nil, "", "")
	}
	// Writing the frame is the op: sending, up to its end.
	out.PhasesNano = map[string]int64{phSending: span(start, min(end, out.CompletedMonoNano))}
	return out
}

// receive waits for count messages (default 1) that contain match (any
// message when match is empty); others are dropped.
//
// Phases: waiting runs from when the op could first expect a reply (the
// session's last ws_send finished writing, or the op's dispatch if that was
// earlier) to the first wanted message; receiving from there to the last
// one. Both stay inside the op; a message already queued when the op began
// gives 0. The extra "rtt" phase is the round trip from the last ws_send
// starting to the last wanted message, which can begin before the op.
// Bytes received are the payloads of every message the op took off the
// inbox, wanted or dropped.
func (a *Adapter) receive(ctx context.Context, key string, op *adapterv0.Operation, payload requestPayload, dispatched int64) *adapterv0.Outcome {
	s := a.session(key, payload.Conn)
	if s == nil {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "no_connection", "ws_receive before ws_connect")
	}
	want := payload.Count
	if want <= 0 {
		want = 1
	}
	var (
		msgs  []string
		first int64
		last  inbound
		enc   string
		recv  int64
	)
	measured := func(out *adapterv0.Outcome) *adapterv0.Outcome {
		opmeta.AddBytes(ctx, 0, recv)
		s.mu.Lock()
		sendStart, sentAt := s.lastSend, s.sentAt
		s.mu.Unlock()
		done := out.CompletedMonoNano
		from := max(sentAt, dispatched)
		ph := map[string]int64{phWaiting: 0, phReceiving: 0}
		if first > 0 {
			ph[phWaiting] = span(from, first)
			ph[phReceiving] = span(max(first, from), min(last.at, done))
		} else {
			ph[phWaiting] = span(from, done)
		}
		if out.Status != adapterv0.Status_OK && first > 0 {
			// Cut off after some messages: still receiving.
			ph[phReceiving] = span(max(first, from), done)
		}
		if out.Status == adapterv0.Status_OK && sendStart > 0 && last.at >= sendStart {
			ph[phRTT] = last.at - sendStart
		}
		out.PhasesNano = ph
		return out
	}
	for len(msgs) < want {
		m, ok := s.inbox.pop()
		for !ok {
			select {
			case <-s.inbox.ready:
				m, ok = s.inbox.pop()
			case <-ctx.Done():
				st, class, msg := classify(ctx, ctx.Err())
				return measured(finish(op, dispatched, st, mustJSON(captured{Messages: msgs, Count: len(msgs)}), class, fmt.Sprintf("%s after %d of %d messages", msg, len(msgs), want)))
			case <-s.done:
				// Deliver what the reader queued before it stopped.
				if m, ok = s.inbox.pop(); !ok {
					msg := "connection closed"
					if s.err != nil {
						msg = s.err.Error()
					}
					return measured(finish(op, dispatched, adapterv0.Status_ERROR, mustJSON(captured{Messages: msgs, Count: len(msgs)}), "closed", fmt.Sprintf("%s after %d of %d messages", msg, len(msgs), want)))
				}
			}
		}
		recv += int64(len(m.data))
		body, e := text(m.typ, m.data)
		if payload.Match != "" && !strings.Contains(string(m.data), payload.Match) {
			continue
		}
		if first == 0 {
			first = m.at
		}
		msgs = append(msgs, body)
		last, enc = m, e
	}
	out := finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Body: msgs[len(msgs)-1], BodyEncoding: enc, Messages: msgs, Count: len(msgs)}), "", "")
	if first > 0 && first >= dispatched {
		out.FirstByteMonoNano = first
	}
	return measured(out)
}

func (a *Adapter) closeConn(key string, op *adapterv0.Operation, payload requestPayload, dispatched int64) *adapterv0.Outcome {
	a.mu.Lock()
	s := a.sessions[key][payload.Conn]
	if s != nil {
		delete(a.sessions[key], payload.Conn)
		if len(a.sessions[key]) == 0 {
			delete(a.sessions, key)
		}
	}
	a.mu.Unlock()
	if s == nil {
		return finish(op, dispatched, adapterv0.Status_OK, nil, "", "")
	}
	code := websocket.StatusNormalClosure
	if payload.Code != 0 {
		code = websocket.StatusCode(payload.Code)
	}
	s.close(code, payload.Reason)
	return finish(op, dispatched, adapterv0.Status_OK, nil, "", "")
}

func (s *session) read(ctx context.Context) {
	defer close(s.done)
	for {
		typ, data, err := s.c.Read(ctx)
		if err != nil {
			s.err = err
			return
		}
		if !s.inbox.push(ctx, inbound{typ: typ, data: data, at: adaptersdk.MonoNano()}) {
			s.err = ctx.Err()
			return
		}
	}
}

// inbox holds messages read but not yet received by an op, up to
// inboxSize; a full inbox stops the reader, so the server sees
// backpressure. It starts empty and grows with what is queued: a
// preallocated channel of 1,024 slots cost each connection about 41 KB
// whether it ever queued a message or not.
type inbox struct {
	mu   sync.Mutex
	q    []inbound
	head int
	// ready signals that a message was queued; space that one was taken.
	ready chan struct{}
	space chan struct{}
}

func newInbox() *inbox {
	return &inbox{ready: make(chan struct{}, 1), space: make(chan struct{}, 1)}
}

// push queues m, waiting while the inbox is full. It reports false when
// ctx ended first.
func (b *inbox) push(ctx context.Context, m inbound) bool {
	for {
		b.mu.Lock()
		if len(b.q)-b.head < inboxSize {
			if b.head > 0 && b.head == len(b.q) {
				b.q, b.head = b.q[:0], 0
			} else if b.head >= inboxSize/2 {
				// Slide the queued messages down instead of growing.
				n := copy(b.q, b.q[b.head:])
				clear(b.q[n:])
				b.q, b.head = b.q[:n], 0
			}
			b.q = append(b.q, m)
			b.mu.Unlock()
			signal(b.ready)
			return true
		}
		b.mu.Unlock()
		select {
		case <-b.space:
		case <-ctx.Done():
			return false
		}
	}
}

// pop takes the oldest queued message, if any.
func (b *inbox) pop() (inbound, bool) {
	b.mu.Lock()
	if b.head == len(b.q) {
		b.mu.Unlock()
		return inbound{}, false
	}
	m := b.q[b.head]
	b.q[b.head] = inbound{}
	b.head++
	b.mu.Unlock()
	signal(b.space)
	return m, true
}

// signal sets a one-slot signal channel without blocking.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// close runs the close handshake (bounded by the library's own timeout),
// stops the reader and waits for it to return.
func (s *session) close(code websocket.StatusCode, reason string) {
	_ = s.c.Close(code, reason)
	s.stop()
	<-s.done
}

// Shutdown closes open websocket connections. A second call is a no-op.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	if a.shut {
		a.mu.Unlock()
		return nil
	}
	a.shut = true
	open := a.conns
	a.conns = map[*websocket.Conn]struct{}{}
	sessions := a.sessions
	a.sessions = map[string]map[string]*session{}
	a.mu.Unlock()
	// The close handshake can take seconds per connection; doing it under
	// the lock would stall every Execute meanwhile. Connections whose
	// one-shot close is already running are still in open; Close on them
	// waits for it.
	var wg sync.WaitGroup
	for c := range open {
		wg.Go(func() {
			_ = c.Close(websocket.StatusGoingAway, "shutdown")
		})
	}
	for _, named := range sessions {
		for _, s := range named {
			wg.Go(func() {
				s.close(websocket.StatusGoingAway, "shutdown")
			})
		}
	}
	wg.Wait()
	a.closing.Wait()
	return nil
}

func (a *Adapter) closed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shut
}

func (a *Adapter) vet(host string) error {
	a.mu.Lock()
	allow := a.allow
	a.mu.Unlock()
	// Addresses a name resolves to are vetted again when it is dialled.
	// This adapter has no lab mode.
	return allow.VetHost(host, false)
}

func (a *Adapter) track(c *websocket.Conn) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return false
	}
	if a.conns == nil {
		a.conns = map[*websocket.Conn]struct{}{}
	}
	a.conns[c] = struct{}{}
	return true
}

// release closes a one-shot op's connection. The close handshake waits
// for the peer (up to the library's own 5s, ignoring ctx), so it runs in a
// tracked goroutine: the op's outcome and return do not wait for it. The
// connection stays in conns until closed, so Shutdown closes and waits
// for it.
func (a *Adapter) release(c *websocket.Conn) {
	a.mu.Lock()
	if _, ok := a.conns[c]; !ok {
		// Shutdown took it and is closing it.
		a.mu.Unlock()
		return
	}
	a.closing.Add(1)
	a.mu.Unlock()
	go func() {
		defer a.closing.Done()
		_ = c.Close(websocket.StatusNormalClosure, "")
		a.mu.Lock()
		delete(a.conns, c)
		a.mu.Unlock()
	}()
}

// text returns a message as a JSON-safe string: text frames (and binary
// frames that are valid UTF-8 text) as they are, other binary frames
// base64-encoded with encoding "base64".
func text(typ websocket.MessageType, data []byte) (string, string) {
	if typ == websocket.MessageText || utf8.Valid(data) {
		return string(data), ""
	}
	return base64.StdEncoding.EncodeToString(data), "base64"
}

func hostOfURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "", errors.New("invalid url")
	}
	switch strings.ToLower(u.Scheme) {
	case "ws", "wss", "http", "https":
	default:
		return "", errors.New("unsupported scheme")
	}
	host := netguard.Host(u.Hostname())
	if host == "" {
		return "", errors.New("invalid url")
	}
	return host, nil
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
	if err == nil {
		return adapterv0.Status_OK, "", ""
	}
	// Out of file descriptors or local ports is the generator's limit,
	// not the target's error, but only on an errno from our own dial: a
	// close frame's reason is the server's text, whatever it says.
	if _, closed := errors.AsType[websocket.CloseError](err); !closed && sysres.IsResourceExhausted(err) {
		return adapterv0.Status_GENERATOR_FAULT, "generator_fault", err.Error()
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adapterv0.Status_TIMEOUT, "timeout", err.Error()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return adapterv0.Status_CANCELLED, "cancelled", err.Error()
	}
	return adapterv0.Status_ERROR, "error", err.Error()
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil || len(b) == 0 || b[0] != '{' {
		return []byte(`{}`)
	}
	return b
}

func finish(op *adapterv0.Operation, dispatched int64, st adapterv0.Status, cap []byte, class, msg string) *adapterv0.Outcome {
	if cap == nil {
		cap = []byte(`{}`)
	}
	done := max(adaptersdk.MonoNano(), dispatched)
	if st == adapterv0.Status_OK {
		class = ""
		msg = ""
	}
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             st,
		CapturesJson:       cap,
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  done,
		CompletedMonoNano:  done,
		ErrorClass:         class,
		ErrorMessage:       msg,
	}
}

var _ port.Builtin = (*Adapter)(nil)
