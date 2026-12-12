package kafka

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/netguard"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Record is one Kafka message addressed by topic, partition, and offset.
type Record struct {
	Topic     string
	Key       string
	Value     []byte
	Partition int32
	Offset    int64
}

// Broker produces and consumes records.
type Broker interface {
	Produce(ctx context.Context, rec Record) (Record, error)
	Consume(ctx context.Context, topic, group string) (<-chan Record, error)
	Close() error
}

var errBrokerClosed = errors.New("kafka: broker closed")

type cursorKey struct {
	topic string
	group string
}

type memoryBroker struct {
	mu     sync.Mutex
	cond   *sync.Cond
	topics map[string][]Record
	cursor map[cursorKey]int
	// returned holds records a group took off its cursor but never handed
	// to a reader (the consume ended first), lowest offset first. They go
	// to the group's next reader before the cursor moves on, so a consume
	// that ends does not lose a record to the group.
	returned map[cursorKey][]Record
	closed   bool
	// done is closed by Close, to free deliveries blocked on a reader.
	done chan struct{}
}

// NewMemory returns a process-local broker. Offsets start at 0 on partition 0.
// Each consumer group has its own cursor and observes every record once.
func NewMemory() Broker {
	m := &memoryBroker{
		topics:   make(map[string][]Record),
		cursor:   make(map[cursorKey]int),
		returned: make(map[cursorKey][]Record),
		done:     make(chan struct{}),
	}
	m.cond = sync.NewCond(&m.mu)
	return m
}

func (m *memoryBroker) Produce(ctx context.Context, rec Record) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return Record{}, errBrokerClosed
	}
	stored := cloneRecord(rec)
	stored.Partition = 0
	stored.Offset = int64(len(m.topics[rec.Topic]))
	m.topics[rec.Topic] = append(m.topics[rec.Topic], stored)
	m.cond.Broadcast()
	return cloneRecord(stored), nil
}

func (m *memoryBroker) Consume(ctx context.Context, topic, group string) (<-chan Record, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("kafka: topic required")
	}
	if strings.TrimSpace(group) == "" {
		group = "default"
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errBrokerClosed
	}
	m.mu.Unlock()

	out := make(chan Record)
	go m.deliver(ctx, cursorKey{topic: topic, group: group}, out)
	return out, nil
}

func (m *memoryBroker) deliver(ctx context.Context, key cursorKey, out chan<- Record) {
	defer close(out)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.cond.Broadcast()
			m.mu.Unlock()
		case <-stop:
		}
	}()

	for {
		m.mu.Lock()
		for !m.closed && ctx.Err() == nil && len(m.returned[key]) == 0 && m.cursor[key] >= len(m.topics[key.topic]) {
			m.cond.Wait()
		}
		if m.closed || ctx.Err() != nil {
			m.mu.Unlock()
			return
		}
		var rec Record
		if q := m.returned[key]; len(q) > 0 {
			rec = q[0]
			m.returned[key] = q[1:]
		} else {
			rec = cloneRecord(m.topics[key.topic][m.cursor[key]])
			m.cursor[key]++
		}
		m.mu.Unlock()

		select {
		case <-ctx.Done():
			m.giveBack(key, rec)
			return
		case <-m.done:
			return
		case out <- rec:
		}
	}
}

// giveBack returns a record taken for a reader that ended before taking it.
func (m *memoryBroker) giveBack(key cursorKey, rec Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	q := m.returned[key]
	i := len(q)
	for i > 0 && q[i-1].Offset > rec.Offset {
		i--
	}
	m.returned[key] = append(q[:i], append([]Record{rec}, q[i:]...)...)
	m.cond.Broadcast()
}

func (m *memoryBroker) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	close(m.done)
	m.cond.Broadcast()
	return nil
}

func cloneRecord(rec Record) Record {
	rec.Key = strings.Clone(rec.Key)
	rec.Value = bytes.Clone(rec.Value)
	return rec
}

type closableClient struct {
	cl   *kgo.Client
	once sync.Once
}

func (c *closableClient) Close() {
	if c == nil || c.cl == nil {
		return
	}
	c.once.Do(func() { c.cl.Close() })
}

type franzBroker struct {
	mu   sync.Mutex
	base []kgo.Opt
	prod *closableClient
	// groups holds one long-lived consumer per (topic, group). Joining a
	// group costs a rebalance (seconds on a real cluster), so consume ops
	// share the member instead of joining and leaving once per op.
	groups map[cursorKey]*groupConsumer
	// closed is set by Close.
	closed bool
}

// FranzConfig is a real cluster's connection settings.
type FranzConfig struct {
	Brokers  []string
	ClientID string
	// TLS, when set, dials brokers over TLS with this config.
	TLS *tls.Config
	// SASLMechanism is PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512; empty for
	// none.
	SASLMechanism string
	SASLUser      string
	SASLPassword  string
}

// NewFranz returns a broker that produces with kgo.ProduceSync and consumes
// with PollFetches. brokers must be non-empty; tests should not call this.
func NewFranz(brokers []string, clientID string) (Broker, error) {
	return NewFranzConfig(FranzConfig{Brokers: brokers, ClientID: clientID})
}

// NewFranzConfig is NewFranz with TLS and SASL. Brokers are dialed through
// netguard, so a broker (or an address one advertises) cannot lead to a
// metadata or link-local address.
func NewFranzConfig(c FranzConfig) (Broker, error) {
	seeds := compactBrokers(c.Brokers)
	if len(seeds) == 0 {
		return nil, errors.New("kafka: brokers required")
	}
	opts := []kgo.Opt{kgo.SeedBrokers(seeds...), kgo.Dialer(guardedDial(c.TLS))}
	if c.ClientID != "" {
		opts = append(opts, kgo.ClientID(c.ClientID))
	}
	if c.SASLMechanism != "" {
		m, err := saslMechanism(c.SASLMechanism, c.SASLUser, c.SASLPassword)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.SASL(m))
	}
	// Only the producer needs the hook that stamps when a record is
	// accepted (see produceStamp).
	cl, err := kgo.NewClient(append(append([]kgo.Opt(nil), opts...), kgo.WithHooks(acceptHook{}))...)
	if err != nil {
		return nil, err
	}
	return &franzBroker{base: opts, prod: &closableClient{cl: cl}}, nil
}

// produceStamp records when the client accepted a produced record: it had
// buffer space for it and knew its partition, so the record was queued for
// the wire. The server puts one in Produce's context with withProduceStamp.
type produceStamp struct{ accepted atomic.Int64 }

type stampKey struct{}

func withProduceStamp(ctx context.Context, s *produceStamp) context.Context {
	return context.WithValue(ctx, stampKey{}, s)
}

// acceptHook stamps a record's produceStamp (carried in Record.Context,
// which franz-go sets to the Produce context) when it is partitioned.
type acceptHook struct{}

var _ kgo.HookProduceRecordPartitioned = acceptHook{}

func (acceptHook) OnProduceRecordPartitioned(r *kgo.Record, _ int32) {
	if r == nil || r.Context == nil {
		return
	}
	if s, _ := r.Context.Value(stampKey{}).(*produceStamp); s != nil {
		s.accepted.CompareAndSwap(0, adaptersdk.MonoNano())
	}
}

// stamps reports that the broker stamps produceStamp. The memory broker
// does not: a record is accepted and acknowledged at once.
func (f *franzBroker) stamps() bool { return true }

func saslMechanism(name, user, pass string) (sasl.Mechanism, error) {
	if user == "" {
		return nil, errors.New("kafka: sasl username required")
	}
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "PLAIN":
		return plain.Auth{User: user, Pass: pass}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: user, Pass: pass}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: user, Pass: pass}.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("kafka: sasl mechanism %q: want PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", name)
}

// guardedDial vets broker addresses with netguard, then adds TLS.
func guardedDial(tlsCfg *tls.Config) func(ctx context.Context, network, host string) (net.Conn, error) {
	guard := &netguard.Dialer{Net: net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := guard.DialContext(ctx, network, addr)
		if err != nil || tlsCfg == nil {
			return conn, err
		}
		cfg := tlsCfg.Clone()
		if cfg.ServerName == "" {
			if h, _, err := net.SplitHostPort(addr); err == nil {
				cfg.ServerName = h
			}
		}
		tc := tls.Client(conn, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tc, nil
	}
}

func (f *franzBroker) Produce(ctx context.Context, rec Record) (Record, error) {
	f.mu.Lock()
	closed := f.closed
	prod := f.prod
	f.mu.Unlock()
	if closed || prod == nil {
		return Record{}, errBrokerClosed
	}
	krec := &kgo.Record{
		Topic: rec.Topic,
		Key:   []byte(strings.Clone(rec.Key)),
		Value: bytes.Clone(rec.Value),
	}
	out, err := prod.cl.ProduceSync(ctx, krec).First()
	if err != nil {
		return Record{}, err
	}
	return Record{
		Topic:     out.Topic,
		Key:       string(out.Key),
		Value:     bytes.Clone(out.Value),
		Partition: out.Partition,
		Offset:    out.Offset,
	}, nil
}

func (f *franzBroker) Consume(ctx context.Context, topic, group string) (<-chan Record, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("kafka: topic required")
	}
	if strings.TrimSpace(group) == "" {
		group = "default"
	}
	key := cursorKey{topic: topic, group: group}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, errBrokerClosed
	}
	gc := f.groups[key]
	if gc == nil {
		opts := append(append([]kgo.Opt(nil), f.base...),
			kgo.ConsumeTopics(topic),
			kgo.ConsumerGroup(group),
			// Commit only records handed to a reader. Plain autocommit
			// commits whatever was polled, so records fetched but not yet
			// delivered would be lost to the group's other members.
			kgo.AutoCommitMarks(),
		)
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			return nil, err
		}
		gc = newGroupConsumer(&closableClient{cl: cl})
		if f.groups == nil {
			f.groups = make(map[cursorKey]*groupConsumer)
		}
		f.groups[key] = gc
		go gc.poll()
	}
	return gc.subscribe(ctx)
}

// commitTimeout bounds the final commit of delivered records on shutdown.
const commitTimeout = 5 * time.Second

// groupConsumer is one consumer-group member shared by every consume op on
// its (topic, group). Its poll loop hands each record to one waiting op, in
// the order the ops subscribed, and marks it for commit only once that op
// took it: a record polled while no op waits stays buffered for the next.
type groupConsumer struct {
	cl *closableClient

	mu      sync.Mutex
	waiters []*waiter
	closed  bool
	// ready is signalled (non-blocking) when a waiter is added.
	ready chan struct{}
	// stop ends the poll loop; done is closed once it has returned.
	stop chan struct{}
	done chan struct{}
}

type waiter struct {
	ctx context.Context
	out chan Record
}

func newGroupConsumer(cl *closableClient) *groupConsumer {
	return &groupConsumer{cl: cl, ready: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
}

// subscribe adds a waiter whose channel receives records until ctx ends
// or the consumer closes, when the channel is closed.
func (g *groupConsumer) subscribe(ctx context.Context) (<-chan Record, error) {
	w := &waiter{ctx: ctx, out: make(chan Record)}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil, errBrokerClosed
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()
	// An op that ends while queued is closed at once, not when the next
	// record comes. While the poll loop holds w it sees ctx end itself.
	context.AfterFunc(ctx, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		for i, q := range g.waiters {
			if q == w {
				g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
				close(w.out)
				return
			}
		}
	})
	select {
	case g.ready <- struct{}{}:
	default:
	}
	return w.out, nil
}

// next blocks until a live waiter is queued and removes it; nil once the
// consumer is stopping. Waiters whose context ended are closed and skipped.
func (g *groupConsumer) next() *waiter {
	for {
		g.mu.Lock()
		for len(g.waiters) > 0 {
			w := g.waiters[0]
			g.waiters = g.waiters[1:]
			if w.ctx.Err() != nil {
				close(w.out)
				continue
			}
			g.mu.Unlock()
			return w
		}
		g.mu.Unlock()
		select {
		case <-g.stop:
			return nil
		case <-g.ready:
		}
	}
}

func (g *groupConsumer) poll() {
	defer close(g.done)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-g.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), commitTimeout)
		defer ccancel()
		_ = g.cl.cl.CommitMarkedOffsets(cctx)
		g.cl.Close()
		g.mu.Lock()
		g.closed = true
		for _, w := range g.waiters {
			close(w.out)
		}
		g.waiters = nil
		g.mu.Unlock()
	}()
	var w *waiter
	defer func() {
		if w != nil {
			close(w.out)
		}
	}()
	for {
		fetches := g.cl.cl.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}
		stopped := false
		fetches.EachRecord(func(r *kgo.Record) {
			if stopped {
				return
			}
			rec := Record{
				Topic:     r.Topic,
				Key:       string(r.Key),
				Value:     bytes.Clone(r.Value),
				Partition: r.Partition,
				Offset:    r.Offset,
			}
			for {
				if w == nil {
					if w = g.next(); w == nil {
						stopped = true
						return
					}
				}
				select {
				case <-g.stop:
					stopped = true
					return
				case <-w.ctx.Done():
					close(w.out)
					w = nil
				case w.out <- rec:
					g.cl.cl.MarkCommitRecords(r)
					// w keeps receiving until its op has what it wants
					// and ends; the next op in line follows.
					return
				}
			}
		})
		if stopped {
			return
		}
		// Between batches w goes back to the front of the line, where an
		// end of its op closes it at once.
		if w != nil {
			g.mu.Lock()
			// ctx.Err is set before AfterFunc runs: an op that ended
			// while held is closed here, one that ends later is found
			// in the queue by its AfterFunc.
			if w.ctx.Err() != nil {
				close(w.out)
			} else {
				g.waiters = append([]*waiter{w}, g.waiters...)
			}
			g.mu.Unlock()
			w = nil
		}
		if fetches.NumRecords() == 0 && fetches.Err() != nil {
			select {
			case <-g.stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

// Close stops the poll loop, commits what was delivered and leaves the
// group. It waits for the loop to return.
func (g *groupConsumer) Close() {
	g.mu.Lock()
	select {
	case <-g.stop:
	default:
		close(g.stop)
	}
	g.mu.Unlock()
	<-g.done
}

func (f *franzBroker) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	groups := f.groups
	f.groups = nil
	f.prod.Close()
	f.mu.Unlock()
	for _, g := range groups {
		g.Close()
	}
	return nil
}

func compactBrokers(brokers []string) []string {
	out := make([]string, 0, len(brokers))
	for _, b := range brokers {
		b = strings.TrimSpace(b)
		if b != "" {
			out = append(out, b)
		}
	}
	return out
}
