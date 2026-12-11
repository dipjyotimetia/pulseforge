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
	closed bool
	// done is closed by Close, to free deliveries blocked on a reader.
	done chan struct{}
}

// NewMemory returns a process-local broker. Offsets start at 0 on partition 0.
// Each consumer group has its own cursor and observes every record once.
func NewMemory() Broker {
	m := &memoryBroker{
		topics: make(map[string][]Record),
		cursor: make(map[cursorKey]int),
		done:   make(chan struct{}),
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
		for !m.closed && ctx.Err() == nil && m.cursor[key] >= len(m.topics[key.topic]) {
			m.cond.Wait()
		}
		if m.closed || ctx.Err() != nil {
			m.mu.Unlock()
			return
		}
		rec := cloneRecord(m.topics[key.topic][m.cursor[key]])
		m.cursor[key]++
		m.mu.Unlock()

		select {
		case <-ctx.Done():
			return
		case <-m.done:
			return
		case out <- rec:
		}
	}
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
	cons []*closableClient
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
		s.accepted.CompareAndSwap(0, monoNano())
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
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil, errBrokerClosed
	}
	opts := append([]kgo.Opt(nil), f.base...)
	f.mu.Unlock()

	opts = append(opts,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		// Commit only records handed to the reader. Plain autocommit commits
		// whatever was polled, so records fetched but dropped on cancel
		// would be lost to the group's next consumer.
		kgo.AutoCommitMarks(),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	wrapped := &closableClient{cl: cl}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		wrapped.Close()
		return nil, errBrokerClosed
	}
	f.cons = append(f.cons, wrapped)
	f.mu.Unlock()

	out := make(chan Record)
	go f.poll(ctx, wrapped, out)
	return out, nil
}

// commitTimeout bounds the final commit of delivered records on shutdown.
const commitTimeout = 5 * time.Second

func (f *franzBroker) poll(ctx context.Context, cl *closableClient, out chan<- Record) {
	defer close(out)
	defer f.release(cl)
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		defer cancel()
		_ = cl.cl.CommitMarkedOffsets(cctx)
	}()
	for {
		fetches := cl.cl.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}
		n := 0
		fetches.EachRecord(func(r *kgo.Record) {
			if ctx.Err() != nil {
				return
			}
			rec := Record{
				Topic:     r.Topic,
				Key:       string(r.Key),
				Value:     bytes.Clone(r.Value),
				Partition: r.Partition,
				Offset:    r.Offset,
			}
			select {
			case <-ctx.Done():
				return
			case out <- rec:
				cl.cl.MarkCommitRecords(r)
				n++
			}
		})
		if ctx.Err() != nil {
			return
		}
		if n == 0 && fetches.Err() != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}

// release closes a consumer whose poll loop ended and forgets it, so a
// long-lived broker does not keep one entry per Subscribe forever.
func (f *franzBroker) release(cl *closableClient) {
	cl.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, c := range f.cons {
		if c == cl {
			f.cons = append(f.cons[:i], f.cons[i+1:]...)
			break
		}
	}
}

func (f *franzBroker) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	f.prod.Close()
	for _, c := range f.cons {
		c.Close()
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
