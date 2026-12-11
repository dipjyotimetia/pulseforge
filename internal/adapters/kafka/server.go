package kafka

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"strings"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	contractVersion = "0.1.0"
	statsInterval   = time.Second
)

const produceSchema = `{"type":"object","properties":{"topic":{"type":"string"},"key":{"type":"string"},"value":{"type":"string"},"value_b64":{"type":"string"},"acks":{"type":"string"}},"required":["topic"]}`

const consumeSchema = `{"type":"object","properties":{"topic":{"type":"string"},"group":{"type":"string"}},"required":["topic"]}`

// Phase names (engine/opmeta.Phases) a produce reports.
const (
	phBlocked = "blocked"
	phWaiting = "waiting"
)

// producePhases splits a produce that started at start and was answered at
// ack. With a broker that stamps acceptance (franz-go): blocked is start ->
// the client accepting the record (buffer space, partition metadata), and
// waiting is acceptance -> the broker's ack, which holds the linger, the
// write and the broker's work; a record never accepted is blocked
// throughout. franz-go writes records in batches, so no per-record sending
// time exists. The memory broker accepts and acknowledges at once: waiting
// only.
func producePhases(b Broker, start, accepted, ack int64) map[string]int64 {
	if st, ok := b.(interface{ stamps() bool }); !ok || !st.stamps() {
		return map[string]int64{phWaiting: max(ack-start, 0)}
	}
	if accepted < start || accepted > ack {
		return map[string]int64{phBlocked: max(ack-start, 0), phWaiting: 0}
	}
	return map[string]int64{phBlocked: accepted - start, phWaiting: ack - accepted}
}

var monoOrigin = time.Now()

func monoNano() int64 { return time.Since(monoOrigin).Nanoseconds() }

// deadlineGrace is added to an operation's deadline before the sidecar
// cancels it on its own; the host cancels on time and sends a Cancel
// frame, so this is the backstop for a lost frame or a host that went away.
const deadlineGrace = time.Second

// unixDeadlineFloor separates wall-clock deadlines (Unix nanoseconds, what
// the engine sends) from small monotonic offsets, which carry no meaning
// in this process.
const unixDeadlineFloor = int64(1_000_000_000_000_000_000)

// opContext is the context an operation runs under: cancelled by a Cancel
// frame, the stream ending, or its deadline plus deadlineGrace, as in the
// adapter SDK.
func opContext(parent context.Context, deadlineUnixNano int64) (context.Context, context.CancelFunc) {
	if deadlineUnixNano < unixDeadlineFloor {
		return context.WithCancel(parent)
	}
	return context.WithDeadline(parent, time.Unix(0, deadlineUnixNano).Add(deadlineGrace))
}

// pastDeadline reports whether a Unix-nano deadline has passed.
func pastDeadline(deadline int64) bool {
	return deadline >= unixDeadlineFloor && time.Now().UnixNano() > deadline
}

// Server implements adapter.v0 for Kafka produce and consume.
type Server struct {
	adapterv0.UnimplementedAdapterServer

	mu      sync.Mutex
	broker  Broker
	mode    string
	secrets map[string]string
	shut    bool
}

// New returns a sidecar server that uses b. A nil broker selects memory.
func New(b Broker) *Server {
	if b == nil {
		b = NewMemory()
	}
	return &Server{
		broker:  b,
		mode:    "memory",
		secrets: map[string]string{},
	}
}

func (s *Server) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name:            "kafka",
		ContractVersion: contractVersion,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{
			{Name: "produce", InteractionShape: "Send", JsonSchema: produceSchema},
			{Name: "consume", InteractionShape: "Subscribe", JsonSchema: consumeSchema},
		},
		Limits: map[string]string{
			"credit_window":       "256",
			"stats_interval_nano": "1000000000",
			"deadline_grace_nano": "10000000",
		},
	}, nil
}

func (s *Server) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv0.ValidateResponse{Ok: false, Errors: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (s *Server) Prepare(_ context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	cfg := req.GetConfig()
	mode := strings.TrimSpace(cfg["broker"])
	if mode == "" {
		mode = "memory"
	}
	secrets := copyMap(req.GetSecrets())

	switch mode {
	case "memory":
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.shut {
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "shutdown"}, nil
		}
		s.secrets = secrets
		if s.mode == "franz" {
			prev := s.broker
			s.broker = NewMemory()
			s.mode = "memory"
			if prev != nil {
				_ = prev.Close()
			}
		}
		return &adapterv0.PrepareResponse{Ready: true}, nil
	case "franz":
		brokers := compactBrokers(strings.Split(cfg["brokers"], ","))
		if len(brokers) == 0 {
			s.mu.Lock()
			if !s.shut {
				s.secrets = secrets
			}
			s.mu.Unlock()
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "brokers required for franz"}, nil
		}
		fc, err := franzConfig(brokers, cfg, secrets)
		if err != nil {
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: err.Error()}, nil
		}
		next, err := NewFranzConfig(fc)
		if err != nil {
			s.mu.Lock()
			if !s.shut {
				s.secrets = secrets
			}
			s.mu.Unlock()
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: err.Error()}, nil
		}
		s.mu.Lock()
		if s.shut {
			s.mu.Unlock()
			_ = next.Close()
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "shutdown"}, nil
		}
		prev := s.broker
		s.broker = next
		s.mode = "franz"
		s.secrets = secrets
		s.mu.Unlock()
		if prev != nil {
			_ = prev.Close()
		}
		return &adapterv0.PrepareResponse{Ready: true}, nil
	default:
		return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "unknown broker"}, nil
	}
}

// franzConfig reads the TLS block and SASL settings: sasl.mechanism,
// sasl.username and the password from secret "sasl.password" (or config,
// for tests).
func franzConfig(brokers []string, cfg, secrets map[string]string) (FranzConfig, error) {
	fc := FranzConfig{Brokers: brokers, ClientID: strings.TrimSpace(cfg["client_id"])}
	set, err := tlsconf.Parse(cfg)
	if err != nil {
		return fc, err
	}
	useTLS, err := tlsconf.Enabled(cfg, "tls", set.Configured)
	if err != nil {
		return fc, err
	}
	if useTLS {
		fc.TLS = set.Default()
	}
	if m := strings.TrimSpace(cfg["sasl.mechanism"]); m != "" {
		fc.SASLMechanism = m
		fc.SASLUser = cfg["sasl.username"]
		fc.SASLPassword = secrets["sasl.password"]
		if fc.SASLPassword == "" {
			fc.SASLPassword = cfg["sasl.password"]
		}
		if _, err := saslMechanism(fc.SASLMechanism, fc.SASLUser, fc.SASLPassword); err != nil {
			return fc, err
		}
	}
	return fc, nil
}

func (s *Server) Sessions(stream grpc.BidiStreamingServer[adapterv0.SessionCommand, adapterv0.SessionEvent]) error {
	for {
		cmd, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch c := cmd.GetCommand().(type) {
		case *adapterv0.SessionCommand_Open:
			_ = stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Ready{
				Ready: &adapterv0.SessionReady{SessionKey: c.Open.GetSessionKey()},
			}})
		case *adapterv0.SessionCommand_Ping:
			_ = stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Pong{
				Pong: &adapterv0.SessionPong{MonoNano: monoNano()},
			}})
		case *adapterv0.SessionCommand_Close:
			return nil
		}
	}
}

func (s *Server) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	type activeOp struct {
		cancel context.CancelFunc
	}

	var (
		mu         sync.Mutex
		sendMu     sync.Mutex
		credits    uint32
		inFlight   uint32
		queueDepth uint32
		errorsN    uint64
		active     = make(map[uint64]activeOp)
		wg         sync.WaitGroup
		pendingOps []*adapterv0.Operation
		frames     = make(chan *adapterv0.ExecuteFrame, 64)
	)

	sendFrame := func(frame *adapterv0.OutcomeFrame) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(frame)
	}
	sendOutcome := func(out *adapterv0.Outcome) {
		_ = sendFrame(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Outcome{Outcome: out}})
	}
	sendStats := func() error {
		mu.Lock()
		st := &adapterv0.AdapterStats{QueueDepth: queueDepth, InFlight: inFlight, Errors: errorsN}
		mu.Unlock()
		return sendFrame(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Stats{Stats: st}})
	}

	// The reader is the only sender on frames and closes it on every exit,
	// so the dispatch loop below always ends.
	go func() {
		defer close(frames)
		for {
			frame, err := stream.Recv()
			if err != nil {
				cancel()
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()

	statsCtx, statsStop := context.WithCancel(ctx)
	defer statsStop()
	go func() {
		t := time.NewTicker(statsInterval)
		defer t.Stop()
		for {
			select {
			case <-statsCtx.Done():
				return
			case <-t.C:
				if err := sendStats(); err != nil {
					return
				}
			}
		}
	}()

	reject := func(op *adapterv0.Operation, dispatched int64, message string) {
		mu.Lock()
		errorsN++
		mu.Unlock()
		sendOutcome(&adapterv0.Outcome{
			OpId: op.GetOpId(), Status: adapterv0.Status_REJECTED,
			DispatchedMonoNano: dispatched, FirstByteMonoNano: dispatched, CompletedMonoNano: monoNano(),
			ErrorMessage: string(s.scrub([]byte(message))),
		})
	}

	runOp := func(op *adapterv0.Operation, opCtx context.Context) {
		defer wg.Done()
		dispatched := monoNano()
		mu.Lock()
		inFlight++
		mu.Unlock()
		defer func() {
			mu.Lock()
			inFlight--
			aop, ok := active[op.GetOpId()]
			delete(active, op.GetOpId())
			mu.Unlock()
			if ok {
				aop.cancel() // releases the deadline timer
			}
		}()

		if pastDeadline(op.GetDeadlineMonoNano()) {
			mu.Lock()
			errorsN++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_TIMEOUT,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: dispatched, CompletedMonoNano: monoNano(),
			})
			return
		}

		if op.GetKind() != "produce" {
			reject(op, dispatched, "unknown kind")
			return
		}

		var payload struct {
			Topic    string `json:"topic"`
			Key      string `json:"key"`
			Value    string `json:"value"`
			ValueB64 string `json:"value_b64"`
			Acks     string `json:"acks"`
		}
		if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
			reject(op, dispatched, "invalid payload")
			return
		}
		if strings.TrimSpace(payload.Topic) == "" {
			reject(op, dispatched, "empty topic")
			return
		}
		acks := strings.TrimSpace(payload.Acks)
		if acks != "" && acks != "all" {
			reject(op, dispatched, "acks must be empty or all")
			return
		}
		val := []byte(payload.Value)
		if payload.ValueB64 != "" {
			decoded, err := base64.StdEncoding.DecodeString(payload.ValueB64)
			if err != nil {
				reject(op, dispatched, "invalid value_b64")
				return
			}
			val = decoded
		}

		s.mu.Lock()
		b := s.broker
		shut := s.shut
		s.mu.Unlock()
		if shut || b == nil {
			reject(op, dispatched, "broker closed")
			return
		}

		select {
		case <-opCtx.Done():
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_CANCELLED,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: dispatched, CompletedMonoNano: monoNano(),
			})
			return
		default:
		}

		stamp := &produceStamp{}
		sendStart := monoNano()
		rec, err := b.Produce(withProduceStamp(opCtx, stamp), Record{Topic: payload.Topic, Key: payload.Key, Value: val})
		firstByte := monoNano()
		phases := producePhases(b, sendStart, stamp.accepted.Load(), firstByte)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || opCtx.Err() != nil {
				st := adapterv0.Status_CANCELLED
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(opCtx.Err(), context.DeadlineExceeded) {
					st = adapterv0.Status_TIMEOUT
				}
				sendOutcome(&adapterv0.Outcome{
					OpId: op.GetOpId(), Status: st,
					DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: monoNano(),
					PhasesNano: phases,
				})
				return
			}
			mu.Lock()
			errorsN++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_ERROR,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: monoNano(),
				ErrorMessage: string(s.scrub([]byte(err.Error()))),
				PhasesNano:   phases,
			})
			return
		}
		// The record as produced: key and value (this adapter sets no
		// headers). The broker's acknowledgement is not visible.
		sent := int64(len(payload.Key) + len(val))

		completed := monoNano()
		if pastDeadline(op.GetDeadlineMonoNano()) {
			mu.Lock()
			errorsN++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_TIMEOUT,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
				PhasesNano: phases, BytesSent: sent,
			})
			return
		}

		captures, err := json.Marshal(struct {
			Topic     string `json:"topic"`
			Partition int32  `json:"partition"`
			Offset    int64  `json:"offset"`
			Key       string `json:"key"`
		}{
			Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: rec.Key,
		})
		if err != nil {
			reject(op, dispatched, "capture")
			return
		}
		sendOutcome(&adapterv0.Outcome{
			OpId: op.GetOpId(), Status: adapterv0.Status_OK,
			CapturesJson:       s.scrub(captures),
			DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
			PhasesNano: phases, BytesSent: sent,
		})
	}

	dispatchOne := func(op *adapterv0.Operation) {
		// The op's deadline bounds the broker call, not just the check
		// before it, so a stuck broker cannot hold an op past it.
		opCtx, opCancel := opContext(ctx, op.GetDeadlineMonoNano())
		mu.Lock()
		active[op.GetOpId()] = activeOp{cancel: opCancel}
		credits--
		queueDepth = uint32(len(pendingOps))
		mu.Unlock()
		wg.Add(1)
		go runOp(op, opCtx)
	}

	applyCancel := func(c *adapterv0.Cancel) {
		mu.Lock()
		defer mu.Unlock()
		for id, aop := range active {
			if c.GetCancelBound() != 0 && id > c.GetCancelBound() {
				continue
			}
			if c.GetOpId() != 0 && id != c.GetOpId() {
				continue
			}
			aop.cancel()
		}
	}

	drainPending := func() {
		for {
			mu.Lock()
			if credits == 0 || len(pendingOps) == 0 {
				queueDepth = uint32(len(pendingOps))
				mu.Unlock()
				return
			}
			op := pendingOps[0]
			pendingOps = pendingOps[1:]
			mu.Unlock()
			dispatchOne(op)
		}
	}

	for frame := range frames {
		if frame == nil {
			break
		}
		switch f := frame.GetFrame().(type) {
		case *adapterv0.ExecuteFrame_Credit:
			mu.Lock()
			credits += f.Credit.GetWindowOps()
			mu.Unlock()
			_ = sendFrame(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Credit{Credit: f.Credit}})
			drainPending()
		case *adapterv0.ExecuteFrame_Cancel:
			applyCancel(f.Cancel)
		case *adapterv0.ExecuteFrame_Op:
			mu.Lock()
			pendingOps = append(pendingOps, f.Op)
			queueDepth = uint32(len(pendingOps))
			mu.Unlock()
			drainPending()
		}
	}

	statsStop()
	wg.Wait()
	return nil
}

func (s *Server) Subscribe(req *adapterv0.SubscribeRequest, stream grpc.ServerStreamingServer[adapterv0.EventFrame]) error {
	topic, group, err := parseSubscribe(req)
	if err != nil {
		return err
	}
	s.mu.Lock()
	b := s.broker
	shut := s.shut
	s.mu.Unlock()
	if shut || b == nil {
		return status.Error(codes.FailedPrecondition, "broker closed")
	}
	ctx := stream.Context()
	records, err := b.Consume(ctx, topic, group)
	if err != nil {
		return status.Error(codes.FailedPrecondition, string(s.scrub([]byte(err.Error()))))
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case rec, ok := <-records:
			if !ok {
				return nil
			}
			payload, err := json.Marshal(struct {
				Topic     string `json:"topic"`
				Partition int32  `json:"partition"`
				Offset    int64  `json:"offset"`
				Key       string `json:"key"`
				Value     string `json:"value"`
			}{
				Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
				Key: rec.Key, Value: string(rec.Value),
			})
			if err != nil {
				return status.Error(codes.Internal, "encode record")
			}
			if err := stream.Send(&adapterv0.EventFrame{
				SubscriptionId:   req.GetSubscriptionId(),
				Payload:          s.scrub(payload),
				ReceivedMonoNano: monoNano(),
			}); err != nil {
				return err
			}
		}
	}
}

func (s *Server) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shut {
		return &adapterv0.ShutdownResponse{}, nil
	}
	s.shut = true
	if s.broker != nil {
		_ = s.broker.Close()
	}
	return &adapterv0.ShutdownResponse{}, nil
}

func parseSubscribe(req *adapterv0.SubscribeRequest) (string, string, error) {
	const prefix = "kafka:"
	channel := req.GetChannel()
	if !strings.HasPrefix(channel, prefix) || len(channel) == len(prefix) {
		return "", "", status.Error(codes.InvalidArgument, "channel must be kafka:<topic>")
	}
	topic := channel[len(prefix):]
	group := "default"
	raw := bytesTrim(req.GetFilterJson())
	if len(raw) == 0 {
		return topic, group, nil
	}
	var filter struct {
		Group string `json:"group"`
	}
	if err := json.Unmarshal(raw, &filter); err != nil {
		return "", "", status.Error(codes.InvalidArgument, "filter_json")
	}
	if strings.TrimSpace(filter.Group) != "" {
		group = filter.Group
	}
	return topic, group, nil
}

func bytesTrim(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

// scrub removes retained secret values from adapter-visible bytes.
func (s *Server) scrub(in []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := string(in)
	for _, secret := range s.secrets {
		if secret == "" {
			continue
		}
		out = strings.ReplaceAll(out, secret, "")
	}
	return []byte(out)
}

func copyMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}
