package temporal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptrace"
	"strings"
	"sync"

	"github.com/dipjyotimetia/pulseforge/contracts"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/adapters/httpobs"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

const (
	startSchema  = `{"type":"object","properties":{"workflow":{"type":"string"},"id":{"type":"string"},"input":{"type":"string"}},"required":["workflow"]}`
	signalSchema = `{"type":"object","properties":{"workflow_id":{"type":"string"},"run_id":{"type":"string"},"signal":{"type":"string"},"input":{"type":"string"}},"required":["workflow_id","signal"]}`
	querySchema  = `{"type":"object","properties":{"workflow_id":{"type":"string"},"run_id":{"type":"string"},"query":{"type":"string"}},"required":["workflow_id","query"]}`
)

// Adapter is an in-process Temporal client adapter.
type Adapter struct {
	mu       sync.Mutex
	client   Client
	secrets  []string
	sessions map[string]struct{}
	shut     bool
}

type startPayload struct {
	Workflow string `json:"workflow"`
	ID       string `json:"id"`
	Input    string `json:"input"`
}

type signalPayload struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Signal     string `json:"signal"`
	Input      string `json:"input"`
}

type queryPayload struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Query      string `json:"query"`
}

type captured struct {
	RunID  string `json:"run_id"`
	Output string `json:"output"`
}

// New returns a Temporal adapter. A nil client is replaced by MemClient when
// Prepare runs with an empty address.
func New(c Client) *Adapter {
	return &Adapter{
		client:   c,
		sessions: map[string]struct{}{},
	}
}

// Descriptor publishes start_workflow, signal, and query.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "temporal",
		ContractVersion: contracts.Version,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{
			{Name: "start_workflow", InteractionShape: "Call", JsonSchema: startSchema},
			{Name: "signal", InteractionShape: "Call", JsonSchema: signalSchema},
			{Name: "query", InteractionShape: "Call", JsonSchema: querySchema},
		},
	}
}

// Prepare installs MemClient when address is empty and no client was provided.
// A non-empty address is rejected: this build does not include the Temporal SDK
// and does not dial the network. Secret values are kept only to strip them
// from later error messages.
func (a *Adapter) Prepare(_ context.Context, secrets, config map[string]string) error {
	if config == nil {
		config = map[string]string{}
	}
	addr := strings.TrimSpace(config["address"])
	if addr != "" {
		return errors.New("temporal: sdk client is not included in this build")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.secrets = secretValues(secrets)
	if a.client == nil {
		a.client = NewMemClient()
	}
	return nil
}

// OpenSession records a session key. Opening the same key again is a no-op.
func (a *Adapter) OpenSession(_ context.Context, key string, _ map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessions == nil {
		a.sessions = map[string]struct{}{}
	}
	a.sessions[key] = struct{}{}
	return nil
}

// CloseSession drops a session key. An unknown key is not an error.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, key)
	return nil
}

// Execute performs one start, signal, or query. Policy results and client
// failures are returned on the outcome.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	client, secrets, shut := a.snapshot()
	if shut {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	kind := op.GetKind()
	switch kind {
	case "start_workflow", "signal", "query":
	default:
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+kind), nil
	}
	if client == nil {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "temporal client is not configured"), nil
	}
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, scrub(msg, secrets)), nil
	}

	var (
		runID  string
		output string
		err    error
		// sent is the payload this op hands the server (its input).
		sent int64
	)
	obs := observe(ctx, client)
	ctx = obs.ctx
	switch kind {
	case "start_workflow":
		var p startPayload
		if err = json.Unmarshal(op.GetPayload(), &p); err != nil {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
		}
		p.Workflow = strings.TrimSpace(p.Workflow)
		p.ID = strings.TrimSpace(p.ID)
		if p.Workflow == "" {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "workflow is required"), nil
		}
		sent = int64(len(p.Input))
		obs.start()
		runID, err = client.StartWorkflow(ctx, p.Workflow, p.ID, p.Input)
	case "signal":
		var p signalPayload
		if err = json.Unmarshal(op.GetPayload(), &p); err != nil {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
		}
		p.WorkflowID = strings.TrimSpace(p.WorkflowID)
		p.RunID = strings.TrimSpace(p.RunID)
		p.Signal = strings.TrimSpace(p.Signal)
		if p.WorkflowID == "" || p.Signal == "" {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "workflow_id and signal are required"), nil
		}
		sent = int64(len(p.Input))
		obs.start()
		err = client.Signal(ctx, p.WorkflowID, p.RunID, p.Signal, p.Input)
		runID = p.RunID
	case "query":
		var p queryPayload
		if err = json.Unmarshal(op.GetPayload(), &p); err != nil {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
		}
		p.WorkflowID = strings.TrimSpace(p.WorkflowID)
		p.RunID = strings.TrimSpace(p.RunID)
		p.Query = strings.TrimSpace(p.Query)
		if p.WorkflowID == "" || p.Query == "" {
			return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "workflow_id and query are required"), nil
		}
		obs.start()
		output, err = client.Query(ctx, p.WorkflowID, p.RunID, p.Query)
		runID = p.RunID
	}
	obs.stop()
	if err != nil {
		st, class, msg := classify(ctx, err)
		return obs.phases(finish(op, dispatched, st, nil, class, scrub(msg, secrets))), nil
	}
	opmeta.AddBytes(ctx, sent, int64(len(output)))
	return obs.phases(finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{RunID: runID, Output: output}), "", "")), nil
}

// phWaiting is the canonical phase (engine/opmeta.Phases) a client without
// HTTP reports: the call until the server answered.
const phWaiting = "waiting"

// callObs times one client call. An HTTPClient's requests are traced as the
// http adapter traces a request: blocked, dns, connect, tls, sending,
// waiting, receiving. Any other client answers in one opaque call, timed as
// waiting.
type callObs struct {
	ctx        context.Context
	tr         *httpobs.Trace
	begin, end int64
}

func observe(ctx context.Context, c Client) *callObs {
	o := &callObs{ctx: ctx}
	if _, isHTTP := c.(*HTTPClient); isHTTP {
		o.tr = httpobs.New(adaptersdk.MonoNano)
		o.ctx = httptrace.WithClientTrace(ctx, o.tr.ClientTrace())
	}
	return o
}

func (o *callObs) start() { o.begin = adaptersdk.MonoNano() }
func (o *callObs) stop()  { o.end = adaptersdk.MonoNano() }

// phases sets out's phases when the call was made.
func (o *callObs) phases(out *adapterv0.Outcome) *adapterv0.Outcome {
	if o.begin == 0 {
		return out
	}
	end := min(o.end, out.CompletedMonoNano)
	if o.tr != nil {
		out.PhasesNano = o.tr.Phases(end)
	} else {
		out.PhasesNano = map[string]int64{phWaiting: max(end-o.begin, 0)}
	}
	return out
}

// Shutdown is idempotent. MemClient has no remote connection to close.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shut = true
	return nil
}

func (a *Adapter) snapshot() (Client, []string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	secs := append([]string(nil), a.secrets...)
	return a.client, secs, a.shut
}

func secretValues(secrets map[string]string) []string {
	if len(secrets) == 0 {
		return nil
	}
	out := make([]string, 0, len(secrets))
	for _, v := range secrets {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

func scrub(msg string, secrets []string) string {
	for _, s := range secrets {
		if s == "" {
			continue
		}
		msg = strings.ReplaceAll(msg, s, "[redacted]")
	}
	return msg
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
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
