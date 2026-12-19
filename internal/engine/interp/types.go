package interp

import (
	"context"
	"errors"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// Status is the terminal state of one session execution.
type Status string

const (
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusAborted   Status = "aborted"
)

// StepTrace is one dispatched opcode, filled only when Request.Debug is set.
type StepTrace struct {
	PC     uint32
	Opcode planv0.Opcode
	File   string
	Line   uint32
	Column uint32
	Detail string
}

// OpSample is one adapter operation's monotonic bracket.
// Headline latency is Completed - Intended. For the first op of a journey,
// Intended is the scheduler's intended arrival; for later ops and forked
// branches it is when the journey reached the op. Scheduler lag is
// Dispatched - Intended of the FirstOfJourney op only.
type OpSample struct {
	Intended   int64
	Dispatched int64
	FirstByte  int64
	Completed  int64
	OK         bool
	// Tolerated marks a failed op whose step said onError: continue. It is
	// still counted as an op error, but does not fail the journey.
	Tolerated bool
	// ErrorClass is the adapter's error class for a failed op.
	ErrorClass string
	// NativeCode is the protocol status (HTTP status, gRPC code) if any.
	NativeCode int32
	// FirstOfJourney marks the op the scheduler dispatched: the first op of a
	// journey, outside any fork. Only its Dispatched-Intended is scheduler lag.
	FirstOfJourney bool
	// MetricID is the step's Plan metric_id: a 1-based index into
	// Plan.metrics, or 0 when the step feeds no metric.
	MetricID uint32
	// PlanStep is the plan step the op ran, for metric labels.
	PlanStep *planv0.Step
	// BytesSent and BytesRecv are what the adapter reported through
	// opmeta.AddBytes (headers and body) or, for a direction it reported 0
	// there, the Outcome's bytes_sent / bytes_received (out-of-process
	// adapters); zero for adapters that report neither.
	BytesSent int64
	BytesRecv int64
	// Phases are the adapter's Outcome.PhasesNano: canonical phases in a
	// fixed array, valid extra names in a slice (see opmeta.PhasesFrom).
	Phases opmeta.PhaseSet
}

// Result is the outcome of Execute. Trace and Slots are nil unless debug
// was requested; Slots is a copy of the session registers.
type Result struct {
	Status       Status
	FailureClass uint32
	Steps        int
	Trace        []StepTrace
	Slots        []string
	Ops          []OpSample
	// Reason says why a failed journey failed (assert, capture_missing,
	// adapter, ...), and FailPC is the step it failed at. Empty and 0 for
	// a completed journey.
	Reason string
	FailPC uint32
	// Checks are the soft checks the journey evaluated, in order. A failed
	// check is recorded but does not fail the journey.
	Checks []CheckSample
}

// CheckSample is one evaluated soft check.
type CheckSample struct {
	Name string
	Pass bool
}

// CheckKindPrefix marks an ASSERT step as a soft check: its Kind is
// "check:<name>". An engine that does not know it treats the step as a
// hard assertion, which fails closed.
const CheckKindPrefix = "check:"

// Request is one session invocation. Nil Clock uses the process monotonic
// clock. Nil Adapter is a no-op port that reports OK. Nil Correlator makes
// AWAIT fail with a timeout. Nil Plan or a scenario index past the plan
// returns an error instead of StatusFailed.
type Request struct {
	Plan     *planv0.Plan
	Scenario uint32
	// Seed is the plan header's uint64 seed with its 64 bits reinterpreted
	// as an int64 (int64(header.Seed)), so seeds >= 2^63 are negative here
	// and in the CEL "seed" variable; uint64(Seed) recovers the header seed.
	Seed         int64
	Shard        int64
	ArrivalIndex int64
	SessionKey   string
	Clock        port.Clock
	Adapter      port.AdapterPort
	Correlator   Correlator
	Debug        bool
	CaptureLimit int
	Pool         *Pool
	// InitialSlots are copied into the session registers after checkout.
	// A nil slice leaves every register empty.
	InitialSlots []string
	// IntendedMono is the scheduler arrival time passed through to each op.
	IntendedMono int64
	// Secrets holds the resolved value of each secret:// URI the plan's
	// templates reference. A template whose secret is missing fails.
	Secrets map[string]string
	// OpTimeout bounds an op step that sets no timeout of its own, so a
	// target that never answers fails the op instead of holding the
	// journey until the run is cut. Zero selects DefaultOpTimeout; a
	// negative value leaves such ops unbounded. Stream steps are exempt.
	OpTimeout time.Duration
	// AdapterOpTimeouts, indexed by Step.adapter_id, overrides OpTimeout
	// for op steps of that capability without a timeout of their own: an
	// adapter's defaultTimeout option. Zero entries keep OpTimeout.
	AdapterOpTimeouts []time.Duration
	// OnOp, when set, receives each op's sample as the op completes (or
	// is cut off), instead of the sample being kept for Result.Ops: a
	// long journey (a loop of a million requests) then holds none of
	// them, and the run sees its requests as they happen. Forked
	// branches call it from their own goroutines, so it must be safe for
	// concurrent use. OnCheck does the same for soft checks
	// (Result.Checks).
	OnOp    func(OpSample)
	OnCheck func(CheckSample)
}

// CutOffClass is the error class of an op that the run's hard end (or the
// run's cancellation) cut off after it was handed to the adapter. Its
// Completed is when the cut reached it, so its latency is a lower bound
// (a censored sample).
const CutOffClass = "cut_off"

// DefaultOpTimeout is the per-op timeout for op steps without one.
const DefaultOpTimeout = 60 * time.Second

// Correlator pairs AWAIT_REG keys with later payloads.
type Correlator interface {
	Register(key string)
	Await(ctx context.Context, key string, timeout time.Duration) ([]byte, error)
}

// ErrAwaitTimeout is returned by Correlator.Await when the wait expires.
var ErrAwaitTimeout = errors.New("await timeout")

var (
	errNilPlan     = errors.New("interp: nil plan")
	errBadScenario = errors.New("interp: scenario index out of range")
)

const (
	detailAssert    = "assert"
	detailCapture   = "capture limit"
	detailAwait     = "await timeout"
	detailTxn       = "txn underflow"
	detailStepLimit = "step limit"
	detailBudget    = "cel budget"
	detailCEL       = "cel"
	detailAdapter   = "adapter"
	detailBind      = "bind"
	detailRange     = "pc out of range"
	detailFork      = "fork"
	// detailCaptureMissing: an op's capture rule matched nothing.
	detailCaptureMissing = "capture_missing"
)
