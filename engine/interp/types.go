package interp

import (
	"context"
	"errors"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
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
}

// Request is one session invocation. Nil Clock uses the process monotonic
// clock. Nil Adapter is a no-op port that reports OK. Nil Correlator makes
// AWAIT fail with a timeout. Nil Plan or a scenario index past the plan
// returns an error instead of StatusFailed.
type Request struct {
	Plan         *planv0.Plan
	Scenario     uint32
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
}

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
)
