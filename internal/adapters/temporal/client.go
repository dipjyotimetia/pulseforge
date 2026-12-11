package temporal

import (
	"context"
	"fmt"
	"sync"
)

// Client starts, signals, and queries workflows.
type Client interface {
	StartWorkflow(ctx context.Context, workflow, id, input string) (runID string, err error)
	Signal(ctx context.Context, workflowID, runID, signal, input string) error
	Query(ctx context.Context, workflowID, runID, query string) (string, error)
}

// Start is one recorded MemClient workflow start.
type Start struct {
	Workflow string
	ID       string
	Input    string
	RunID    string
}

// SignalRecord is one recorded MemClient signal.
type SignalRecord struct {
	WorkflowID string
	RunID      string
	Signal     string
	Input      string
}

// MemClient is an in-memory workflow board. Query returns the last signal
// input for that workflow id, or empty when none was signaled.
type MemClient struct {
	mu         sync.Mutex
	seq        int
	starts     []Start
	signals    []SignalRecord
	lastSignal map[string]string
}

// NewMemClient returns an empty in-memory client.
func NewMemClient() *MemClient {
	return &MemClient{lastSignal: map[string]string{}}
}

// Starts returns a copy of recorded workflow starts.
func (m *MemClient) Starts() []Start {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Start, len(m.starts))
	copy(out, m.starts)
	return out
}

// Signals returns a copy of recorded signals.
func (m *MemClient) Signals() []SignalRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SignalRecord, len(m.signals))
	copy(out, m.signals)
	return out
}

// StartWorkflow records a start and returns a new run id.
func (m *MemClient) StartWorkflow(ctx context.Context, workflow, id, input string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	if id == "" {
		id = fmt.Sprintf("wf-%d", m.seq)
	}
	runID := fmt.Sprintf("run-%d", m.seq)
	m.starts = append(m.starts, Start{Workflow: workflow, ID: id, Input: input, RunID: runID})
	return runID, nil
}

// Signal records a signal and stores its input as the latest for workflowID.
func (m *MemClient) Signal(ctx context.Context, workflowID, runID, signal, input string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.signals = append(m.signals, SignalRecord{
		WorkflowID: workflowID,
		RunID:      runID,
		Signal:     signal,
		Input:      input,
	})
	if m.lastSignal == nil {
		m.lastSignal = map[string]string{}
	}
	m.lastSignal[workflowID] = input
	return nil
}

// Query returns the last signal input for workflowID, or empty.
func (m *MemClient) Query(ctx context.Context, workflowID, runID, query string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	_ = runID
	_ = query
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastSignal == nil {
		return "", nil
	}
	return m.lastSignal[workflowID], nil
}
