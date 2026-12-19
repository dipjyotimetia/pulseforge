package controller

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"google.golang.org/grpc/status"
)

// Lifecycle event names (the "event" attribute). docs/logging.md lists
// them with their fields; keep the two in step.
const (
	evRunOpened         = "run.opened"
	evRunStarted        = "run.started"
	evRunPaused         = "run.paused"
	evRunResumed        = "run.resumed"
	evRunAborted        = "run.aborted"
	evRunInterrupted    = "run.interrupted"
	evRunWorkerLost     = "run.worker_lost"
	evRunFailed         = "run.failed"
	evRunFinalizing     = "run.finalizing"
	evRunFinished       = "run.finished"
	evVerdict           = "verdict"
	evWorkerRegistered  = "worker.registered"
	evWorkerRefused     = "worker.register_refused"
	evWorkerReconnected = "worker.reconnected"
	evWorkerLost        = "worker.lost"
	evRunQuorum         = "run.quorum_start"
	evRunRehydrated     = "run.rehydrated"
	evWorkerAutonomous  = "worker.autonomous"
	evWorkerFenced      = "worker.fenced"
	evLeaseExpired      = "lease.expired"
	evSessionSuperseded = "session.superseded"
	evSessionOpened     = "session.opened"
	evSessionClosed     = "session.closed"
	evHeartbeat         = "worker.heartbeat"
	evFailover          = "failover"
	evClockOffset       = "clock.offset"
	evUploadReceived    = "upload.received"
	evUploadRefused     = "upload.refused"

	// Worker-side events.
	evWorkerRegistering  = "worker.registering"
	evRegisterRetry      = "worker.register_retry"
	evSpareUnused        = "worker.spare_unused"
	evSpareWaiting       = "worker.spare_waiting"
	evSessionReconnect   = "session.reconnecting"
	evWorkerStart        = "run.start_received"
	evWorkerPaused       = "run.paused"
	evWorkerResumed      = "run.resumed"
	evWorkerStop         = "worker.stop_received"
	evWorkerLeaseLost    = "worker.lease_lost"
	evWorkerShardStart   = "run.shard_started"
	evWorkerShardDone    = "run.shard_finished"
	evUploadSent         = "upload.sent"
	evUploadRetry        = "upload.retry"
	evUploadRejected     = "upload.rejected"
	evHeartbeatAck       = "worker.heartbeat_ack"
	evWorkerSessionEnded = "session.ended"
	evWorkerPreflight    = "worker.preflight_refused"
)

// logger is the manager's logger: Options.Logger with component=controller
// and, once a run is open, run_id. It is never nil.
func (m *Manager) logger() *slog.Logger {
	if l := m.log.Load(); l != nil {
		return l
	}
	return logging.Discard()
}

// event logs a controller lifecycle event. Call it without mu held; under
// mu use eventLocked.
func (m *Manager) event(level slog.Level, event, msg string, attrs ...slog.Attr) {
	logging.Event(m.logger(), level, event, msg, attrs...)
}

// pendingEvent is a lifecycle event decided under mu and logged after it.
type pendingEvent struct {
	level      slog.Level
	event, msg string
	attrs      []slog.Attr
}

// eventLocked queues a lifecycle event while mu is held; unlock logs it
// once mu is released. A log sink may block (a full pipe, a slow
// collector), and heartbeats, Register and status all wait on mu.
func (m *Manager) eventLocked(level slog.Level, event, msg string, attrs ...slog.Attr) {
	m.pending = append(m.pending, pendingEvent{level: level, event: event, msg: msg, attrs: attrs})
}

// unlock releases mu, then logs the events queued under it, in order.
// Every release of mu goes through it, so no queued event waits for a
// later call.
func (m *Manager) unlock() {
	evs := m.pending
	m.pending = nil
	m.mu.Unlock()
	for _, e := range evs {
		m.event(e.level, e.event, e.msg, e.attrs...)
	}
}

// debugOn reports whether debug records are written, so per-heartbeat
// work is skipped when they are not.
func (m *Manager) debugOn() bool {
	return m.logger().Enabled(context.Background(), slog.LevelDebug)
}

func workerAttr(id string) slog.Attr { return slog.String(logging.KeyWorkerID, id) }

// statusReason is an RPC error's message without its code, for logs. The
// messages never carry credentials (see authorizeCtx).
func statusReason(err error) (code, reason string) {
	if st, ok := status.FromError(err); ok {
		return st.Code().String(), st.Message()
	}
	return "Unknown", err.Error()
}

// logVerdict logs the fleet verdict and the gates and objectives it failed.
func (m *Manager) logVerdict(rep verdict.Report) {
	var invalid, failed []string
	for i := range rep.Validity {
		if v := &rep.Validity[i]; !v.Passed {
			invalid = append(invalid, v.Signal)
		}
	}
	for i := range rep.Objectives {
		if o := &rep.Objectives[i]; !o.Passed {
			failed = append(failed, o.MetricKey+" "+o.Statistic)
		}
	}
	level := slog.LevelInfo
	if rep.ExitCode != 0 {
		level = slog.LevelWarn
	}
	m.event(level, evVerdict, "fleet verdict",
		slog.Int("exit_code", rep.ExitCode),
		slog.Bool("invalid", rep.Invalid),
		slog.Bool("objective_fail", rep.ObjectiveFail),
		slog.Bool("journey_fail", rep.JourneyFail),
		slog.String("invalid_signals", strings.Join(invalid, ",")),
		slog.String("failed_objectives", strings.Join(failed, ",")),
	)
}

// scenariosAttr lists the scenario indices a worker runs; a worker that
// runs the whole plan has none, and the attribute is left out.
func scenariosAttr(s []uint32) slog.Attr {
	if len(s) == 0 {
		return slog.Attr{}
	}
	return slog.Any("scenarios", s)
}

// sinceMs is the time from start to now as an _ms attribute.
func sinceMs(key string, start time.Time) slog.Attr {
	return logging.Millis(key, time.Since(start))
}
