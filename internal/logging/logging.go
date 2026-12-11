// Package logging sets up PulseForge's structured logs on log/slog.
//
// Two formats exist. Text is the default: commands print the same human
// status lines they always have, and slog records (controller and worker
// lifecycle events) appear only when a level is asked for explicitly, as
// key=value lines. JSON turns every line a command prints on stderr into one
// JSON record (see LineWriter) and adds the lifecycle events, so a log
// pipeline can parse stderr whole. Stdout, where reports and verdicts go, is
// never touched.
//
// Records carry the attributes named by the Key constants: component, then
// run_id and worker_id once they are known, and event for lifecycle events.
// Values that look like credentials are redacted (see Redact).
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
)

// Format is the log output format.
type Format string

const (
	// FormatText keeps the human status lines; slog records are
	// key=value lines.
	FormatText Format = "text"
	// FormatJSON writes one JSON object per line.
	FormatJSON Format = "json"
)

// Environment variables that set the format and level when the flags are
// not given.
const (
	EnvFormat = "PULSEFORGE_LOG_FORMAT"
	EnvLevel  = "PULSEFORGE_LOG_LEVEL"
)

// Attribute keys shared by every component.
const (
	// KeyComponent names the part of PulseForge that logged the record:
	// controller, worker, local or run.
	KeyComponent = "component"
	// KeyRunID is the run's id (the plan name for fleet runs).
	KeyRunID = "run_id"
	// KeyWorkerID is the worker's id, once it is known.
	KeyWorkerID = "worker_id"
	// KeyEvent names a lifecycle event, such as worker.registered. Status
	// lines turned into records carry no event.
	KeyEvent = "event"
)

// Component values.
const (
	ComponentController = "controller"
	ComponentWorker     = "worker"
	ComponentLocal      = "local"
	ComponentRun        = "run"
)

// Options configures New.
type Options struct {
	// Format is text or json. Empty is text.
	Format Format
	// Level is the least severe level written. The zero value is info.
	Level slog.Level
	// Writer receives the records. Nil is os.Stderr.
	Writer io.Writer
}

// ParseFormat reads a --log-format value: text or json, in any case.
// Empty is text.
func ParseFormat(s string) (Format, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "text":
		return FormatText, nil
	case "json":
		return FormatJSON, nil
	}
	return "", fmt.Errorf("log format %q: want text or json", s)
}

// ParseLevel reads a --log-level value: debug, info, warn (or warning) or
// error, in any case. Empty is info.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("log level %q: want debug, info, warn or error", s)
}

// New returns a logger that writes opts.Format records at opts.Level and
// above to opts.Writer, with credentials redacted. Records from loggers
// derived from it are written whole, one Write call each, so they do not
// interleave.
func New(opts Options) *slog.Logger {
	w := opts.Writer
	if w == nil {
		w = os.Stderr
	}
	ho := &slog.HandlerOptions{Level: opts.Level, ReplaceAttr: redactAttr}
	if opts.Format == FormatJSON {
		return slog.New(slog.NewJSONHandler(w, ho))
	}
	return slog.New(slog.NewTextHandler(w, ho))
}

// Discard returns a logger that drops every record.
func Discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

// OrDiscard returns l, or Discard when l is nil.
func OrDiscard(l *slog.Logger) *slog.Logger {
	if l == nil {
		return Discard()
	}
	return l
}

type ctxKey struct{}

// NewContext returns a context that carries l.
func NewContext(ctx context.Context, l *slog.Logger) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, l)
}

// FromContext returns the logger NewContext stored in ctx, or Discard.
func FromContext(ctx context.Context) *slog.Logger {
	if ctx != nil {
		if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok && l != nil {
			return l
		}
	}
	return Discard()
}

// Event logs a lifecycle event: msg is fixed human text, event its stable
// name, and ids and measurements go in attrs, never in msg.
func Event(l *slog.Logger, level slog.Level, event, msg string, attrs ...slog.Attr) {
	if l == nil || !l.Enabled(context.Background(), level) {
		return
	}
	all := make([]slog.Attr, 0, len(attrs)+1)
	all = append(all, slog.String(KeyEvent, event))
	all = append(all, attrs...)
	l.LogAttrs(context.Background(), level, msg, all...)
}

// Millis is d as a float64 number of milliseconds attribute. Durations are
// logged this way, with an _ms key, so text and JSON agree on the unit.
func Millis(key string, d time.Duration) slog.Attr {
	return slog.Float64(key, float64(d)/float64(time.Millisecond))
}

// SyncWriter serializes writes to w, so several writers (a handler and a
// relay of pre-formatted lines) can share it.
func SyncWriter(w io.Writer) io.Writer {
	if s, ok := w.(*syncWriter); ok {
		return s
	}
	return &syncWriter{w: w}
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}
