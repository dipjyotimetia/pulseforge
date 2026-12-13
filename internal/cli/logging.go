package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/dipjyotimetia/typhon/internal/envvar"

	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/spf13/cobra"
)

// logFlags are --log-format and --log-level, on the commands that run
// load or a fleet: run, debug, local, controller and worker.
type logFlags struct {
	format string
	level  string
}

func (f *logFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.format, "log-format", "", "log format: text (the default: human status lines) or json (every stderr line a JSON record, plus lifecycle events) (or set "+logging.EnvFormat+")")
	cmd.Flags().StringVar(&f.level, "log-level", "", "least severe log record written: debug, info (default), warn or error; in text format, setting it also prints lifecycle events (or set "+logging.EnvLevel+")")
}

// logState is how one command invocation logs.
type logState struct {
	format logging.Format
	level  slog.Level
	// levelSet is true when --log-level or TYPHON_LOG_LEVEL was given.
	levelSet bool
	// raw is the command's own stderr (synchronized in json format).
	raw io.Writer
	// base receives lifecycle events (no attributes; the controller and
	// worker add their own). It discards in text format unless a level
	// was set.
	base *slog.Logger
	// lines is the stderr replacement in json format: each status line
	// becomes a record. Nil in text format.
	lines *logging.LineWriter
}

// json reports whether stderr carries JSON records.
func (s *logState) json() bool { return s != nil && s.lines != nil }

// active reports whether anything beyond the plain status lines is logged.
func (s *logState) active() bool { return s != nil && (s.lines != nil || s.levelSet) }

type logStateKey struct{}

// resolve reads the flags, falling back to the environment.
func (f *logFlags) resolve(errOut io.Writer, component string) (*logState, error) {
	rawFormat, rawLevel := f.format, f.level
	if rawFormat == "" {
		rawFormat = envvar.Get(logging.EnvFormat)
	}
	if rawLevel == "" {
		rawLevel = envvar.Get(logging.EnvLevel)
	}
	format, err := logging.ParseFormat(rawFormat)
	if err != nil {
		return nil, fmt.Errorf("--log-format: %w", err)
	}
	level, err := logging.ParseLevel(rawLevel)
	if err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	st := &logState{format: format, level: level, levelSet: strings.TrimSpace(rawLevel) != "", raw: errOut}
	switch {
	case format == logging.FormatJSON:
		st.raw = logging.SyncWriter(errOut)
		st.base = logging.New(logging.Options{Format: format, Level: level, Writer: st.raw})
		st.lines = logging.NewLineWriter(st.base.With(logging.KeyComponent, component), st.raw)
	case st.levelSet:
		st.base = logging.New(logging.Options{Format: format, Level: level, Writer: errOut})
	default:
		// Text format without a level: exactly the status lines of old.
		st.base = logging.Discard()
	}
	return st, nil
}

// withLogging adds the log flags to cmd and sets logging up around its
// RunE: in json format stderr becomes a LineWriter, and the command's
// context carries the lifecycle logger (logging.FromContext) and the
// logState. An error the command returns is then logged as a record, not
// printed as text.
func withLogging(cmd *cobra.Command, component string) *cobra.Command {
	var f logFlags
	f.register(cmd)
	inner := cmd.RunE
	cmd.RunE = func(c *cobra.Command, args []string) error {
		st, err := f.resolve(c.ErrOrStderr(), component)
		if err != nil {
			return &ExitError{Code: 3, Err: err}
		}
		ctx := c.Context()
		if ctx == nil {
			ctx = context.Background()
		}
		c.SetContext(context.WithValue(logging.NewContext(ctx, st.base), logStateKey{}, st))
		if !st.json() {
			return inner(c, args)
		}
		c.SetErr(st.lines)
		defer st.lines.Flush()
		return st.logError(inner(c, args))
	}
	return cmd
}

// logError logs a command error as an error record and returns an
// ExitError with the same status and no text, so nothing else prints it.
func (s *logState) logError(err error) error {
	if err == nil {
		return nil
	}
	code := 3
	if exit, ok := errors.AsType[*ExitError](err); ok {
		if exit.Err == nil {
			return err
		}
		code = exit.ExitCode()
	}
	s.lines.Flush()
	s.lines.Logger().Error(err.Error(), slog.Int("exit_code", code))
	return &ExitError{Code: code}
}

// logStateOf returns the command's logState, or a text-format one when the
// command was not set up by withLogging.
func logStateOf(cmd *cobra.Command) *logState {
	if ctx := cmd.Context(); ctx != nil {
		if st, ok := ctx.Value(logStateKey{}).(*logState); ok {
			return st
		}
	}
	return &logState{format: logging.FormatText, raw: cmd.ErrOrStderr(), base: logging.Discard()}
}

// logIDs adds the run id and, when known, the worker id to the records
// the command's status lines become.
func logIDs(cmd *cobra.Command, runID, workerID string) {
	st := logStateOf(cmd)
	if !st.json() {
		return
	}
	var args []any
	if runID != "" {
		args = append(args, logging.KeyRunID, runID)
	}
	if workerID != "" {
		args = append(args, logging.KeyWorkerID, workerID)
	}
	if len(args) > 0 {
		st.lines.With(args...)
	}
}

// workerLogID is the id a worker registers as: the subject of a worker
// token, or --subject for a join token.
func workerLogID(token, subject string, joining bool) string {
	if joining {
		return subject
	}
	if id := controller.TokenWorkerID(token); id != "" {
		return id
	}
	return subject
}

// rawStderr is the command's real stderr, for output that must not become
// log records (an interactive prompt that has no newline).
func rawStderr(cmd *cobra.Command) io.Writer {
	return logStateOf(cmd).raw
}

// blockWriter collects multi-line output (the readable run summary) that
// in json format is one record, msg with the text in a "text" field,
// instead of one record per line. In text format it is stderr itself.
// Call done when the block is written.
func blockWriter(cmd *cobra.Command, msg string) (w io.Writer, done func()) {
	st := logStateOf(cmd)
	if !st.json() {
		return cmd.ErrOrStderr(), func() {}
	}
	var b strings.Builder
	return &b, func() {
		if text := strings.Trim(b.String(), "\n"); text != "" {
			st.lines.Logger().Info(msg, slog.String("text", text))
		}
	}
}

// workerLogArgs are the log flags `local` passes to its worker processes,
// so they log as it does. None in plain text format.
func workerLogArgs(cmd *cobra.Command) []string {
	st := logStateOf(cmd)
	var out []string
	if st.json() {
		out = append(out, "--log-format", string(logging.FormatJSON))
	}
	if st.levelSet {
		out = append(out, "--log-level", levelName(st.level))
	}
	return out
}

func levelName(l slog.Level) string {
	switch {
	case l <= slog.LevelDebug:
		return "debug"
	case l <= slog.LevelInfo:
		return "info"
	case l <= slog.LevelWarn:
		return "warn"
	}
	return "error"
}

// relayWorker copies a local worker process's output to w. In text format
// each line is prefixed with [name], as before. In json format a JSON
// record passes through whole (with worker_id added when missing) and any
// other line becomes a record with worker_id=name.
func relayWorker(w io.Writer, name string, r io.Reader, quiet bool) {
	lw, ok := w.(*logging.LineWriter)
	if !ok {
		prefixLines(w, "["+name+"] ", r, quiet)
		return
	}
	if r == nil {
		return
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if !quiet {
			lw.Relay(sc.Text(), slog.String(logging.KeyWorkerID, name))
		}
	}
	_, _ = io.Copy(io.Discard, r)
}
