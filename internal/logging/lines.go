package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
)

// maxLine bounds a line LineWriter buffers; a longer one is logged in
// pieces.
const maxLine = 64 << 10

// ansiRe matches terminal escape sequences (colors, erase line).
var ansiRe = regexp.MustCompile("\x1b\\[[0-9;?]*[A-Za-z]")

// LineWriter turns text written to it into log records, one per line, so
// code that prints human status lines (fmt.Fprintf to a status writer) logs
// structured records without changing. A line that starts with "warning: "
// or "WARNING: " becomes a warn record and one that starts with "error: " an
// error record, without the prefix; every other line is an info record.
// The line is the record's message. Blank lines are dropped.
//
// It is safe for concurrent use. Call Flush when done to log a last line
// that has no newline.
type LineWriter struct {
	mu     sync.Mutex
	buf    []byte
	logger *slog.Logger
	raw    io.Writer
}

// NewLineWriter returns a LineWriter that logs to l. raw, when not nil, is
// where l's handler writes (wrapped in SyncWriter); Relay copies JSON
// lines to it as they are.
func NewLineWriter(l *slog.Logger, raw io.Writer) *LineWriter {
	return &LineWriter{logger: OrDiscard(l), raw: raw}
}

// Logger returns the logger lines go to.
func (w *LineWriter) Logger() *slog.Logger {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.logger
}

// With adds attributes to every later record, for ids learnt after the
// writer was made (the run id once the plan is compiled, say).
func (w *LineWriter) With(args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.logger = w.logger.With(args...)
}

// Write logs every complete line in p and keeps the rest for the next call.
func (w *LineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.emitLocked(string(w.buf[:i]))
		w.buf = w.buf[i+1:]
	}
	for len(w.buf) > maxLine {
		w.emitLocked(string(w.buf[:maxLine]))
		w.buf = w.buf[maxLine:]
	}
	if len(w.buf) == 0 {
		w.buf = nil
	}
	return len(p), nil
}

// Flush logs a pending partial line.
func (w *LineWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) > 0 {
		w.emitLocked(string(w.buf))
		w.buf = nil
	}
}

// Relay logs line from another process. A line that is already a JSON
// object (a record from a PulseForge process logging JSON) is copied to
// the raw writer whole, with any of attrs it lacks appended; any other
// line is logged as Write would, with attrs.
func (w *LineWriter) Relay(line string, attrs ...slog.Attr) {
	line = strings.TrimRight(line, "\r\n")
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.raw != nil {
		if out, ok := mergeJSON(line, attrs); ok {
			_, _ = io.WriteString(w.raw, Redact(out)+"\n")
			return
		}
	}
	w.emitLocked(line, attrs...)
}

// mergeJSON reports whether line is one JSON object and returns it with
// the attrs whose keys it lacks appended.
func mergeJSON(line string, attrs []slog.Attr) (string, bool) {
	t := strings.TrimSpace(line)
	if !strings.HasPrefix(t, "{") || !strings.HasSuffix(t, "}") {
		return "", false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(t), &obj); err != nil {
		return "", false
	}
	var extra strings.Builder
	for _, a := range attrs {
		if _, ok := obj[a.Key]; ok {
			continue
		}
		k, kerr := json.Marshal(a.Key)
		v, verr := json.Marshal(a.Value.Any())
		if kerr != nil || verr != nil {
			continue
		}
		extra.WriteByte(',')
		extra.Write(k)
		extra.WriteByte(':')
		extra.Write(v)
	}
	if extra.Len() == 0 {
		return t, true
	}
	body := strings.TrimSpace(t[:len(t)-1])
	if body == "{" {
		return "{" + extra.String()[1:] + "}", true
	}
	return body + extra.String() + "}", true
}

func (w *LineWriter) emitLocked(line string, attrs ...slog.Attr) {
	line = cleanLine(line)
	if line == "" {
		return
	}
	level, msg := lineLevel(line)
	w.logger.LogAttrs(context.Background(), level, msg, attrs...)
}

// cleanLine drops terminal escapes, carriage returns and trailing space.
func cleanLine(s string) string {
	if strings.IndexByte(s, 0x1b) >= 0 {
		s = ansiRe.ReplaceAllString(s, "")
	}
	if i := strings.LastIndexByte(s, '\r'); i >= 0 {
		// A terminal redraw: only the text after the last \r shows.
		if rest := s[i+1:]; strings.TrimSpace(rest) != "" {
			s = rest
		} else {
			s = s[:i]
		}
		s = strings.ReplaceAll(s, "\r", "")
	}
	return strings.TrimRight(s, " \t")
}

// lineLevel maps a status line's prefix to a level and strips it.
func lineLevel(line string) (slog.Level, string) {
	for _, p := range []struct {
		prefix string
		level  slog.Level
	}{
		{"warning: ", slog.LevelWarn},
		{"WARNING: ", slog.LevelWarn},
		{"error: ", slog.LevelError},
		{"ERROR: ", slog.LevelError},
	} {
		if rest, ok := strings.CutPrefix(line, p.prefix); ok {
			return p.level, rest
		}
	}
	return slog.LevelInfo, line
}
