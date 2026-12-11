package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// records parses one JSON object per line.
func records(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line is not JSON: %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func TestParseFormatAndLevel(t *testing.T) {
	for in, want := range map[string]Format{"": FormatText, "text": FormatText, "JSON": FormatJSON, " json ": FormatJSON} {
		got, err := ParseFormat(in)
		if err != nil || got != want {
			t.Errorf("ParseFormat(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseFormat("yaml"); err == nil {
		t.Error("ParseFormat(yaml) should fail")
	}
	for in, want := range map[string]slog.Level{"": slog.LevelInfo, "debug": slog.LevelDebug, "INFO": slog.LevelInfo, "warn": slog.LevelWarn, "warning": slog.LevelWarn, "error": slog.LevelError} {
		got, err := ParseLevel(in)
		if err != nil || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseLevel("trace"); err == nil {
		t.Error("ParseLevel(trace) should fail")
	}
}

func TestNewJSONLevelAndFields(t *testing.T) {
	var buf bytes.Buffer
	l := New(Options{Format: FormatJSON, Level: slog.LevelWarn, Writer: &buf}).With(KeyComponent, ComponentController, KeyRunID, "r1")
	l.Info("dropped")
	Event(l, slog.LevelWarn, "worker.lost", "worker lost", slog.String(KeyWorkerID, "w1"), Millis("lease_ttl_ms", 1500*time.Millisecond))
	recs := records(t, buf.String())
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1: %s", len(recs), buf.String())
	}
	r := recs[0]
	for k, want := range map[string]any{"level": "WARN", "msg": "worker lost", "component": "controller", "run_id": "r1", "worker_id": "w1", "event": "worker.lost", "lease_ttl_ms": 1500.0} {
		if r[k] != want {
			t.Errorf("%s = %v, want %v", k, r[k], want)
		}
	}
	if _, ok := r["time"]; !ok {
		t.Error("record has no time")
	}
}

func TestNewTextIsKeyValue(t *testing.T) {
	var buf bytes.Buffer
	New(Options{Writer: &buf, Level: slog.LevelDebug}).Debug("hello", KeyRunID, "r1")
	if got := buf.String(); !strings.Contains(got, "level=DEBUG") || !strings.Contains(got, "msg=hello") || !strings.Contains(got, "run_id=r1") {
		t.Fatalf("text record %q", got)
	}
}

func TestContextAndDiscard(t *testing.T) {
	var noCtx context.Context
	if FromContext(context.Background()) == nil || FromContext(noCtx) == nil {
		t.Fatal("FromContext must never return nil")
	}
	if FromContext(context.Background()).Enabled(context.Background(), slog.LevelError) {
		t.Fatal("the default logger must discard")
	}
	var buf bytes.Buffer
	l := New(Options{Format: FormatJSON, Writer: &buf})
	FromContext(NewContext(context.Background(), l)).Info("x")
	if len(records(t, buf.String())) != 1 {
		t.Fatal("logger from context did not write")
	}
	Event(nil, slog.LevelError, "e", "m") // must not panic
}

func TestRedaction(t *testing.T) {
	tok := "worker:w1:" + strings.Repeat("ab", 32)
	scoped := "join:0123456789abcdef|run|1700000000:" + strings.Repeat("0f", 32)
	var buf bytes.Buffer
	l := New(Options{Format: FormatJSON, Writer: &buf})
	l.Info("dashboard (paste this viewer token: "+tok+")",
		slog.String("token", "anything"),
		slog.String("session_token", "x"),
		slog.String("note", "header Bearer abc.def"),
		slog.Any("err", errors.New("refused "+scoped)),
		slog.String("worker_id", "w1"),
	)
	out := buf.String()
	for _, secret := range []string{tok, scoped, strings.Repeat("ab", 32), "anything", "abc.def"} {
		if strings.Contains(out, secret) {
			t.Errorf("record leaks %q: %s", secret, out)
		}
	}
	r := records(t, out)[0]
	if r["worker_id"] != "w1" || r["token"] != Redacted || r["session_token"] != Redacted {
		t.Errorf("record %v", r)
	}
	if !strings.Contains(r["msg"].(string), Redacted) {
		t.Errorf("msg not redacted: %v", r["msg"])
	}
	if Redact("plain text: no tokens here") != "plain text: no tokens here" {
		t.Error("Redact changed plain text")
	}
}

func TestLineWriter(t *testing.T) {
	var buf bytes.Buffer
	raw := SyncWriter(&buf)
	lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: raw}).With(KeyComponent, ComponentRun), raw)
	_, _ = lw.Write([]byte("warning: --max-arrivals stops early\nmetrics: http://127.0.0.1:1/metrics\n\npart"))
	_, _ = lw.Write([]byte("ial line\r\x1b[K\nWARNING: listens WITHOUT TLS\nerror: boom\n"))
	lw.With(KeyRunID, "r9")
	_, _ = lw.Write([]byte("no newline"))
	lw.Flush()
	recs := records(t, buf.String())
	want := []struct{ level, msg string }{
		{"WARN", "--max-arrivals stops early"},
		{"INFO", "metrics: http://127.0.0.1:1/metrics"},
		{"INFO", "partial line"},
		{"WARN", "listens WITHOUT TLS"},
		{"ERROR", "boom"},
		{"INFO", "no newline"},
	}
	if len(recs) != len(want) {
		t.Fatalf("got %d records, want %d: %s", len(recs), len(want), buf.String())
	}
	for i, w := range want {
		if recs[i]["level"] != w.level || recs[i]["msg"] != w.msg || recs[i]["component"] != "run" {
			t.Errorf("record %d = %v, want %s %q", i, recs[i], w.level, w.msg)
		}
	}
	if recs[5]["run_id"] != "r9" || recs[4]["run_id"] != nil {
		t.Errorf("run_id: %v / %v", recs[5]["run_id"], recs[4]["run_id"])
	}
}

func TestLineWriterLongLine(t *testing.T) {
	var buf bytes.Buffer
	lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: &buf}), nil)
	_, _ = lw.Write([]byte(strings.Repeat("x", maxLine+10)))
	lw.Flush()
	if n := len(records(t, buf.String())); n != 2 {
		t.Fatalf("a line over %d bytes should log in 2 pieces, got %d", maxLine, n)
	}
}

func TestLineWriterRelay(t *testing.T) {
	var buf bytes.Buffer
	raw := SyncWriter(&buf)
	lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: raw}).With(KeyComponent, ComponentLocal), raw)
	id := slog.String(KeyWorkerID, "local-1")
	lw.Relay(`{"time":"t","level":"INFO","msg":"registered","component":"worker","worker_id":"w9"}`, id)
	lw.Relay(`{"msg":"no id"}`, id)
	lw.Relay(`{}`, id)
	lw.Relay("plain worker line", id)
	lw.Relay(`{"msg":"token worker:w1:`+strings.Repeat("cd", 32)+`"}`, id)
	recs := records(t, buf.String())
	if len(recs) != 5 {
		t.Fatalf("got %d records: %s", len(recs), buf.String())
	}
	if recs[0]["worker_id"] != "w9" || recs[0]["component"] != "worker" {
		t.Errorf("a record that has worker_id keeps it: %v", recs[0])
	}
	if recs[1]["worker_id"] != "local-1" || recs[2]["worker_id"] != "local-1" {
		t.Errorf("worker_id not added: %v %v", recs[1], recs[2])
	}
	if recs[3]["msg"] != "plain worker line" || recs[3]["worker_id"] != "local-1" || recs[3]["component"] != "local" {
		t.Errorf("plain line: %v", recs[3])
	}
	if strings.Contains(buf.String(), strings.Repeat("cd", 32)) {
		t.Error("relayed record leaks a token")
	}
}

func TestLineWriterConcurrent(t *testing.T) {
	var buf bytes.Buffer
	raw := SyncWriter(&buf)
	lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: raw}), raw)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				_, _ = lw.Write([]byte("status line\n"))
				lw.Relay(`{"msg":"relayed"}`)
			}
		})
	}
	wg.Wait()
	if n := len(records(t, buf.String())); n != 800 {
		t.Fatalf("got %d records, want 800", n)
	}
}
