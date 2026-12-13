package sqladapter

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// fakeDB is a database/sql driver for tests. Statements:
//
//	SELECT ROWS n   returns n rows (id, name)
//	SELECT ARGS     returns one row with each argument as a column a0.. or by name
//	SLEEP           blocks until the context ends
//	FAIL            fails
//	INSERT ...      affects 1 row
type fakeDB struct {
	mu        sync.Mutex
	commits   int
	rollbacks int
	readOnly  bool
	opens     int
}

func (d *fakeDB) Open(string) (driver.Conn, error) {
	d.mu.Lock()
	d.opens++
	d.mu.Unlock()
	return &fakeConn{db: d}, nil
}

type fakeConn struct{ db *fakeDB }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return &fakeTx{db: c.db}, nil }
func (c *fakeConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.db.mu.Lock()
	c.db.readOnly = opts.ReadOnly
	c.db.mu.Unlock()
	return &fakeTx{db: c.db}, nil
}
func (c *fakeConn) Ping(context.Context) error { return nil }

func (c *fakeConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	switch {
	case q == "SLEEP":
		<-ctx.Done()
		return nil, ctx.Err()
	case q == "FAIL":
		return nil, errors.New("boom")
	case strings.HasPrefix(q, "SELECT ROWS "):
		var n int
		_ = json.Unmarshal([]byte(strings.TrimPrefix(q, "SELECT ROWS ")), &n)
		return &fakeRows{cols: []string{"id", "name"}, n: n}, nil
	case q == "SELECT ARGS":
		cols := make([]string, len(args))
		vals := make([]driver.Value, len(args))
		for i, a := range args {
			cols[i] = a.Name
			if cols[i] == "" {
				cols[i] = "a" + string(rune('0'+i))
			}
			vals[i] = a.Value
		}
		return &fakeRows{cols: cols, fixed: vals, n: 1}, nil
	}
	return nil, errors.New("unknown query " + q)
}

func (c *fakeConn) ExecContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	switch {
	case q == "SLEEP":
		<-ctx.Done()
		return nil, ctx.Err()
	case q == "FAIL":
		return nil, errors.New("boom")
	case strings.HasPrefix(q, "INSERT"):
		return driver.RowsAffected(1), nil
	}
	return nil, errors.New("unknown exec " + q)
}

type fakeTx struct{ db *fakeDB }

func (t *fakeTx) Commit() error {
	t.db.mu.Lock()
	t.db.commits++
	t.db.mu.Unlock()
	return nil
}

func (t *fakeTx) Rollback() error {
	t.db.mu.Lock()
	t.db.rollbacks++
	t.db.mu.Unlock()
	return nil
}

type fakeRows struct {
	cols  []string
	fixed []driver.Value
	n, i  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= r.n {
		return io.EOF
	}
	r.i++
	if r.fixed != nil {
		copy(dest, r.fixed)
		return nil
	}
	dest[0] = int64(r.i)
	dest[1] = []byte("name-" + string(rune('0'+r.i%10)))
	return nil
}

func newPrepared(t *testing.T, config map[string]string) (*Adapter, *fakeDB) {
	t.Helper()
	db := &fakeDB{}
	a := New(Options{Open: func(string, string) (*sql.DB, error) {
		return sql.OpenDB(connector{db}), nil
	}})
	cfg := map[string]string{"driver": "fake"}
	maps.Copy(cfg, config)
	resp, err := a.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: cfg, Secrets: map[string]string{"dsn": "user:pw@fake"}})
	if err != nil || !resp.GetReady() {
		t.Fatalf("prepare: %v %s", err, resp.GetErrorMessage())
	}
	t.Cleanup(func() { _, _ = a.Shutdown(context.Background(), nil) })
	return a, db
}

type connector struct{ db *fakeDB }

func (c connector) Connect(context.Context) (driver.Conn, error) { return c.db.Open("") }
func (c connector) Driver() driver.Driver                        { return c.db }

func exec(t *testing.T, a *Adapter, kind, payload string) (*adapterv0.Outcome, error) {
	t.Helper()
	return a.Execute(t.Context(), &adapterv0.Operation{OpId: 7, Kind: kind, Payload: []byte(payload)})
}

func captures(t *testing.T, out *adapterv0.Outcome) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(out.GetCapturesJson(), &m); err != nil {
		t.Fatalf("captures %q: %v", out.GetCapturesJson(), err)
	}
	return m
}

func TestQueryReadsEveryRowAndCapsCaptures(t *testing.T) {
	a, _ := newPrepared(t, map[string]string{"max_rows": "2"})
	out, err := exec(t, a, KindQuery, `{"url":"","sql":"SELECT ROWS 5"}`)
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("query: %v %v %s", err, out.GetStatus(), out.GetErrorMessage())
	}
	c := captures(t, out)
	if c["count"] != float64(5) {
		t.Fatalf("count = %v, want 5 (every row is read)", c["count"])
	}
	if rows := c["rows"].([]any); len(rows) != 2 {
		t.Fatalf("rows = %d, want max_rows 2", len(rows))
	}
	if row := c["row"].(map[string]any); row["id"] != float64(1) || row["name"] != "name-1" {
		t.Fatalf("row = %v", row)
	}
	for _, p := range []string{"blocked", "waiting", "receiving"} {
		if _, ok := out.GetPhasesNano()[p]; !ok {
			t.Fatalf("phase %s missing: %v", p, out.GetPhasesNano())
		}
	}
	if out.GetFirstByteMonoNano() == 0 || out.GetBytesReceived() == 0 {
		t.Fatalf("first byte %d, bytes %d", out.GetFirstByteMonoNano(), out.GetBytesReceived())
	}
	// maxRows on the op wins over the adapter's.
	out, _ = exec(t, a, KindQuery, `{"sql":"SELECT ROWS 5","maxRows":0}`)
	if c := captures(t, out); len(c["rows"].([]any)) != 0 || c["count"] != float64(5) {
		t.Fatalf("maxRows 0: %v", c)
	}
}

func TestArgsPositionalNamedAndTyped(t *testing.T) {
	a, _ := newPrepared(t, nil)
	out, _ := exec(t, a, KindQuery, `{"sql":"SELECT ARGS","args":["x", 42, 1.5, true, null, {"int":"7"}, {"float":"2.5"}, {"bool":"false"}]}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	row := captures(t, out)["row"].(map[string]any)
	want := map[string]any{"a0": "x", "a1": float64(42), "a2": 1.5, "a3": true, "a4": nil, "a5": float64(7), "a6": 2.5, "a7": false}
	for k, v := range want {
		if row[k] != v {
			t.Fatalf("%s = %#v, want %#v (row %v)", k, row[k], v, row)
		}
	}
	out, _ = exec(t, a, KindQuery, `{"sql":"SELECT ARGS","args":{"id":{"int":"9"},"name":"n"}}`)
	row = captures(t, out)["row"].(map[string]any)
	if row["id"] != float64(9) || row["name"] != "n" {
		t.Fatalf("named args: %v", row)
	}
	out, _ = exec(t, a, KindQuery, `{"sql":"SELECT ARGS","args":[{"int":"nope"}]}`)
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("bad typed arg: %v", out.GetStatus())
	}
}

func TestExecAndErrors(t *testing.T) {
	a, _ := newPrepared(t, nil)
	out, _ := exec(t, a, KindExec, `{"sql":"INSERT x"}`)
	if c := captures(t, out); c["rows_affected"] != float64(1) {
		t.Fatalf("exec: %v", c)
	}
	out, _ = exec(t, a, KindExec, `{"sql":"FAIL"}`)
	if out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != ClassDB {
		t.Fatalf("failed exec: %v %q", out.GetStatus(), out.GetErrorClass())
	}
	out, _ = exec(t, a, KindQuery, `{"args":[]}`)
	if out.GetErrorClass() != ClassPayload {
		t.Fatalf("no sql: %q", out.GetErrorClass())
	}
	out, _ = exec(t, a, "drop", `{}`)
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("unknown kind: %v", out.GetStatus())
	}
}

func TestClassifierRefinesErrors(t *testing.T) {
	db := &fakeDB{}
	a := New(Options{
		Open:     func(string, string) (*sql.DB, error) { return sql.OpenDB(connector{db}), nil },
		Classify: func(err error) string { return "aborted" },
	})
	if _, err := a.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: map[string]string{"driver": "fake", "dsn": "x"}}); err != nil {
		t.Fatal(err)
	}
	out, _ := exec(t, a, KindExec, `{"sql":"FAIL"}`)
	if out.GetErrorClass() != "aborted" {
		t.Fatalf("class %q", out.GetErrorClass())
	}
}

func TestDeadlineEndsStatementAsContextError(t *testing.T) {
	a, _ := newPrepared(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := a.Execute(ctx, &adapterv0.Operation{OpId: 1, Kind: KindQuery, Payload: []byte(`{"sql":"SLEEP"}`)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the deadline (the SDK reports TIMEOUT)", err)
	}
}

func TestTxCommitsAndRollsBack(t *testing.T) {
	a, db := newPrepared(t, nil)
	out, _ := exec(t, a, KindTx, `{"readOnly":true,"statements":[{"sql":"INSERT a"},{"sql":"SELECT ROWS 3","query":true}]}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	c := captures(t, out)
	res := c["results"].([]any)
	if c["count"] != float64(2) || res[0].(map[string]any)["rows_affected"] != float64(1) || res[1].(map[string]any)["count"] != float64(3) {
		t.Fatalf("tx captures: %v", c)
	}
	if _, ok := out.GetPhasesNano()["commit"]; !ok || db.commits != 1 || !db.readOnly {
		t.Fatalf("commit phase %v, commits %d, readOnly %v", out.GetPhasesNano(), db.commits, db.readOnly)
	}
	out, _ = exec(t, a, KindTx, `{"statements":[{"sql":"INSERT a"},{"sql":"FAIL"}]}`)
	if out.GetStatus() != adapterv0.Status_ERROR || db.rollbacks != 1 || db.commits != 1 {
		t.Fatalf("failed tx: %v rollbacks %d commits %d", out.GetStatus(), db.rollbacks, db.commits)
	}
}

func TestPrepareChecksConfigAndNeverEchoesTheDSN(t *testing.T) {
	a := New(Options{Drivers: []string{"pgx"}})
	resp, _ := a.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: map[string]string{"driver": "pgx"}})
	if resp.GetReady() {
		t.Fatal("prepared without a dsn")
	}
	resp, _ = a.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: map[string]string{"driver": "mysql", "dsn": "x"}})
	if resp.GetReady() || !strings.Contains(resp.GetErrorMessage(), "not built into") {
		t.Fatalf("driver not built in: %q", resp.GetErrorMessage())
	}
	const dsn = "postgres://admin:hunter2@db/x"
	b := New(Options{Open: func(string, string) (*sql.DB, error) { return nil, errors.New("bad dsn " + dsn) }})
	resp, _ = b.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: map[string]string{"driver": "pgx"}, Secrets: map[string]string{"dsn": dsn}})
	if resp.GetReady() || strings.Contains(resp.GetErrorMessage(), "hunter2") {
		t.Fatalf("error leaks the dsn: %q", resp.GetErrorMessage())
	}
	resp, _ = b.Prepare(t.Context(), &adapterv0.PrepareRequest{Config: map[string]string{"driver": "pgx", "dsn": "x", "max_open_conns": "-1"}})
	if resp.GetReady() {
		t.Fatal("negative pool size accepted")
	}
}

func TestNotPreparedFailsCleanly(t *testing.T) {
	a := New(Options{})
	out, err := exec(t, a, KindQuery, `{"sql":"SELECT 1"}`)
	if err != nil || out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != ClassConn {
		t.Fatalf("%v %v %q", err, out.GetStatus(), out.GetErrorClass())
	}
}

func TestJSONValueOddTypes(t *testing.T) {
	for in, want := range map[float64]any{math.NaN(): "NaN", math.Inf(1): "+Inf", 1.5: 1.5} {
		if got := jsonValue(in); got != want {
			t.Fatalf("jsonValue(%v) = %#v, want %#v", in, got, want)
		}
	}
	if got := jsonValue([]byte{0xff, 0x00}); got != "/wA=" {
		t.Fatalf("binary bytes = %#v, want base64", got)
	}
	if _, err := typedArg(map[string]any{"null": false}); err == nil {
		t.Fatal(`{"null": false} was taken as NULL`)
	}
}
