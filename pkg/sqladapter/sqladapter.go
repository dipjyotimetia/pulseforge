// Package sqladapter is a pulseforge adapter for any database with a Go
// database/sql driver: PostgreSQL, MySQL, SQL Server, Cloud Spanner,
// CockroachDB, AlloyDB, Aurora, Azure SQL, Snowflake, BigQuery, ClickHouse,
// SQLite and the rest.
//
// The package holds no driver. A small main program imports the drivers it
// needs (which keeps their dependencies out of pulseforge itself), and
// serves New over the adapter.v0 contract with adaptersdk.Serve; the plan
// declares that program as a sidecar adapter. extensions/sql-adapter in
// this repository is one, with the Spanner, pgx and mysql drivers.
//
// Configuration (the adapter's options; dsn normally a secret:// value, so
// it reaches Prepare as a secret and never lands in the plan or evidence):
//
//	driver              database/sql driver name, required
//	dsn                 data source name, required
//	max_open_conns      pool size (default 0: no limit; set it below the
//	                    database's connection limit)
//	max_idle_conns      idle connections kept (default 64, so a load test
//	                    does not reconnect between operations)
//	conn_max_lifetime   e.g. 30m (default: no limit)
//	conn_max_idle_time  e.g. 5m (default: no limit)
//	max_rows            rows a query returns in its captures (default 100)
//	ping                false skips the connection check in Prepare
//
// Kinds (the op's payload is JSON):
//
//	query  {"sql": "...", "args": [...] | {...}, "maxRows": n}
//	       Reads every row. Captures "rows" (up to maxRows, as objects by
//	       column), "row" (the first one) and "count" (all rows read).
//	exec   {"sql": "...", "args": ...}
//	       Captures "rows_affected".
//	tx     {"statements": [{"sql", "args", "query": bool}, ...], "readOnly": bool}
//	       Runs the statements in one transaction and commits it. Captures
//	       "results" (count or rows_affected per statement) and "count".
//
// args is a JSON array (positional: $1, ?, @p1, by driver) or an object
// (named: sql.Named). Numbers without a fraction are int64, others float64.
// Templated values render as strings, so give a templated number its type:
// {"int": "{{0}}"} (also float, bool, string, bytes as base64, time as RFC
// 3339, and {"null": true}).
//
// Timing: the "blocked" phase is the wait for a pooled connection,
// "waiting" runs until the statement returns its first result and
// "receiving" reads the rest; the commit of a tx is the "commit" phase.
// An op's deadline cancels the statement through its context.
package sqladapter

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dipjyotimetia/pulseforge/contracts"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

// Kinds this adapter runs.
const (
	KindQuery = "query"
	KindExec  = "exec"
	KindTx    = "tx"
)

// Error classes on failed outcomes. A Classifier can return its own.
const (
	ClassPayload = "payload"
	ClassConn    = "connection"
	ClassDB      = "db"
	ClassCommit  = "commit"
)

const defaultMaxRows = 100

// Classifier maps a driver error to an error class (for example a Spanner
// ABORTED to "aborted"). Return "" to keep the default class.
type Classifier func(error) string

// Options configures an adapter beyond its plan options.
type Options struct {
	// Name is the adapter's descriptor name (default "pulseforge-sql").
	Name string
	// Drivers, when set, are the only driver names Prepare accepts.
	Drivers []string
	// Classify refines error classes for a driver.
	Classify Classifier
	// Open replaces sql.Open (tests).
	Open func(driver, dsn string) (*sql.DB, error)
}

// Adapter is an adaptersdk.Handler over database/sql.
type Adapter struct {
	opt     Options
	mu      sync.RWMutex
	db      *sql.DB
	maxRows int
}

var _ adaptersdk.Handler = (*Adapter)(nil)

// New returns an adapter. Serve it with adaptersdk.Serve.
func New(opt Options) *Adapter {
	if opt.Name == "" {
		opt.Name = "pulseforge-sql"
	}
	if opt.Open == nil {
		opt.Open = sql.Open
	}
	return &Adapter{opt: opt, maxRows: defaultMaxRows}
}

// Describe offers query, exec and tx.
func (a *Adapter) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name:            a.opt.Name,
		ContractVersion: contracts.Version,
		SessionModel:    "none",
		Kinds: []*adapterv0.OperationKind{
			{Name: KindQuery, InteractionShape: "Call", JsonSchema: `{"type":"object","required":["sql"],"properties":{"sql":{"type":"string"},"args":{},"maxRows":{"type":"integer"}}}`},
			{Name: KindExec, InteractionShape: "Call", JsonSchema: `{"type":"object","required":["sql"],"properties":{"sql":{"type":"string"},"args":{}}}`},
			{Name: KindTx, InteractionShape: "Call", JsonSchema: `{"type":"object","required":["statements"],"properties":{"statements":{"type":"array"},"readOnly":{"type":"boolean"}}}`},
		},
		Limits: map[string]string{
			"credit_window":       "1024",
			"deadline_grace_nano": strconv.FormatInt(adaptersdk.DeadlineGrace.Nanoseconds(), 10),
		},
	}, nil
}

// Validate accepts the kinds Describe offers.
func (a *Adapter) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	var errs []string
	for _, k := range req.GetKinds() {
		switch k.GetName() {
		case KindQuery, KindExec, KindTx:
		default:
			errs = append(errs, "unknown kind "+k.GetName())
		}
	}
	return &adapterv0.ValidateResponse{Ok: len(errs) == 0, Errors: errs}, nil
}

// Prepare opens the pool and, unless ping is false, checks it connects, so
// a wrong DSN or credential stops the run before any load.
func (a *Adapter) Prepare(ctx context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	get := func(k string) string {
		if v, ok := req.GetSecrets()[k]; ok {
			return v
		}
		return req.GetConfig()[k]
	}
	fail := func(format string, args ...any) (*adapterv0.PrepareResponse, error) {
		return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: fmt.Sprintf(format, args...)}, nil
	}
	drv, dsn := strings.TrimSpace(get("driver")), get("dsn")
	if drv == "" || dsn == "" {
		return fail("sql adapter: options driver and dsn are required")
	}
	if len(a.opt.Drivers) > 0 && !slices.Contains(a.opt.Drivers, drv) {
		return fail("sql adapter: driver %q is not built into this adapter (it has %s)", drv, strings.Join(a.opt.Drivers, ", "))
	}
	maxRows := defaultMaxRows
	idle := 64
	var open int
	var life, idleTime time.Duration
	for _, o := range []struct {
		key string
		dst *int
	}{{"max_open_conns", &open}, {"max_idle_conns", &idle}, {"max_rows", &maxRows}} {
		if v := get(o.key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				return fail("sql adapter: %s must be a non-negative integer", o.key)
			}
			*o.dst = n
		}
	}
	for _, o := range []struct {
		key string
		dst *time.Duration
	}{{"conn_max_lifetime", &life}, {"conn_max_idle_time", &idleTime}} {
		if v := get(o.key); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				return fail("sql adapter: %s must be a duration", o.key)
			}
			*o.dst = d
		}
	}
	db, err := a.opt.Open(drv, dsn)
	if err != nil {
		// Never echo the DSN: it holds credentials.
		return fail("sql adapter: open %s: %v", drv, redact(err, dsn))
	}
	db.SetMaxOpenConns(open)
	if open > 0 && idle > open {
		idle = open
	}
	db.SetMaxIdleConns(idle)
	db.SetConnMaxLifetime(life)
	db.SetConnMaxIdleTime(idleTime)
	if get("ping") != "false" {
		if err := db.PingContext(ctx); err != nil {
			_ = db.Close()
			return fail("sql adapter: connect %s: %v", drv, redact(err, dsn))
		}
	}
	a.mu.Lock()
	old := a.db
	a.db, a.maxRows = db, maxRows
	a.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

// Shutdown closes the pool.
func (a *Adapter) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	a.mu.Lock()
	db := a.db
	a.db = nil
	a.mu.Unlock()
	if db != nil {
		_ = db.Close()
	}
	return &adapterv0.ShutdownResponse{}, nil
}

type statement struct {
	SQL     string          `json:"sql"`
	Args    json.RawMessage `json:"args"`
	MaxRows *int            `json:"maxRows"`
	Query   bool            `json:"query"`
}

type txPayload struct {
	Statements []statement `json:"statements"`
	ReadOnly   bool        `json:"readOnly"`
}

// Execute runs one query, exec or tx.
func (a *Adapter) Execute(ctx context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	dispatched := adaptersdk.MonoNano()
	a.mu.RLock()
	db, maxRows := a.db, a.maxRows
	a.mu.RUnlock()
	r := &result{op: op, dispatched: dispatched, phases: map[string]int64{"blocked": 0, "waiting": 0, "receiving": 0}, classify: a.opt.Classify}
	if db == nil {
		return r.fail(ClassConn, errors.New("sql adapter: not prepared")), nil
	}
	r.sent = int64(len(op.GetPayload()))
	switch op.GetKind() {
	case KindQuery, KindExec:
		var st statement
		if err := strictJSON(op.GetPayload(), &st); err != nil || strings.TrimSpace(st.SQL) == "" {
			return r.fail(ClassPayload, payloadErr(err, "sql")), nil
		}
		st.Query = op.GetKind() == KindQuery
		if st.MaxRows != nil {
			maxRows = max(*st.MaxRows, 0)
		}
		conn, err := r.conn(ctx, db)
		if err != nil {
			return r.dbFail(ctx, ClassConn, err)
		}
		defer conn.Close()
		capt, err := r.run(ctx, conn, st, maxRows)
		if err != nil {
			return r.dbFail(ctx, ClassDB, err)
		}
		return r.ok(capt), nil
	case KindTx:
		var p txPayload
		if err := strictJSON(op.GetPayload(), &p); err != nil || len(p.Statements) == 0 {
			return r.fail(ClassPayload, payloadErr(err, "statements")), nil
		}
		conn, err := r.conn(ctx, db)
		if err != nil {
			return r.dbFail(ctx, ClassConn, err)
		}
		defer conn.Close()
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: p.ReadOnly})
		if err != nil {
			return r.dbFail(ctx, ClassDB, err)
		}
		results := make([]map[string]any, 0, len(p.Statements))
		for i, st := range p.Statements {
			if strings.TrimSpace(st.SQL) == "" {
				_ = tx.Rollback()
				return r.fail(ClassPayload, fmt.Errorf("statements[%d]: sql is required", i)), nil
			}
			capt, err := r.run(ctx, tx, st, maxRows)
			if err != nil {
				_ = tx.Rollback()
				return r.dbFail(ctx, ClassDB, fmt.Errorf("statements[%d]: %w", i, err))
			}
			results = append(results, capt)
		}
		t := adaptersdk.MonoNano()
		if err := tx.Commit(); err != nil {
			return r.dbFail(ctx, ClassCommit, err)
		}
		r.phases["commit"] = adaptersdk.MonoNano() - t
		return r.ok(map[string]any{"results": results, "count": len(results)}), nil
	default:
		return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_REJECTED, ErrorMessage: "sql adapter: unknown kind " + op.GetKind()}, nil
	}
}

// querier is a *sql.Conn or a *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type result struct {
	op         *adapterv0.Operation
	dispatched int64
	firstByte  int64
	phases     map[string]int64
	sent, recv int64
	classify   Classifier
}

func (r *result) conn(ctx context.Context, db *sql.DB) (*sql.Conn, error) {
	t := adaptersdk.MonoNano()
	c, err := db.Conn(ctx)
	r.phases["blocked"] += adaptersdk.MonoNano() - t
	return c, err
}

// run executes one statement on q and returns its captures.
func (r *result) run(ctx context.Context, q querier, st statement, maxRows int) (map[string]any, error) {
	args, err := decodeArgs(st.Args)
	if err != nil {
		return nil, err
	}
	t := adaptersdk.MonoNano()
	if !st.Query {
		res, err := q.ExecContext(ctx, st.SQL, args...)
		r.firstResult(t)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			// Some drivers cannot count affected rows; the exec still ran.
			return map[string]any{"rows_affected": nil}, nil
		}
		return map[string]any{"rows_affected": n}, nil
	}
	rows, err := q.QueryContext(ctx, st.SQL, args...)
	r.firstResult(t)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	t = adaptersdk.MonoNano()
	defer func() { r.phases["receiving"] += adaptersdk.MonoNano() - t }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var (
		out   []map[string]any
		count int
	)
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		count++
		row := make(map[string]any, len(cols))
		for i, c := range cols {
			v := jsonValue(vals[i])
			r.recv += approxSize(v)
			if count <= maxRows {
				row[c] = v
			}
		}
		if count <= maxRows {
			out = append(out, row)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	capt := map[string]any{"rows": out, "count": count}
	if len(out) > 0 {
		capt["row"] = out[0]
	}
	if out == nil {
		capt["rows"] = []map[string]any{}
	}
	return capt, nil
}

func (r *result) firstResult(start int64) {
	now := adaptersdk.MonoNano()
	r.phases["waiting"] += now - start
	if r.firstByte == 0 {
		r.firstByte = now
	}
}

func (r *result) ok(capt map[string]any) *adapterv0.Outcome {
	raw, err := json.Marshal(capt)
	if err != nil {
		return r.fail(ClassDB, fmt.Errorf("sql adapter: captures: %w", err))
	}
	return &adapterv0.Outcome{
		OpId: r.op.GetOpId(), Status: adapterv0.Status_OK, CapturesJson: raw,
		DispatchedMonoNano: r.dispatched, FirstByteMonoNano: r.firstByte, CompletedMonoNano: adaptersdk.MonoNano(),
		PhasesNano: r.phases, BytesSent: r.sent, BytesReceived: r.recv,
	}
}

func (r *result) fail(class string, err error) *adapterv0.Outcome {
	if r.classify != nil && class != ClassPayload {
		if c := r.classify(err); c != "" {
			class = c
		}
	}
	return &adapterv0.Outcome{
		OpId: r.op.GetOpId(), Status: adapterv0.Status_ERROR, ErrorClass: class, ErrorMessage: err.Error(),
		DispatchedMonoNano: r.dispatched, FirstByteMonoNano: r.firstByte, CompletedMonoNano: adaptersdk.MonoNano(),
		PhasesNano: r.phases, BytesSent: r.sent, BytesReceived: r.recv,
	}
}

// dbFail reports a failed statement. One cut short by the op's deadline or
// a cancel is returned as the context error, which the SDK reports as
// TIMEOUT or CANCELLED rather than a database error.
func (r *result) dbFail(ctx context.Context, class string, err error) (*adapterv0.Outcome, error) {
	if ctx.Err() != nil {
		return r.fail(class, err), ctx.Err()
	}
	if errors.Is(err, driver.ErrBadConn) {
		class = ClassConn
	}
	return r.fail(class, err), nil
}

func payloadErr(err error, field string) error {
	if err != nil {
		return fmt.Errorf("sql adapter: payload: %w", err)
	}
	return fmt.Errorf("sql adapter: payload needs %s", field)
}

// strictJSON decodes a payload, keeping integers exact. The engine adds a
// "url" field to every op payload; it is ignored.
func strictJSON(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(v)
}

// decodeArgs turns a JSON array into positional args and an object into
// sql.Named args.
func decodeArgs(raw json.RawMessage) ([]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return nil, nil
	}
	var v any
	if err := strictJSON(raw, &v); err != nil {
		return nil, fmt.Errorf("args: %w", err)
	}
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, x := range t {
			a, err := argValue(x)
			if err != nil {
				return nil, fmt.Errorf("args[%d]: %w", i, err)
			}
			out[i] = a
		}
		return out, nil
	case map[string]any:
		names := make([]string, 0, len(t))
		for k := range t {
			names = append(names, k)
		}
		slices.Sort(names)
		out := make([]any, 0, len(t))
		for _, k := range names {
			a, err := argValue(t[k])
			if err != nil {
				return nil, fmt.Errorf("args.%s: %w", k, err)
			}
			out = append(out, sql.Named(k, a))
		}
		return out, nil
	default:
		return nil, errors.New("args must be a JSON array or object")
	}
}

func argValue(x any) (any, error) {
	switch t := x.(type) {
	case nil, string, bool:
		return t, nil
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i, nil
		}
		f, err := t.Float64()
		if err != nil {
			return nil, err
		}
		return f, nil
	case map[string]any:
		return typedArg(t)
	default:
		return nil, errors.New("arguments must be strings, numbers, booleans, null or a typed value such as {\"int\": \"{{0}}\"}")
	}
}

// typedArg reads a typed argument: {"int": v}, {"float": v}, {"bool": v},
// {"string": v}, {"bytes": base64}, {"time": RFC 3339} or {"null": true}.
// Templates render to strings, so a strictly typed database (Spanner,
// PostgreSQL) needs the type spelled out for a templated number.
func typedArg(m map[string]any) (any, error) {
	if len(m) != 1 {
		return nil, errors.New("a typed argument has exactly one of int, float, bool, string, bytes, time, null")
	}
	for k, v := range m {
		text := fmt.Sprint(v)
		if n, ok := v.(json.Number); ok {
			text = n.String()
		}
		switch k {
		case "int":
			return strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		case "float":
			return strconv.ParseFloat(strings.TrimSpace(text), 64)
		case "bool":
			return strconv.ParseBool(strings.TrimSpace(text))
		case "string":
			return text, nil
		case "bytes":
			return base64.StdEncoding.DecodeString(text)
		case "time":
			return time.Parse(time.RFC3339Nano, strings.TrimSpace(text))
		case "null":
			if b, ok := v.(bool); !ok || !b {
				return nil, errors.New(`a null argument is written {"null": true}`)
			}
			return nil, nil
		default:
			return nil, fmt.Errorf("unknown argument type %q", k)
		}
	}
	return nil, nil
}

// jsonValue makes a scanned column value JSON-friendly: text for bytes
// (base64 when not UTF-8), RFC 3339 for times, and a driver.Valuer's value.
func jsonValue(v any) any {
	switch t := v.(type) {
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			// JSON has no NaN or infinity: send the database's value as text.
			return strconv.FormatFloat(t, 'g', -1, 64)
		}
		return t
	case float32:
		return jsonValue(float64(t))
	case nil, bool, int64, string, int, int32, uint64:
		return t
	case []byte:
		if utf8.Valid(t) {
			return string(t)
		}
		return base64.StdEncoding.EncodeToString(t)
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano)
	case driver.Valuer:
		dv, err := t.Value()
		if err == nil {
			if _, same := dv.(driver.Valuer); !same {
				return jsonValue(dv)
			}
		}
	}
	if _, err := json.Marshal(v); err == nil {
		return v
	}
	return fmt.Sprint(v)
}

func approxSize(v any) int64 {
	switch t := v.(type) {
	case nil:
		return 0
	case string:
		return int64(len(t))
	case bool:
		return 1
	default:
		return 8
	}
}

// redact removes the DSN from a driver error, which some drivers echo.
func redact(err error, dsn string) string {
	msg := err.Error()
	if dsn != "" {
		msg = strings.ReplaceAll(msg, dsn, "<dsn>")
	}
	return msg
}
