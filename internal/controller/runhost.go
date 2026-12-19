package controller

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// A Host is a multi-run controller (`typhon controller serve`, ADR-030):
// one listener in front of many runs, each an unchanged single-run
// Manager with its own plan, run id, secret, tokens, evidence directory
// and worker fleet.
//
// Isolation rests on credentials, not on trust in the caller. Every run
// gets a random secret of its own at admission, and every token it hands
// out (join, viewer, operator, and the worker tokens its Manager mints at
// registration) is scoped to its run id and signed with that secret. A
// WorkerControl call or a status read is routed by the run its token
// names, and that run's Manager checks the token against its own secret;
// a token of run A presented to run B (by naming B in the token, or B in
// the request) fails one of the two checks. The admin token, signed with
// the Host's own secret, admits, lists and cancels runs, and is good on
// no run's WorkerControl.
//
// Admission is fail-closed against the Host's limits: concurrent runs,
// workers per run, and two budgets that each run reserves in full while it
// is in progress (memory: its upload buffers and worker state; evidence:
// workers times the upload limit). A run that does not fit is refused
// (ResourceExhausted); nothing is queued.
//
// Each admitted run is driven unattended, as `controller --auto` drives
// one: wait for its workers (or a quorum), start, wait for the hard end
// and the uploads, finish. Its verdict is the single-run verdict: the Host
// adds no tolerance. Finished runs stay listed (and their evidence stays
// on disk) until the retention limits drop them from memory.
type Host struct {
	opts HostOptions
	now  func() time.Time
	log  *slog.Logger

	mu        sync.Mutex
	runs      map[string]*hostedRun
	memUsed   uint64
	evUsed    uint64
	admitted  uint64
	refused   map[string]uint64
	stopped   bool
	servers   map[*http.Server]struct{}
	drivers   sync.WaitGroup
	janitor   chan struct{}
	janitorWG sync.WaitGroup
}

// HostOptions configures a Host. Zero values take the defaults named.
type HostOptions struct {
	// Secret signs and checks the admin token (role operator, no run
	// scope). Required, at least MinSecretBytes.
	Secret string
	// Dir is the evidence root: each run writes <Dir>/<evidence id>/ (a
	// strict run <Dir>/<execution id>/), as a single-run controller does.
	// Required.
	Dir string
	// StateDir holds the submitted plans while their runs are retained.
	// Empty uses <Dir>/.typhon-serve.
	StateDir string
	// MaxRuns caps runs in progress (admitted and not yet finished). Zero
	// uses DefaultHostMaxRuns.
	MaxRuns int
	// MaxWorkersPerRun caps one run's worker slots, and its Manager refuses
	// registrations past it. Zero uses DefaultHostMaxWorkersPerRun.
	MaxWorkersPerRun int
	// MemoryBudgetBytes is the memory every run in progress reserves from
	// in total (see RunMemoryReservation). Zero uses
	// DefaultHostMemoryBudget.
	MemoryBudgetBytes uint64
	// EvidenceBudgetBytes, when positive, caps the evidence the runs in
	// progress may write in total, counted as workers times the upload
	// limit of each. Zero does not cap it.
	EvidenceBudgetBytes uint64
	// RetainFinished is how many finished runs stay listed, and RetainFor
	// for how long; the older are dropped from memory (their evidence stays
	// on disk). Zero uses DefaultHostRetainFinished and
	// DefaultHostRetainFor.
	RetainFinished int
	RetainFor      time.Duration
	// MaxPlanBytes caps a submitted plan's files in total. Zero uses
	// DefaultHostMaxPlanBytes.
	MaxPlanBytes int
	// TLS serves HTTPS; nil serves plaintext (HTTP/1.1 and h2c).
	TLS *tls.Config
	// MetricsToken, when set, is a bearer token that may scrape GET
	// /metrics besides the admin token. /metrics names every team's runs,
	// so it is never open.
	MetricsToken string
	// Per-run settings, as on a single-run controller.
	EngineVersion        string
	MaxUploadBytes       int
	MaxConcurrentUploads int
	MaxBundleBytes       uint64
	MaxBundleSeries      int
	LeaseTTL             time.Duration
	MaxClockSkew         time.Duration
	SharedUploadDir      string
	LiveSteps            int
	Limits               Limits
	// Compile turns the plan files under dir into a plan, and for a
	// strict run (strict set) the digest of the data files they read.
	// Required; the CLI passes the compiler.
	Compile func(dir string, scenarios []string, strict bool) (*planv0.Plan, []byte, error)
	// ParseGates parses CreateRunRequest.gates (controller --gate). Nil
	// refuses any gate override.
	ParseGates func([]string) (map[string]verdict.Gate, error)
	// Logger receives the Host's and every run's events.
	Logger *slog.Logger
	// Now is the Host's clock. Nil uses time.Now.
	Now func() time.Time
	// Poll is how often a run's driver looks at its progress and ticks
	// its Manager. Zero uses 200ms.
	Poll time.Duration
}

// Host defaults.
const (
	DefaultHostMaxRuns          = 16
	DefaultHostMaxWorkersPerRun = 1000
	DefaultHostMemoryBudget     = 8 << 30
	DefaultHostRetainFinished   = 100
	DefaultHostRetainFor        = 24 * time.Hour
	DefaultHostMaxPlanBytes     = 64 << 20
	// DefaultHostUploadsPerRun is how many uploads one hosted run reads at
	// once unless MaxConcurrentUploads says otherwise. A single-run
	// controller defaults to one per CPU; a Host shares its memory between
	// runs, so each holds fewer bundles at once.
	DefaultHostUploadsPerRun = 2
	// hostRunBaseBytes is what a run reserves besides its upload buffers:
	// the merge at Finish, its plan and live views.
	hostRunBaseBytes = 64 << 20
	// hostWorkerStateBytes is what a run reserves per worker slot: the
	// worker's state, inbox and live progress.
	hostWorkerStateBytes = 256 << 10
	// hostCancelGrace bounds how long a cancelled run waits for its
	// workers' uploads before it is finished partially.
	hostCancelGrace = 30 * time.Second
	// hostMaxFiles caps the files of one submitted plan.
	hostMaxFiles = 1000
)

// hostedRun is one run of a Host.
type hostedRun struct {
	id, evidenceID, team, execID string
	mgr                          *Manager
	handler                      http.Handler
	workers                      int
	minWorkers                   int
	registerTimeout, finishGrace time.Duration
	planDir                      string
	created                      time.Time
	memRes, evRes                uint64
	cancel                       chan struct{}
	cancelOnce                   sync.Once
	done                         chan struct{}

	// Guarded by Host.mu.
	finished time.Time
	errMsg   string
}

var hostOperator = Identity{Role: RoleOperator, Subject: "serve"}

// NewHost checks opts and returns a Host with no runs.
func NewHost(opts HostOptions) (*Host, error) {
	if err := CheckSecret(opts.Secret); err != nil {
		return nil, fmt.Errorf("controller: %w", err)
	}
	if opts.Dir == "" {
		return nil, errors.New("controller: serve needs an evidence directory")
	}
	if opts.Compile == nil {
		return nil, errors.New("controller: serve needs a plan compiler")
	}
	if opts.StateDir == "" {
		opts.StateDir = filepath.Join(opts.Dir, ".typhon-serve")
	}
	if opts.MaxRuns <= 0 {
		opts.MaxRuns = DefaultHostMaxRuns
	}
	if opts.MaxWorkersPerRun <= 0 {
		opts.MaxWorkersPerRun = DefaultHostMaxWorkersPerRun
	}
	if opts.MemoryBudgetBytes == 0 {
		opts.MemoryBudgetBytes = DefaultHostMemoryBudget
	}
	if opts.RetainFinished <= 0 {
		opts.RetainFinished = DefaultHostRetainFinished
	}
	if opts.RetainFor <= 0 {
		opts.RetainFor = DefaultHostRetainFor
	}
	if opts.MaxPlanBytes <= 0 {
		opts.MaxPlanBytes = DefaultHostMaxPlanBytes
	}
	if opts.MaxUploadBytes <= 0 {
		opts.MaxUploadBytes = DefaultMaxUploadBytes
	}
	if opts.MaxConcurrentUploads <= 0 {
		opts.MaxConcurrentUploads = DefaultHostUploadsPerRun
	}
	if opts.Poll <= 0 {
		opts.Poll = 200 * time.Millisecond
	}
	if err := os.MkdirAll(filepath.Join(opts.StateDir, "plans"), 0o700); err != nil {
		return nil, fmt.Errorf("controller: serve state: %w", err)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	h := &Host{
		opts:    opts,
		now:     now,
		log:     logging.OrDiscard(opts.Logger).With(logging.KeyComponent, logging.ComponentController),
		runs:    make(map[string]*hostedRun),
		refused: make(map[string]uint64),
		servers: make(map[*http.Server]struct{}),
		janitor: make(chan struct{}),
	}
	h.janitorWG.Go(h.sweep)
	return h, nil
}

// RunMemoryReservation is what a hosted run of the given worker count
// reserves from the Host's memory budget: its upload buffers (uploads read
// at once times the upload limit), a fixed share for its merge and live
// views, and a share per worker slot.
func RunMemoryReservation(workers, uploads, maxUpload int) uint64 {
	return uint64(uploads)*uint64(maxUpload) + hostRunBaseBytes + uint64(workers)*hostWorkerStateBytes
}

// CreateRun admits a run. See RunAdmin.CreateRun.
func (h *Host) CreateRun(req *workerv0.CreateRunRequest) (*workerv0.CreateRunResponse, error) {
	if req == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, ("missing request"))
	}
	workers := int(req.GetWorkers())
	switch {
	case workers < 1:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "workers must be at least 1")
	case workers > h.opts.MaxWorkersPerRun:
		return nil, h.refuse("workers", connect.CodeResourceExhausted, fmt.Sprintf("workers %d exceed the per-run limit %d", workers, h.opts.MaxWorkersPerRun))
	case int(req.GetMinWorkers()) > workers:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "min_workers exceeds workers")
	case !(req.GetMaxLostShare() >= 0 && req.GetMaxLostShare() < 1):
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "max_lost_share must be at least 0 and under 1")
	case !validTeam(req.GetTeam()):
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "team must be at most 64 characters of [A-Za-z0-9._-]")
	case req.GetRegisterTimeoutNano() < 0 || req.GetFinishGraceNano() < 0 || req.GetTokenTtlNano() < 0:
		return nil, h.refuse("invalid", connect.CodeInvalidArgument, "durations must not be negative")
	}
	execID := req.GetExecutionId()
	if execID != "" {
		if err := execid.Check(execID); err != nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, err.Error())
		}
		if req.GetMinWorkers() > 0 && int(req.GetMinWorkers()) < workers {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, "a strict execution starts with every slot; min_workers is not supported with execution_id")
		}
	}
	var gates map[string]verdict.Gate
	if len(req.GetGates()) > 0 {
		if h.opts.ParseGates == nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, "gate overrides are not accepted")
		}
		g, err := h.opts.ParseGates(req.GetGates())
		if err != nil {
			return nil, h.refuse("invalid", connect.CodeInvalidArgument, err.Error())
		}
		gates = g
	}
	memRes := RunMemoryReservation(workers, h.opts.MaxConcurrentUploads, h.opts.MaxUploadBytes)
	evRes := uint64(workers) * uint64(h.opts.MaxUploadBytes)
	// A cheap capacity check first, so a full Host refuses before it
	// writes and compiles the plan; the reservation itself is taken below,
	// under the same lock as the run id check.
	if err := h.checkCapacity(memRes, evRes); err != nil {
		return nil, err
	}

	planDir, scenarios, err := h.stagePlan(req)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(planDir)
		}
	}()
	plan, dataDigest, err := h.opts.Compile(planDir, scenarios, execID != "")
	if err != nil {
		// Name the submitter's files by their paths in the plan, not by
		// where the controller staged them.
		msg := strings.ReplaceAll(err.Error(), planDir+string(filepath.Separator), "")
		msg = strings.ReplaceAll(msg, planDir, ".")
		return nil, h.refuse("plan", connect.CodeInvalidArgument, "plan: "+msg)
	}
	secret, err := randomHex(32)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}
	nonce, err := NewJoinNonce()
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err.Error())
	}

	now := h.now()
	r := &hostedRun{
		team:            req.GetTeam(),
		execID:          execID,
		workers:         workers,
		minWorkers:      int(req.GetMinWorkers()),
		registerTimeout: durOr(req.GetRegisterTimeoutNano(), 5*time.Minute),
		finishGrace:     durOr(req.GetFinishGraceNano(), DefaultFinishGrace(2*time.Minute, workers)),
		planDir:         planDir,
		created:         now,
		memRes:          memRes,
		evRes:           evRes,
		cancel:          make(chan struct{}),
		done:            make(chan struct{}),
	}

	// Name the run and take its reservation under one lock, so two
	// admissions can neither both fit in the last of a budget nor both
	// take one run id.
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeUnavailable, ("controller is shutting down"))
	}
	if err := h.checkCapacityLocked(memRes, evRes); err != nil {
		h.mu.Unlock()
		return nil, err
	}
	runID := execID
	if runID == "" {
		runID = h.freeRunIDLocked(PlanRunID(plan))
	} else if old, ok := h.runs[runID]; ok && old.finished.IsZero() {
		h.refused["duplicate"]++
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Sprintf("execution %q is in progress", runID))
	}
	if err := checkRunID(runID); err != nil {
		h.mu.Unlock()
		return nil, h.refuse("plan", connect.CodeInvalidArgument, err.Error())
	}
	r.id = runID
	if old, ok := h.runs[runID]; ok {
		// A finished run of the same id: drop it from memory (its
		// evidence stays on disk) so the id routes to the new run.
		h.evictLocked(old)
	}
	h.runs[runID] = r
	h.memUsed += memRes
	h.evUsed += evRes
	h.mu.Unlock()

	fail := func(code connect.Code, err error) (*workerv0.CreateRunResponse, error) {
		h.mu.Lock()
		if h.runs[runID] == r {
			delete(h.runs, runID)
		}
		h.memUsed -= memRes
		h.evUsed -= evRes
		h.refused["open"]++
		h.mu.Unlock()
		return nil, connect.NewError(code, err.Error())
	}

	evidenceID := ""
	if execID == "" {
		evidenceID = NewEvidenceID(runID, now)
	}
	lim := h.opts.Limits
	lim.MaxWorkers = workers
	mgr := New(Options{
		EngineVersion:        h.opts.EngineVersion,
		TLS:                  h.opts.TLS,
		Dir:                  h.opts.Dir,
		Secret:               secret,
		ExpectedWorkers:      workers,
		MaxArrivals:          req.GetMaxArrivals(),
		MaxClockSkew:         h.opts.MaxClockSkew,
		LeaseTTL:             h.opts.LeaseTTL,
		JoinNonce:            nonce,
		ExecutionID:          execID,
		RunID:                runID,
		EvidenceID:           evidenceID,
		DataDigest:           dataDigest,
		AllowPausedLoad:      req.GetAllowPause(),
		Gates:                gates,
		MaxLostShare:         req.GetMaxLostShare(),
		MinWorkers:           int(req.GetMinWorkers()),
		SharedUploadDir:      h.opts.SharedUploadDir,
		LiveSteps:            h.opts.LiveSteps,
		Logger:               h.opts.Logger,
		MaxConcurrentUploads: h.opts.MaxConcurrentUploads,
		MaxUploadBytes:       h.opts.MaxUploadBytes,
		MaxBundleBytes:       h.opts.MaxBundleBytes,
		MaxBundleSeries:      h.opts.MaxBundleSeries,
		Limits:               lim,
		Now:                  h.opts.Now,
	})
	if err := mgr.Open(hostOperator, plan); err != nil {
		return fail(connect.CodeFailedPrecondition, err)
	}
	evidenceID = mgr.EvidenceID()
	handler := mgr.Handler()

	ttl := time.Duration(req.GetTokenTtlNano())
	if ttl == 0 {
		ttl = hardEndDuration(plan) + r.registerTimeout + 24*time.Hour
	}
	exp := now.Add(ttl)
	res := &workerv0.CreateRunResponse{
		RunId:                runID,
		EvidenceId:           evidenceID,
		JoinToken:            IssueJoinToken(secret, runID, nonce, exp),
		ViewerToken:          IssueScopedToken(secret, RoleViewer, "viewer", runID, exp),
		OperatorToken:        IssueScopedToken(secret, RoleOperator, "operator", runID, exp),
		TokensExpiryUnixNano: exp.UnixNano(),
	}

	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		_ = mgr.Abort(hostOperator, runID)
		mgr.beginStop()
		return fail(connect.CodeUnavailable, errors.New("controller is shutting down"))
	}
	// The run becomes visible (routable, listed) only now, complete.
	r.mgr, r.evidenceID, r.handler = mgr, evidenceID, handler
	h.admitted++
	h.drivers.Add(1)
	h.mu.Unlock()
	keep = true
	logging.Event(h.log, slog.LevelInfo, "serve.run_admitted", "run admitted",
		slog.String(logging.KeyRunID, runID), slog.String("evidence_id", r.evidenceID),
		slog.String("team", r.team), slog.Int("workers", workers),
		slog.Uint64("memory_reserved_bytes", memRes), slog.Uint64("evidence_reserved_bytes", evRes))
	go func() {
		defer h.drivers.Done()
		h.drive(r)
	}()
	res.Run = h.summary(r)
	return res, nil
}

// refuse counts a refused admission by reason and returns its error.
func (h *Host) refuse(reason string, code connect.Code, msg string) error {
	h.mu.Lock()
	h.refused[reason]++
	h.mu.Unlock()
	return connect.NewError(code, (msg))
}

func (h *Host) checkCapacity(mem, ev uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.checkCapacityLocked(mem, ev)
}

// checkCapacityLocked refuses a run that would take the Host past its
// concurrent-run cap or either budget.
func (h *Host) checkCapacityLocked(mem, ev uint64) error {
	active := 0
	for _, r := range h.runs {
		if r.finished.IsZero() {
			active++
		}
	}
	switch {
	case active >= h.opts.MaxRuns:
		h.refused["runs"]++
		return connect.NewError(connect.CodeResourceExhausted, fmt.Sprintf("%d runs are in progress, the limit (--max-runs)", active))
	case h.memUsed+mem > h.opts.MemoryBudgetBytes:
		h.refused["memory"]++
		return connect.NewError(connect.CodeResourceExhausted, fmt.Sprintf("the run needs %d MiB of the memory budget and %d MiB of %d MiB are free (--memory-budget-mib)", mem>>20, (h.opts.MemoryBudgetBytes-h.memUsed)>>20, h.opts.MemoryBudgetBytes>>20))
	case h.opts.EvidenceBudgetBytes > 0 && h.evUsed+ev > h.opts.EvidenceBudgetBytes:
		h.refused["evidence"]++
		return connect.NewError(connect.CodeResourceExhausted, fmt.Sprintf("the run may write %d MiB of evidence and %d MiB of %d MiB are free (--evidence-budget-mib)", ev>>20, (h.opts.EvidenceBudgetBytes-h.evUsed)>>20, h.opts.EvidenceBudgetBytes>>20))
	}
	return nil
}

// freeRunIDLocked is base when no run in progress has it, otherwise base
// with a short random suffix that none has.
func (h *Host) freeRunIDLocked(base string) string {
	if r, ok := h.runs[base]; !ok || !r.finished.IsZero() {
		return base
	}
	for {
		s, _ := randomHex(3)
		id := base + "-" + s
		if r, ok := h.runs[id]; !ok || !r.finished.IsZero() {
			return id
		}
	}
}

// stagePlan writes the submitted files under a new directory of the state
// directory and returns it with the scenarios to compile.
func (h *Host) stagePlan(req *workerv0.CreateRunRequest) (string, []string, error) {
	files := req.GetFiles()
	if len(files) == 0 {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, "no plan files")
	}
	if len(files) > hostMaxFiles {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("%d files exceed %d", len(files), hostMaxFiles))
	}
	total := 0
	seen := make(map[string]bool, len(files))
	var yamls []string
	for _, f := range files {
		total += len(f.GetContent())
		p, ok := cleanPlanPath(f.GetPath())
		if !ok {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan file path %q must be relative and stay inside the plan", f.GetPath()))
		}
		if seen[p] {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan file %q given twice", p))
		}
		seen[p] = true
		if ext := path.Ext(p); ext == ".yaml" || ext == ".yml" {
			yamls = append(yamls, p)
		}
	}
	if total > h.opts.MaxPlanBytes {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("plan files are %d bytes, over %d", total, h.opts.MaxPlanBytes))
	}
	scenarios := req.GetScenarios()
	if len(scenarios) == 0 {
		sort.Strings(yamls)
		scenarios = yamls
	}
	if len(scenarios) == 0 {
		return "", nil, h.refuse("plan", connect.CodeInvalidArgument, "no scenario files")
	}
	var clean []string
	for _, s := range scenarios {
		p, ok := cleanPlanPath(s)
		if !ok || !seen[p] {
			return "", nil, h.refuse("plan", connect.CodeInvalidArgument, fmt.Sprintf("scenario %q is not among the files", s))
		}
		clean = append(clean, p)
	}
	suffix, err := randomHex(8)
	if err != nil {
		return "", nil, h.stageFailed(err)
	}
	dir := filepath.Join(h.opts.StateDir, "plans", suffix)
	if err := os.Mkdir(dir, 0o700); err != nil {
		return "", nil, h.stageFailed(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, h.stageFailed(err)
	}
	defer root.Close()
	for _, f := range files {
		p, _ := cleanPlanPath(f.GetPath())
		if d := path.Dir(p); d != "." {
			if err := root.MkdirAll(d, 0o700); err != nil {
				_ = os.RemoveAll(dir)
				return "", nil, h.stageFailed(err)
			}
		}
		if err := root.WriteFile(p, f.GetContent(), 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return "", nil, h.stageFailed(err)
		}
	}
	out := make([]string, len(clean))
	for i, p := range clean {
		out[i] = filepath.Join(dir, filepath.FromSlash(p))
	}
	return dir, out, nil
}

// stageFailed logs why a submitted plan could not be written and answers
// without the state directory's path, which is the controller's own.
func (h *Host) stageFailed(err error) error {
	logging.Event(h.log, slog.LevelError, "serve.stage_failed", "could not stage a submitted plan", slog.String("error", err.Error()))
	return connect.NewError(connect.CodeInternal, "could not stage the plan on the controller; see its log")
}

// cleanPlanPath is p cleaned, when it is a relative slash path that stays
// inside its root.
func cleanPlanPath(p string) (string, bool) {
	if p == "" || strings.Contains(p, `\`) || strings.ContainsRune(p, 0) {
		return "", false
	}
	c := path.Clean(p)
	if path.IsAbs(c) || c == "." || c == ".." || strings.HasPrefix(c, "../") || !filepath.IsLocal(filepath.FromSlash(c)) {
		return "", false
	}
	return c, true
}

func validTeam(s string) bool {
	if len(s) > 64 {
		return false
	}
	for _, c := range s {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("controller: random: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func durOr(nanos int64, def time.Duration) time.Duration {
	if nanos > 0 {
		return time.Duration(nanos)
	}
	return def
}

// drive runs r's lifecycle unattended, as `controller --auto` does.
func (h *Host) drive(r *hostedRun) {
	errMsg := h.lifecycle(r)
	h.mu.Lock()
	r.finished = h.now()
	r.errMsg = errMsg
	h.memUsed -= r.memRes
	h.evUsed -= r.evRes
	h.mu.Unlock()
	close(r.done)
	rep, ok := r.mgr.Report()
	attrs := []slog.Attr{slog.String(logging.KeyRunID, r.id), slog.String("evidence_id", r.evidenceID), slog.Bool("verdict", ok)}
	if ok {
		attrs = append(attrs, slog.Int("exit_code", rep.ExitCode))
	}
	if errMsg != "" {
		attrs = append(attrs, slog.String("error", errMsg))
	}
	logging.Event(h.log, slog.LevelInfo, "serve.run_finished", "run finished", attrs...)
}

// lifecycle waits for r's workers, starts it, waits for its uploads and
// finishes it. It returns why the run ended without a verdict, or "".
func (h *Host) lifecycle(r *hostedRun) string {
	mgr := r.mgr
	t := time.NewTicker(h.opts.Poll)
	defer t.Stop()
	wait := func() bool {
		select {
		case <-r.cancel:
			return false
		case <-t.C:
			return true
		}
	}
	regDeadline := h.now().Add(r.registerTimeout)
	for {
		now := h.now()
		_ = mgr.Tick(now)
		p := mgr.Progress(now)
		ready := p.Registered >= p.Slots
		if p.RequiresPrepare {
			ready = p.Prepared >= p.Slots
		}
		if ready {
			break
		}
		if now.After(regDeadline) {
			if r.minWorkers > 0 && !p.RequiresPrepare && p.Registered >= r.minWorkers {
				logging.Event(h.log, slog.LevelWarn, "serve.quorum_start", "quorum start", slog.String(logging.KeyRunID, r.id),
					slog.Int("registered", p.Registered), slog.Int("slots", p.Slots), slog.Int("min_workers", r.minWorkers))
				break
			}
			_ = mgr.Abort(hostOperator, r.id)
			if p.RequiresPrepare {
				return fmt.Sprintf("%d of %d workers prepared within %s (%d registered)", p.Prepared, p.Slots, r.registerTimeout, p.Registered)
			}
			return fmt.Sprintf("%d of %d workers registered within %s", p.Registered, p.Slots, r.registerTimeout)
		}
		if !wait() {
			_ = mgr.Abort(hostOperator, r.id)
			return "cancelled before the start"
		}
	}
	if err := mgr.Start(hostOperator, r.id); err != nil {
		_ = mgr.Abort(hostOperator, r.id)
		return "start: " + err.Error()
	}
	p := mgr.Progress(h.now())
	deadline := p.Deadline.Add(r.finishGrace)
	for {
		now := h.now()
		_ = mgr.Tick(now)
		p = mgr.Progress(now)
		if p.Uploaded+p.Lost >= p.Slots {
			break
		}
		if now.After(deadline) {
			break
		}
		if !wait() {
			return h.cancelRunning(r)
		}
	}
	var err error
	if p.Uploaded >= p.Slots {
		err = mgr.Finish(hostOperator, r.id)
	} else {
		err = mgr.FinishPartial(hostOperator, r.id)
	}
	if err != nil {
		_ = mgr.Fail(hostOperator, r.id)
		return "finish: " + err.Error()
	}
	return ""
}

// cancelRunning interrupts a started run: its workers stop their load and
// upload what they measured, and the run is finished partially, so its
// verdict is invalid (run_interrupted).
func (h *Host) cancelRunning(r *hostedRun) string {
	mgr := r.mgr
	if err := mgr.Interrupt(hostOperator, r.id); err != nil {
		_ = mgr.Abort(hostOperator, r.id)
		return "cancelled: " + err.Error()
	}
	deadline := h.now().Add(hostCancelGrace)
	for h.now().Before(deadline) {
		_ = mgr.Tick(h.now())
		p := mgr.Progress(h.now())
		if p.Uploaded+p.Lost >= p.Slots {
			break
		}
		time.Sleep(h.opts.Poll)
	}
	if err := mgr.FinishPartial(hostOperator, r.id); err != nil {
		_ = mgr.Fail(hostOperator, r.id)
		return "cancelled: " + err.Error()
	}
	return "cancelled"
}

// CancelRun asks r's driver to stop it. See RunAdmin.CancelRun.
func (h *Host) cancelRun(r *hostedRun) {
	r.cancelOnce.Do(func() { close(r.cancel) })
}

// sweep drops finished runs past the retention limits, until Shutdown.
func (h *Host) sweep() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.janitor:
			return
		case <-t.C:
		}
		h.mu.Lock()
		h.retainLocked(h.now())
		h.mu.Unlock()
	}
}

// retainLocked drops finished runs older than RetainFor, then the oldest
// past RetainFinished.
func (h *Host) retainLocked(now time.Time) {
	var done []*hostedRun
	for _, r := range h.runs {
		if r.finished.IsZero() {
			continue
		}
		if now.Sub(r.finished) > h.opts.RetainFor {
			h.evictLocked(r)
			continue
		}
		done = append(done, r)
	}
	if len(done) <= h.opts.RetainFinished {
		return
	}
	sort.Slice(done, func(i, j int) bool { return done[i].finished.Before(done[j].finished) })
	for _, r := range done[:len(done)-h.opts.RetainFinished] {
		h.evictLocked(r)
	}
}

// evictLocked drops a finished run from memory: its sessions and watches
// end and its staged plan is removed. Its evidence stays on disk.
func (h *Host) evictLocked(r *hostedRun) {
	if h.runs[r.id] == r {
		delete(h.runs, r.id)
	}
	if r.mgr != nil {
		r.mgr.beginStop()
	}
	_ = os.RemoveAll(r.planDir)
}

// summary is r's RunSummary.
func (h *Host) summary(r *hostedRun) *workerv0.RunSummary {
	h.mu.Lock()
	finished, errMsg := r.finished, r.errMsg
	h.mu.Unlock()
	s := &workerv0.RunSummary{
		RunId:           r.id,
		EvidenceId:      r.evidenceID,
		Team:            r.team,
		Workers:         uint32(r.workers),
		CreatedUnixNano: r.created.UnixNano(),
		Error:           errMsg,
		ExecutionId:     r.execID,
	}
	if r.mgr != nil {
		p := r.mgr.Progress(h.now())
		s.Phase = string(p.Phase)
		s.Registered = uint32(p.Registered)
		s.Uploaded = uint32(p.Uploaded)
		if rep, ok := r.mgr.Report(); ok {
			s.VerdictReady = true
			s.ExitCode = int32(rep.ExitCode)
		}
	}
	if finished.IsZero() {
		s.MemoryReservedBytes = r.memRes
		s.EvidenceReservedBytes = r.evRes
	} else {
		s.FinishedUnixNano = finished.UnixNano()
	}
	return s
}

// list is every run, in progress first, newest first.
func (h *Host) list() []*hostedRun {
	// finished is written under h.mu (drive), so it is read under it too:
	// the sort runs on copies taken with the lock held.
	type entry struct {
		r      *hostedRun
		active bool
	}
	h.mu.Lock()
	entries := make([]entry, 0, len(h.runs))
	for _, r := range h.runs {
		if r.mgr != nil {
			entries = append(entries, entry{r: r, active: r.finished.IsZero()})
		}
	}
	h.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.active != b.active {
			return a.active
		}
		if !a.r.created.Equal(b.r.created) {
			return a.r.created.After(b.r.created)
		}
		return a.r.id < b.r.id
	})
	out := make([]*hostedRun, len(entries))
	for i, e := range entries {
		out[i] = e.r
	}
	return out
}

// lookup is the admitted run named id, or nil.
func (h *Host) lookup(id string) *hostedRun {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.runs[id]
	if r == nil || r.mgr == nil {
		return nil
	}
	return r
}

// Wait blocks until the run named id has finished (or is unknown).
func (h *Host) Wait(ctx context.Context, id string) error {
	r := h.lookup(id)
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Manager is the Manager of the run named id, for tests and the CLI; nil
// for an unknown run.
func (h *Host) Manager(id string) *Manager {
	if r := h.lookup(id); r != nil {
		return r.mgr
	}
	return nil
}

// adminOK reports whether tok is the Host's admin token: an unscoped
// operator token signed with the Host's secret.
func (h *Host) adminOK(tok string) bool {
	id, err := ParseToken(h.opts.Secret, tok)
	return err == nil && id.Run == "" && id.Role == RoleOperator
}

// runTokenOK reports whether tok is a token of run r allowed action.
func runTokenOK(r *hostedRun, tok, action string) bool {
	_, err := r.mgr.authorizeToken(tok, action)
	return err == nil
}

func headerToken(h http.Header) string {
	tok, ok := strings.CutPrefix(h.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

// Handler serves, on one listener:
//
//	/typhon.worker.v0.RunAdmin/*        admission API (Connect, gRPC, gRPC-Web)
//	/typhon.worker.v0.WorkerControl/*   each run's worker API, routed by the run
//	                                    the caller's token is scoped to
//	GET /api/runs                       every run as JSON (admin token)
//	GET /api/runs/{run}                 one run as JSON (admin or that run's token)
//	GET /api/status                     the status of the run the token names
//	GET /runs/{run}/                    the dashboard page (the same for any id)
//	/runs/{run}/*                       that run's /api/status, /metrics and API
//	                                    (that run's viewer token or above, or admin)
//	GET /metrics                        the Host's gauges and every listed run's
//	                                    controller gauges with a run label (admin
//	                                    token or MetricsToken)
//	GET /healthz                        200 while serving
//	GET /                               the dashboard (asks for a run token)
func (h *Host) Handler() http.Handler {
	mux := http.NewServeMux()
	srv := connect.NewServer()
	workerv0connect.RegisterRunAdminHandler(srv, &runAdminService{h: h})
	admin := http.NewServeMux()
	connecthttp.Mount(admin, srv, connecthttp.WithReadMaxBytes(h.opts.MaxPlanBytes+(1<<20)))
	mux.Handle("/typhon.worker.v0.RunAdmin/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Authenticate before the body is read: a CreateRun body may be
		// large, and only an admin may send one.
		if !h.adminOK(headerToken(r.Header)) && r.URL.Path != workerv0connect.RunAdminGetRunProcedure && r.URL.Path != workerv0connect.RunAdminCancelRunProcedure {
			writeConnectError(w, http.StatusUnauthorized, "unauthenticated", "admin token required")
			return
		}
		limit := int64(smallRequestBytes)
		if r.URL.Path == workerv0connect.RunAdminCreateRunProcedure {
			limit = int64(h.opts.MaxPlanBytes) + (1 << 20)
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		admin.ServeHTTP(w, r)
	}))
	reject := connect.NewServer()
	workerv0connect.RegisterWorkerControlHandler(reject, rejectWorkerControl{})
	rejectMux := http.NewServeMux()
	connecthttp.Mount(rejectMux, reject)
	byToken := func(w http.ResponseWriter, req *http.Request) {
		r := h.lookup(TokenRun(headerToken(req.Header)))
		if r == nil {
			if strings.HasPrefix(req.URL.Path, "/typhon.worker.v0.WorkerControl/") {
				req.Body = http.MaxBytesReader(w, req.Body, smallRequestBytes)
				rejectMux.ServeHTTP(w, req)
				return
			}
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		r.handler.ServeHTTP(w, req)
	}
	mux.HandleFunc("/typhon.worker.v0.WorkerControl/", byToken)
	mux.HandleFunc("GET /api/status", byToken)
	mux.HandleFunc("GET /api/runs", h.serveRuns)
	mux.HandleFunc("GET /api/runs/{run}", h.serveRun)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, req *http.Request) {
		if !h.metricsOK(headerToken(req.Header)) {
			http.Error(w, "admin or metrics token required", http.StatusUnauthorized)
			return
		}
		h.serveMetrics(w, req)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("/runs/{run}/", func(w http.ResponseWriter, req *http.Request) {
		id := req.PathValue("run")
		// The dashboard page is the same for every run and asks for the
		// token in the browser, so it is served for any id: whether a run
		// exists is not told to a caller without its token.
		if req.Method == http.MethodGet && req.URL.Path == "/runs/"+id+"/" {
			serveDashboard(w)
			return
		}
		// Everything else (status, metrics, the run's API) needs a token
		// that may read this run, or the admin token. An unknown run and
		// a bad token get the same answer.
		r := h.lookup(id)
		tok := headerToken(req.Header)
		if r == nil || !h.adminOK(tok) && !runTokenOK(r, tok, ActionRead) {
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		http.StripPrefix("/runs/"+id, r.handler).ServeHTTP(w, req)
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { serveDashboard(w) })
	return mux
}

func serveDashboard(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
	_, _ = io.WriteString(w, dashboardHTML)
}

// metricsOK reports whether tok may scrape the Host's /metrics: the admin
// token, or --metrics-token when one is set.
func (h *Host) metricsOK(tok string) bool {
	if tok == "" {
		return false
	}
	if m := h.opts.MetricsToken; m != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(m)) == 1 {
		return true
	}
	return h.adminOK(tok)
}

func writeConnectError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"code":%q,"message":%q}`, code, msg)
}

// rejectWorkerControl answers a WorkerControl call whose token names no
// run of the Host: Unauthenticated, in the caller's protocol. A worker does
// not retry it.
type rejectWorkerControl struct {
	workerv0connect.UnimplementedWorkerControlHandler
}

var errNoRun = connect.NewError(connect.CodeUnauthenticated, ("bad token: it names no run of this controller"))

func (rejectWorkerControl) Register(context.Context, *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) Session(context.Context, workerv0connect.WorkerControlSessionServerStream) error {
	return errNoRun
}

func (rejectWorkerControl) UploadEvidence(context.Context, *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) UploadEvidenceStream(context.Context, workerv0connect.WorkerControlUploadEvidenceStreamServerStream) (*workerv0.UploadEvidenceResponse, error) {
	return nil, errNoRun
}

func (rejectWorkerControl) Watch(context.Context, *workerv0.WatchRequest, workerv0connect.WorkerControlWatchServerStream) error {
	return errNoRun
}

var hostJSON = protojson.MarshalOptions{EmitUnpopulated: true}

func (h *Host) serveRuns(w http.ResponseWriter, req *http.Request) {
	if !h.adminOK(headerToken(req.Header)) {
		http.Error(w, "admin token required", http.StatusUnauthorized)
		return
	}
	writeProtoJSON(w, h.listRuns())
}

func (h *Host) serveRun(w http.ResponseWriter, req *http.Request) {
	r := h.lookup(req.PathValue("run"))
	tok := headerToken(req.Header)
	if r == nil {
		if !h.adminOK(tok) {
			http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
			return
		}
		http.NotFound(w, req)
		return
	}
	if !h.adminOK(tok) && !runTokenOK(r, tok, ActionRead) {
		http.Error(w, "unknown run or bad token", http.StatusUnauthorized)
		return
	}
	writeProtoJSON(w, h.summary(r))
}

func writeProtoJSON(w http.ResponseWriter, m proto.Message) {
	raw, err := hostJSON.Marshal(m)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(raw)
}

func (h *Host) listRuns() *workerv0.ListRunsResponse {
	out := &workerv0.ListRunsResponse{}
	for _, r := range h.list() {
		out.Runs = append(out.Runs, h.summary(r))
	}
	return out
}

// runAdminService serves RunAdmin.
type runAdminService struct {
	workerv0connect.UnimplementedRunAdminHandler
	h *Host
}

func (s *runAdminService) CreateRun(ctx context.Context, req *workerv0.CreateRunRequest) (*workerv0.CreateRunResponse, error) {
	if !s.h.adminOK(callToken(ctx)) {
		return nil, connect.NewError(connect.CodeUnauthenticated, ("admin token required"))
	}
	return s.h.CreateRun(req)
}

func (s *runAdminService) ListRuns(ctx context.Context, _ *workerv0.ListRunsRequest) (*workerv0.ListRunsResponse, error) {
	if !s.h.adminOK(callToken(ctx)) {
		return nil, connect.NewError(connect.CodeUnauthenticated, ("admin token required"))
	}
	return s.h.listRuns(), nil
}

func (s *runAdminService) GetRun(ctx context.Context, req *workerv0.GetRunRequest) (*workerv0.RunSummary, error) {
	r, err := s.h.authorizedRun(callToken(ctx), req.GetRunId(), ActionRead)
	if err != nil {
		return nil, err
	}
	return s.h.summary(r), nil
}

func (s *runAdminService) CancelRun(ctx context.Context, req *workerv0.CancelRunRequest) (*workerv0.RunSummary, error) {
	r, err := s.h.authorizedRun(callToken(ctx), req.GetRunId(), ActionAbort)
	if err != nil {
		return nil, err
	}
	s.h.cancelRun(r)
	logging.Event(s.h.log, slog.LevelWarn, "serve.run_cancel", "run cancel requested", slog.String(logging.KeyRunID, r.id))
	return s.h.summary(r), nil
}

// authorizedRun is the run named id when tok is the admin token or a
// token of that run allowed action. An unknown run and a token that may
// not see it read the same to a caller without the admin token.
func (h *Host) authorizedRun(tok, id, action string) (*hostedRun, error) {
	r := h.lookup(id)
	admin := h.adminOK(tok)
	switch {
	case r == nil && admin:
		return nil, connect.NewError(connect.CodeNotFound, fmt.Sprintf("unknown run %q", id))
	case r == nil:
		return nil, connect.NewError(connect.CodeUnauthenticated, ("unknown run or bad token"))
	case admin || runTokenOK(r, tok, action):
		return r, nil
	}
	return nil, connect.NewError(connect.CodeUnauthenticated, ("unknown run or bad token"))
}

func callToken(ctx context.Context) string {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return ""
	}
	tok, ok := strings.CutPrefix(info.RequestHeader().Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

// Serve answers on lis until Shutdown, with TLS when HostOptions.TLS is set.
func (h *Host) Serve(lis net.Listener) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	srv := &http.Server{
		Handler:           h.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		Protocols:         protocols,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout: 10 * time.Second,
			PingTimeout:     5 * time.Second,
		},
	}
	if h.opts.TLS != nil {
		protocols.SetHTTP2(true)
		srv.TLSConfig = h.opts.TLS.Clone()
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil
	}
	h.servers[srv] = struct{}{}
	h.mu.Unlock()
	var err error
	if h.opts.TLS != nil {
		err = srv.ServeTLS(lis, "", "")
	} else {
		err = srv.Serve(lis)
	}
	h.mu.Lock()
	delete(h.servers, srv)
	h.mu.Unlock()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown refuses new runs, cancels every run in progress (a started run
// stops its load and is finished partially with what its workers upload
// within 30 seconds, so its verdict is invalid), waits for the runs'
// drivers, ends every session and stops serving. When ctx ends first the
// remaining connections are closed at once.
func (h *Host) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	if !h.stopped {
		h.stopped = true
		close(h.janitor)
	}
	runs := make([]*hostedRun, 0, len(h.runs))
	for _, r := range h.runs {
		runs = append(runs, r)
	}
	h.mu.Unlock()
	h.janitorWG.Wait()
	for _, r := range runs {
		if r.mgr != nil {
			h.cancelRun(r)
		}
	}
	waited := make(chan struct{})
	go func() {
		h.drivers.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-ctx.Done():
	}
	for _, r := range runs {
		if r.mgr != nil {
			r.mgr.beginStop()
		}
	}
	h.mu.Lock()
	servers := make([]*http.Server, 0, len(h.servers))
	for s := range h.servers {
		servers = append(servers, s)
	}
	h.mu.Unlock()
	var errs []error
	for _, s := range servers {
		if err := s.Shutdown(ctx); err != nil {
			_ = s.Close()
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// runIDs returns the listed run ids, sorted, for metrics.
func (h *Host) runIDs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := make([]string, 0, len(h.runs))
	for id, r := range h.runs {
		if r.mgr != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
