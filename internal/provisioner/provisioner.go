// Package provisioner estimates replica resources from a plan and renders the
// Kubernetes objects for one distributed run. It does not talk to a cluster.
//
// The rendered run is self-driving: a controller Job runs
// `typhon controller --auto`, which waits for every worker, starts the
// run, merges evidence, and exits with the fleet verdict code. Worker pods
// come from a Job that replaces failed pods; a replacement takes over the
// dead worker's slot once that worker's lease lapses.
package provisioner

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	engine "github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"github.com/goccy/go-yaml"
)

const (
	controllerPort = 9090
	correlatorPort = 9091
	scenarioMount  = "/etc/typhon/scenarios"
	evidenceMount  = "/var/lib/typhon/evidence"
	tlsMount       = "/etc/typhon/tls"
	// minHardEnd and defaultHardEnd mirror the controller's reading of
	// Header.hard_end_unix_nano as a duration.
	minHardEnd     = time.Second
	defaultHardEnd = 30 * time.Second
	// deadlineSlack is the fixed part of the Jobs' slack past the hard end
	// (registration, setup, the base finish grace); deadlineSlackFor adds
	// what grows with the fleet.
	deadlineSlack = 10 * time.Minute
	// maxConfigMapBytes keeps the shipped files under the 1 MiB ConfigMap
	// limit with room for the object's own fields.
	maxConfigMapBytes = 1000 * 1000
)

// Resources is the per-replica request and the worker replica count.
type Resources struct {
	CPUMillis int
	MemoryMi  int
	Replicas  int
}

// ScenarioFile is one shipped file. In RenderInput.Scenarios it is a scenario
// YAML passed to `typhon controller` and `typhon worker`, in argument
// order (the first is the base, the rest are overlays). In RenderInput.Files
// it is a file the scenarios read: an include or a data source.
// Name is the file's path on the machine that renders; the shipped files keep
// their layout relative to one another, so relative includes and data paths
// resolve in the pod as they did locally.
type ScenarioFile struct {
	Name    string
	Content []byte
}

// RenderInput is one manifest render.
type RenderInput struct {
	Image     string
	Namespace string
	RunID     string
	Workers   int
	// MinWorkers, when set, is passed to the controller as --min-workers
	// (quorum start, ADR-025), and the worker pods are sized for it: a
	// quorum of K workers each carries N/K of its N-way share. Not with a
	// strict execution.
	MinWorkers int
	// SpareWorkers renders this many worker pods beyond the slots (N+k):
	// the worker Job runs Workers+SpareWorkers pods, every one with
	// worker --spare, so the pods that do not get a slot wait and take
	// over a failed slot as soon as its lease lapses, and exit 0 when the
	// run ends without them. Not with a strict execution.
	SpareWorkers int
	Plan         *planv0.Plan
	// Scenarios are the files the plan was compiled from. They ship in a
	// ConfigMap so the controller and every worker compile the same plan.
	Scenarios []ScenarioFile
	// Files are the includes and data files the scenarios read. They ship in
	// the same ConfigMap, at the same paths relative to the scenarios.
	Files []ScenarioFile
	// SecretName is an existing Secret whose key "secret" holds the auth
	// secret. Empty is "typhon-auth". Only the controller mounts it, and
	// its value is never rendered.
	SecretName string
	// JoinSecretName is the Secret whose key "token" holds the run's join
	// token (`typhon token --role join --subject <run id>`). Workers
	// register with it and get a token of their own back, so no worker pod
	// holds the auth secret. Empty is "typhon-<run id>-join", so runs
	// in one namespace do not share (or overwrite) a join token.
	JoinSecretName string
	// JoinToken, when set, renders the JoinSecretName Secret with this
	// token. Leave it empty to reference a Secret created separately.
	JoinToken string
	// JoinNonce, when set, is passed to the controller as
	// TYPHON_JOIN_NONCE: it then accepts only join tokens minted with
	// it. It is not a credential (minting needs the auth secret).
	JoinNonce string
	// Binary is the executable inside Image. Empty is "typhon".
	Binary string
	// EvidenceClaim is an optional PersistentVolumeClaim for the controller's
	// evidence directory. Empty keeps evidence in an emptyDir, which is lost
	// with the pod.
	EvidenceClaim string
	// Correlator also renders the standalone correlator Deployment.
	Correlator bool
	// TLSSecret is an existing Secret holding tls.crt, tls.key and ca.crt
	// (the cert-manager layout). When set, the controller serves TLS with
	// it and workers verify the controller against ca.crt. The certificate
	// must name typhon-controller.<namespace>.svc.
	TLSSecret string
	// CorrelatorSecret is the Secret whose key "token" the correlator
	// requires as a bearer token. Empty is "typhon-correlator".
	CorrelatorSecret string
	// CorrelatorAllowNamespaces may also reach the correlator (for example
	// the namespace of the system under test, which delivers callbacks).
	// By default only this run's workers may.
	CorrelatorAllowNamespaces []string

	// InsecurePlaintext keeps the controller on plaintext h2c when
	// TLSSecret is empty. Otherwise a throwaway CA and a controller
	// certificate are generated at render time into a per-run Secret.
	InsecurePlaintext bool
	// MetricsNamespace and MetricsPodLabels name who may scrape the
	// controller's and workers' /metrics through the NetworkPolicy.
	// Both empty allows nobody (beyond the run's own workers).
	MetricsNamespace string
	MetricsPodLabels map[string]string
	// ServiceMonitor renders a Prometheus Operator ServiceMonitor for the
	// controller and a headless Service plus endpoint for worker metrics.
	ServiceMonitor bool
	// NodeSelector, Tolerations and PriorityClass apply to every pod.
	NodeSelector  map[string]string
	Tolerations   []Toleration
	PriorityClass string
	// ServiceAccount is the worker pods' service account, for cloud
	// identity (IRSA, GKE Workload Identity, Azure Workload Identity).
	// Empty is the namespace default.
	ServiceAccount string
	// WorkerResources and ControllerResources override the rendered
	// requests and limits.
	WorkerResources     ContainerResources
	ControllerResources ContainerResources
	// Linger keeps the controller pod running this long after the verdict,
	// so its evidence (in an emptyDir by default) can still be read and
	// its dashboard and /metrics stay up. Zero exits at once.
	Linger time.Duration
	// EvidenceSize, when set (for example "1Gi"), renders a per-run
	// PersistentVolumeClaim for the controller's evidence. It is ignored
	// when EvidenceClaim names an existing claim.
	EvidenceSize string
	// LogFormat, when set, is passed to the controller and worker
	// containers as --log-format (text or json). Empty passes nothing,
	// so the pods print text status lines.
	LogFormat string
	// MaxArrivals, when non-zero, is passed to the controller as
	// --max-arrivals: it caps each scenario for the whole fleet and lifts
	// the workers' safety cap.
	MaxArrivals uint64
	// AllowHighLoad passes --allow-high-load to the controller (a
	// MaxArrivals above the safety cap) and to every worker (a run that
	// schedules more than the safety cap).
	AllowHighLoad bool
	// ExecutionID, when set, renders a strict execution (see
	// docs/strict-execution.md): every object is named and labelled by
	// this id instead of RunID, the controller and workers get
	// --execution-id, and the run's evidence goes to a claim of its own
	// (EvidenceSize) that the compute cleanup leaves alone. It needs an
	// image pinned by digest and refuses a shared EvidenceClaim and the
	// correlator.
	ExecutionID string
	// ControllerResume (strict only) runs the controller with --resume and
	// lets its Job start a new pod after a failure (backoff 3, node
	// disruptions not counted), which resumes the execution from the
	// journal on the evidence claim.
	ControllerResume bool
	// Warnings are the caller's own warnings about the run, reported
	// first in Manifest.Warnings.
	Warnings []string
	// now is the render time (tests).
	now func() time.Time
}

// Per-worker memory model: what grows with the load a worker carries.
const (
	// userKiB is one journey in flight or one closed-loop user: its
	// interpreter state, registers, captures and connection buffers.
	userKiB = 25
	// intervalHistKiB is one interval histogram held until the upload.
	intervalHistKiB = 1
	// arrivalKiB is one second's worth of one arrival's queued state and
	// garbage at the worker's arrival rate.
	arrivalKiB = 2
	// userMilliCPU is one journey in flight or closed-loop user's own CPU
	// apart from the requests it sends (scheduling, timers, its idle
	// goroutine): 2,000 users measured about 1.4 cores in all, requests
	// included, so 2m each is an upper bound on the idle part.
	userMilliCPU = 2
	// arrivalsPerMilliCPU is the request rate one milli-CPU sends: about
	// 18,000 requests/s on 4 vCPUs measured, so 1m per 5 requests/s.
	arrivalsPerMilliCPU = 5
	// Worker clamps: overridable with --worker-resources.
	workerMaxCPUMillis = 8000
	workerMaxMemoryMi  = 8192
)

// planLoad is the load a plan puts on the fleet, for sizing.
type planLoad struct {
	// concurrency is the in-flight ceilings plus closed-loop users.
	concurrency int64
	// rate is the expected arrivals per second, fleet-wide, plus the
	// most iterations per second closed-loop users with a think time can
	// start (users / think). Users without a think time add only their
	// own cost: their rate is the target's to set.
	rate float64
	// series estimates the histogram series a bundle carries, intervals
	// the interval snapshots per worker.
	series, intervals int64
}

func loadOf(plan *planv0.Plan) planLoad {
	var l planLoad
	hard := hardEnd(plan)
	for _, sc := range plan.GetScenarios() {
		if sc == nil {
			continue
		}
		l.concurrency += int64(sc.GetInFlightCeiling())
		if v, ok, err := scheduler.ParseVUs(sc.GetWorkloadModel()); err == nil && ok {
			l.concurrency += int64(v.Users)
			if v.Think > 0 {
				l.rate += float64(v.Users) / v.Think.Seconds()
			}
		}
	}
	if total, _, err := scheduler.ExpectedArrivals(plan, hard, nil); err == nil && hard > 0 {
		l.rate += float64(total) / hard.Seconds()
	}
	// Each step metric has an all-requests and a successful-requests
	// series, often a phase or two; the engine adds a handful of its own
	// (scheduler lag, queue wait, journeys).
	l.series = 3*int64(len(plan.GetMetrics())) + 8
	if every := engine.IntervalFor(hard); every > 0 {
		l.intervals = int64(hard/every) + 1
	}
	return l
}

// Calibrate estimates per-worker CPU and memory, and the worker replica
// count. Each replica carries its share of the plan's concurrency (the
// in-flight ceilings and closed-loop users) and arrival rate:
//
//	CPU    = 250m + 2m per journey in flight or user + 1m per 5
//	         arrivals/s (closed-loop users with a think time: users/think)
//	memory = 128Mi + 32Mi per scenario + 25KiB per journey in flight or
//	         user + 1KiB per interval histogram (series x intervals, held
//	         until the upload) + 2KiB per arrival/s
//
// clamped to 250m..8 CPUs and 128Mi..8Gi; --worker-resources overrides it.
// A nil plan returns an error. workers below 1 is one replica.
func Calibrate(plan *planv0.Plan, workers int) (Resources, error) {
	if plan == nil {
		return Resources{}, errors.New("provisioner: nil plan")
	}
	replicas := int64(max(workers, 1))
	l := loadOf(plan)
	perReplica := (l.concurrency + replicas - 1) / replicas
	rate := int64(math.Ceil(l.rate / float64(replicas)))
	cpu := int64(250) + userMilliCPU*perReplica + rate/arrivalsPerMilliCPU
	memKiB := int64(128+32*len(plan.GetScenarios()))*1024 +
		userKiB*perReplica +
		intervalHistKiB*l.series*l.intervals +
		arrivalKiB*rate
	return Resources{
		CPUMillis: clamp(cpu, 250, workerMaxCPUMillis),
		MemoryMi:  clamp(memKiB/1024, 128, workerMaxMemoryMi),
		Replicas:  int(replicas),
	}, nil
}

func clamp(v, lo, hi int64) int {
	if v < lo {
		v = lo
	}
	if v > hi {
		v = hi
	}
	return int(v)
}

// Render returns RenderManifest's YAML.
func Render(in RenderInput) ([]byte, error) {
	m, err := RenderManifest(in)
	if err != nil {
		return nil, err
	}
	return m.YAML, nil
}

// RenderManifest writes, in order: the scenario ConfigMap, the controller
// Service, the controller Job, the worker Job, the PodDisruptionBudget, the
// NetworkPolicies, and then the optional objects (correlator Service and
// Job, the run's TLS Secret, join Secret, evidence claim, metrics Service
// and ServiceMonitor). Image and at least one scenario file are required.
// An empty namespace is typhon.
func RenderManifest(in RenderInput) (Manifest, error) {
	var m Manifest
	if err := validateInput(in); err != nil {
		return m, err
	}
	r, err := newRun(in)
	if err != nil {
		return m, err
	}
	m.Warnings = append(m.Warnings, in.Warnings...)
	if r.layout.size > clientApplyLimit {
		m.Warnings = append(m.Warnings, fmt.Sprintf("the scenario ConfigMap holds %d bytes, over the 256 KiB that client-side `kubectl apply` can store; apply with `kubectl apply --server-side`", r.layout.size))
	}
	if !digestPinned(in.Image) {
		m.Warnings = append(m.Warnings, fmt.Sprintf("image %s is not pinned by digest (@sha256:...); a moved tag changes what runs", in.Image))
	}
	ev := r.evidenceStore()
	if in.ControllerResume && ev.claim == "" {
		m.Warnings = append(m.Warnings, "--resume with controller evidence in an emptyDir: a new controller pod starts with an empty journal and cannot resume; set an evidence claim")
	}
	if ev.claim == "" && in.Linger == 0 {
		m.Warnings = append(m.Warnings, "controller evidence is in an emptyDir and the pod exits at the verdict, so the evidence is lost; set a linger time or an evidence claim")
	}
	tls, err := r.planTLS()
	if err != nil {
		return m, err
	}
	if tls.warning != "" {
		m.Warnings = append(m.Warnings, tls.warning)
	}
	if tls.generated != nil {
		m.Sensitive = true
	}

	docs := []any{
		r.scenarioConfigMap(),
		r.controllerService(),
		r.controllerJob(r.controllerWiring(ev.vol, tls.secret)),
		r.workerJob(r.workerWiring(tls.secret)),
		r.disruptionBudget(),
	}
	docs = append(docs, networkPolicies(in, r.ns, r.id)...)
	if in.Correlator {
		docs = append(docs, r.correlatorObjects()...)
	}
	if tls.generated != nil {
		docs = append(docs, r.tlsSecretObject(tls.secret, *tls.generated))
	}
	if ev.render {
		docs = append(docs, r.evidenceClaimObject(ev.claim))
	}
	if in.ServiceMonitor {
		docs = append(docs, metricsObjects(in, r.ns, r.id, r.ctrlName, tls.secret)...)
		if in.MetricsNamespace == "" && len(in.MetricsPodLabels) == 0 {
			m.Warnings = append(m.Warnings, "a ServiceMonitor is rendered but no metrics namespace or pod labels are set, so the NetworkPolicies block the scrape")
		}
	}
	if in.JoinToken != "" {
		m.Sensitive = true
		docs = append(docs, r.joinSecretObject())
	}
	m.Cleanup = cleanupCommand(r.ns, r.id, ev.render, in.ServiceMonitor)
	if in.ExecutionID != "" {
		// The claim holds the only copy of the execution's evidence: the
		// compute cleanup spares it, and it is purged by name once the
		// evidence was collected.
		m.ExecutionID = in.ExecutionID
		m.Cleanup = cleanupCommand(r.ns, r.id, false, in.ServiceMonitor)
		m.Purge = fmt.Sprintf("kubectl delete -n %s persistentvolumeclaim %s", r.ns, ev.claim)
	}
	out, err := encodeManifest(header(r.id, r.ns, m), docs)
	if err != nil {
		return m, err
	}
	m.YAML = out
	return m, nil
}

// validateInput checks the fields RenderManifest cannot default.
func validateInput(in RenderInput) error {
	if in.MinWorkers < 0 || in.MinWorkers > max(in.Workers, 1) || in.SpareWorkers < 0 {
		return errors.New("provisioner: min workers must be between 0 and the worker count, spare workers 0 or more")
	}
	if in.ExecutionID != "" && (in.SpareWorkers > 0 || (in.MinWorkers > 0 && in.MinWorkers < max(in.Workers, 1))) {
		return errors.New("provisioner: a strict execution starts with every slot and never hands a started slot on; --min-workers and --spare-workers are not supported with --strict")
	}
	if in.ControllerResume && in.ExecutionID == "" {
		return errors.New("provisioner: controller resume needs a strict execution (--strict or --execution-id)")
	}
	if strings.TrimSpace(in.Image) == "" {
		return errors.New("provisioner: image is required")
	}
	if len(in.Scenarios) == 0 {
		return errors.New("provisioner: at least one scenario file is required")
	}
	if in.Linger < 0 {
		return errors.New("provisioner: linger must not be negative")
	}
	if in.EvidenceSize != "" && !quantityRE.MatchString(in.EvidenceSize) {
		return fmt.Errorf("provisioner: evidence size %q is not a Kubernetes quantity", in.EvidenceSize)
	}
	switch in.LogFormat {
	case "", "text", "json":
	default:
		return fmt.Errorf("provisioner: log format %q: want text or json", in.LogFormat)
	}
	if in.ExecutionID != "" {
		return validateStrict(in)
	}
	return nil
}

// validateStrict checks what a strict execution needs on top.
func validateStrict(in RenderInput) error {
	if err := execid.Check(in.ExecutionID); err != nil {
		return fmt.Errorf("provisioner: %w", err)
	}
	if !digestPinned(in.Image) {
		return fmt.Errorf("provisioner: a strict execution runs one pinned image; give --image as name@sha256:<digest>, not %q", in.Image)
	}
	if in.EvidenceClaim != "" {
		return errors.New("provisioner: a strict execution gets a claim of its own; use --evidence-size instead of --evidence-claim")
	}
	if in.EvidenceSize == "" {
		return errors.New("provisioner: a strict execution keeps its evidence on a claim of its own; set --evidence-size")
	}
	if in.Correlator {
		return errors.New("provisioner: a strict execution does not support the standalone correlator yet (workers use a local one, so external callbacks cannot reach them)")
	}
	return nil
}

// run is a validated RenderInput with its defaults filled in and the names
// and sizes every rendered object shares.
type run struct {
	in         RenderInput
	res        Resources
	ns         string
	id         string
	secret     string // auth Secret name
	joinSecret string // join token Secret name
	bin        string
	layout     fileLayout
	// Object names carry the run id, so two runs can share a namespace
	// without one's apply replacing the other's ConfigMap or Jobs.
	cmName     string
	ctrlName   string
	workerName string
	deadline   int64 // activeDeadlineSeconds of every Job: hard end, graceful stop, slack
}

func newRun(in RenderInput) (*run, error) {
	res, err := Calibrate(in.Plan, in.Workers)
	if err != nil {
		return nil, err
	}
	if in.MinWorkers > 0 && in.MinWorkers < res.Replicas {
		// A quorum of MinWorkers carries the whole plan: size each pod
		// for its share of that, not of the full fleet.
		q, err := Calibrate(in.Plan, in.MinWorkers)
		if err != nil {
			return nil, err
		}
		res.CPUMillis, res.MemoryMi = q.CPUMillis, q.MemoryMi
	}
	ns, err := dnsLabel(in.Namespace, "typhon")
	if err != nil {
		return nil, err
	}
	id, err := dnsLabel(cmp.Or(in.ExecutionID, in.RunID), "run")
	if err != nil {
		return nil, err
	}
	layout, err := layoutFiles(in.Scenarios, in.Files)
	if err != nil {
		return nil, err
	}
	return &run{
		in:         in,
		res:        res,
		ns:         ns,
		id:         id,
		secret:     cmp.Or(in.SecretName, "typhon-auth"),
		joinSecret: cmp.Or(in.JoinSecretName, scopedName(id, "join")),
		bin:        cmp.Or(in.Binary, "typhon"),
		layout:     layout,
		cmName:     scopedName(id, "scenarios"),
		ctrlName:   scopedName(id, "controller"),
		workerName: scopedName(id, "worker"),
		deadline:   jobDeadlineSeconds(hardEnd(in.Plan), engine.PlanGracefulStop(in.Plan), deadlineSlackFor(res.Replicas, loadOf(in.Plan)), in.Linger),
	}, nil
}

// evidence is where the controller keeps its evidence.
type evidence struct {
	vol    volume
	claim  string // claim name, empty for an emptyDir
	render bool   // the claim is rendered with the run
}

// evidenceStore picks the evidence volume. Evidence in an emptyDir is gone
// as soon as the controller pod ends; Linger keeps the pod up after the
// verdict, and a claim keeps the files after the pod.
func (r *run) evidenceStore() evidence {
	ev := evidence{vol: volume{Name: "evidence", EmptyDir: &struct{}{}}, claim: r.in.EvidenceClaim}
	ev.render = ev.claim == "" && r.in.EvidenceSize != ""
	if ev.render {
		ev.claim = scopedName(r.id, "evidence")
	}
	if ev.claim != "" {
		ev.vol = volume{Name: "evidence", PersistentVolumeClaim: &claimVol{ClaimName: ev.claim}}
	}
	return ev
}

// tlsPlan is how the controller serves: secret is the TLS Secret to mount
// (empty for plaintext) and generated is set when this render created it.
type tlsPlan struct {
	secret    string
	generated *runTLS
	warning   string
}

func (r *run) planTLS() (tlsPlan, error) {
	switch {
	case r.in.TLSSecret != "":
		return tlsPlan{secret: r.in.TLSSecret}, nil
	case r.in.InsecurePlaintext:
		return tlsPlan{warning: "INSECURE: the controller serves plaintext h2c; worker tokens, the plan and evidence cross the network unencrypted"}, nil
	}
	now := time.Now
	if r.in.now != nil {
		now = r.in.now
	}
	t, err := generateRunTLS(r.ctrlName, r.ns, now(), certValidity+time.Duration(r.deadline)*time.Second)
	if err != nil {
		return tlsPlan{}, fmt.Errorf("provisioner: generate TLS: %w", err)
	}
	return tlsPlan{secret: scopedName(r.id, "tls"), generated: &t}, nil
}

// wiring is a container's arguments with its pod's mounts and volumes.
type wiring struct {
	args   []string
	mounts []volumeMount
	vols   []volume
}

func (r *run) scenarioVolume() volume {
	return volume{Name: "scenarios", ConfigMap: &configMapVol{Name: r.cmName, Items: r.layout.items}}
}

func scenarioMnt() volumeMount {
	return volumeMount{Name: "scenarios", MountPath: scenarioMount, ReadOnly: true}
}

func tlsMnt() volumeMount { return volumeMount{Name: "tls", MountPath: tlsMount, ReadOnly: true} }

// The root filesystem is read-only; the engine's scratch space and the
// worker's evidence staging go to /tmp.
func tmpMnt() volumeMount { return volumeMount{Name: "tmp", MountPath: "/tmp"} }

func tmpVolume() volume { return volume{Name: "tmp", EmptyDir: &struct{}{}} }

func (r *run) controllerWiring(evidenceVol volume, tlsSecret string) wiring {
	w := wiring{
		args: []string{
			"controller", "--auto",
			"--listen", fmt.Sprintf("0.0.0.0:%d", controllerPort),
			"--workers", strconv.Itoa(r.res.Replicas),
			"--evidence-dir", evidenceMount,
		},
		mounts: []volumeMount{scenarioMnt(), {Name: "evidence", MountPath: evidenceMount}, tmpMnt()},
		vols:   []volume{r.scenarioVolume(), evidenceVol, tmpVolume()},
	}
	if r.in.Linger > 0 {
		w.args = append(w.args, "--linger", r.in.Linger.String())
	}
	if r.in.MinWorkers > 0 {
		w.args = append(w.args, "--min-workers", strconv.Itoa(r.in.MinWorkers))
	}
	if r.in.MaxArrivals > 0 {
		w.args = append(w.args, "--max-arrivals", strconv.FormatUint(r.in.MaxArrivals, 10))
	}
	if r.in.AllowHighLoad {
		w.args = append(w.args, "--allow-high-load")
	}
	if r.in.ExecutionID != "" {
		w.args = append(w.args, "--execution-id", r.in.ExecutionID, "--image", r.in.Image)
		if r.in.ControllerResume {
			w.args = append(w.args, "--resume")
		}
	}
	w.args = append(w.args, r.logArgs()...)
	if tlsSecret != "" {
		w.mounts = append(w.mounts, tlsMnt())
		w.vols = append(w.vols, volume{Name: "tls", Secret: &secretVol{SecretName: tlsSecret}})
		w.args = append(w.args, "--tls-cert", tlsMount+"/tls.crt", "--tls-key", tlsMount+"/tls.key")
	}
	w.args = append(w.args, r.layout.args...)
	return w
}

// logArgs is the --log-format flag for the controller and worker
// containers, or nothing when RenderInput.LogFormat is empty.
func (r *run) logArgs() []string {
	if r.in.LogFormat == "" {
		return nil
	}
	return []string{"--log-format", r.in.LogFormat}
}

func (r *run) workerWiring(tlsSecret string) wiring {
	addr := fmt.Sprintf("%s.%s.svc:%d", r.ctrlName, r.ns, controllerPort)
	w := wiring{
		args:   []string{"worker", "--controller", addr, "--metrics-listen", fmt.Sprintf(":%d", workerMetricsPort)},
		mounts: []volumeMount{scenarioMnt(), tmpMnt()},
		vols:   []volume{r.scenarioVolume(), tmpVolume()},
	}
	if r.in.AllowHighLoad {
		w.args = append(w.args, "--allow-high-load")
	}
	if r.in.ExecutionID != "" {
		w.args = append(w.args, "--execution-id", r.in.ExecutionID)
	}
	if r.in.SpareWorkers > 0 {
		// Any pod may end up a spare: whichever registers after the slots
		// are full waits for one to fail over.
		w.args = append(w.args, "--spare")
	}
	w.args = append(w.args, r.logArgs()...)
	if tlsSecret != "" {
		// Workers only verify the controller: they get ca.crt and never
		// the controller's private key.
		w.mounts = append(w.mounts, tlsMnt())
		w.vols = append(w.vols, volume{Name: "tls", Secret: &secretVol{
			SecretName: tlsSecret,
			Items:      []keyPath{{Key: "ca.crt", Path: "ca.crt"}},
		}})
		w.args = append(w.args, "--tls-ca", tlsMount+"/ca.crt",
			"--tls-server-name", fmt.Sprintf("%s.%s.svc", r.ctrlName, r.ns))
	}
	w.args = append(w.args, r.layout.args...)
	return w
}

// Finished Jobs are garbage collected: workers after an hour, the
// controller after a day (its logs hold the verdict). The Job's pods
// stay listed until then, but an emptyDir's files do not outlive the
// controller container: copy evidence during Linger or use a claim.
const (
	workerTTL = 3600
	ctrlTTL   = 86400
)

// podAnnotations ask the cluster autoscaler not to move the run's pods: a
// pod evicted mid-run costs the run its validity.
func podAnnotations() map[string]string {
	return map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}
}

func (r *run) scheduling() scheduling {
	return scheduling{nodeSelector: r.in.NodeSelector, tolerations: r.in.Tolerations, priorityClass: r.in.PriorityClass}
}

func (r *run) scenarioConfigMap() object {
	return object{
		APIVersion: "v1", Kind: "ConfigMap",
		Metadata:   meta(r.cmName, r.ns, r.id, "scenarios"),
		Data:       r.layout.data,
		BinaryData: r.layout.binary,
	}
}

func (r *run) controllerService() object {
	return object{
		APIVersion: "v1", Kind: "Service",
		Metadata: meta(r.ctrlName, r.ns, r.id, "controller"),
		Spec: serviceSpec{
			Selector: selectorLabels(r.id, "controller"),
			Ports:    []servicePort{{Name: "grpc", Port: controllerPort, TargetPort: controllerPort}},
		},
	}
}

func (r *run) controllerEnv() []envVar {
	env := []envVar{{Name: "TYPHON_SECRET", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: r.secret, Key: "secret"}}}}
	if r.in.JoinNonce != "" {
		env = append(env, envVar{Name: "TYPHON_JOIN_NONCE", Value: r.in.JoinNonce})
	}
	return env
}

func (r *run) controllerJob(w wiring) object {
	readiness, liveness := controllerProbes()
	backoff := 0
	var failurePolicy *podFailurePolicy
	if r.in.ControllerResume && r.in.ExecutionID != "" {
		// A new controller pod resumes the execution from its journal.
		// Exit codes 1 and 2 are verdicts, 3 a tool error: none of them
		// is retried; only a crash or a lost node starts a new pod.
		backoff = 3
		failurePolicy = &podFailurePolicy{Rules: []podFailureRule{
			{Action: "Ignore", OnPodConditions: []podConditionPattern{{Type: "DisruptionTarget"}}},
			{Action: "FailJob", OnExitCodes: &podExitCodes{ContainerName: "controller", Operator: "In", Values: []int32{1, 2, 3}}},
		}}
	}
	return object{
		APIVersion: "batch/v1", Kind: "Job",
		Metadata: meta(r.ctrlName, r.ns, r.id, "controller"),
		Spec: jobSpec{
			PodFailurePolicy:        failurePolicy,
			BackoffLimit:            new(backoff),
			ActiveDeadlineSeconds:   r.deadline,
			TTLSecondsAfterFinished: new(ctrlTTL),
			Template: podTemplate{
				Metadata: podMeta{Labels: selectorLabels(r.id, "controller"), Annotations: podAnnotations()},
				Spec: r.scheduling().apply(podSpec{
					RestartPolicy:                "Never",
					AutomountServiceAccountToken: new(false),
					SecurityContext:              restrictedPod(),
					Containers: []container{{
						Name: "controller", Image: r.in.Image,
						Command: []string{r.bin}, Args: w.args,
						Env:             r.controllerEnv(),
						Ports:           []containerPort{{Name: "grpc", ContainerPort: controllerPort}},
						VolumeMounts:    w.mounts,
						Resources:       r.in.ControllerResources.apply(controllerResources(r.res.Replicas, loadOf(r.in.Plan))),
						ReadinessProbe:  readiness,
						LivenessProbe:   liveness,
						SecurityContext: restrictedContainer(),
					}},
					Volumes: w.vols,
				}),
			},
		},
	}
}

func (r *run) workerJob(w wiring) object {
	// A pod lost to a node drain or preemption is replaced without using up
	// the backoff budget meant for crashes.
	pods := r.res.Replicas + r.in.SpareWorkers
	backoff := r.res.Replicas
	failurePolicy := &podFailurePolicy{Rules: []podFailureRule{{
		Action:          "Ignore",
		OnPodConditions: []podConditionPattern{{Type: "DisruptionTarget"}},
	}}}
	if r.in.ExecutionID != "" {
		// A strict execution never replaces a worker: the controller
		// refuses a started slot to a newcomer and stops the run when a
		// worker is lost, so a retried pod would only be refused.
		backoff = 0
		failurePolicy = nil
	}
	return object{
		APIVersion: "batch/v1", Kind: "Job",
		Metadata: meta(r.workerName, r.ns, r.id, "worker"),
		Spec: jobSpec{
			Parallelism:             new(pods),
			Completions:             new(pods),
			BackoffLimit:            new(backoff),
			ActiveDeadlineSeconds:   r.deadline,
			TTLSecondsAfterFinished: new(workerTTL),
			PodFailurePolicy:        failurePolicy,
			Template: podTemplate{
				Metadata: podMeta{Labels: selectorLabels(r.id, "worker"), Annotations: podAnnotations()},
				Spec: r.scheduling().apply(podSpec{
					RestartPolicy:                "Never",
					ServiceAccountName:           r.in.ServiceAccount,
					AutomountServiceAccountToken: new(false),
					SecurityContext:              restrictedPod(),
					// Spread workers over nodes so one node's limits do
					// not cap the whole fleet.
					TopologySpreadConstraints: []topologySpread{{
						MaxSkew:           1,
						TopologyKey:       "kubernetes.io/hostname",
						WhenUnsatisfiable: "ScheduleAnyway",
						LabelSelector:     labelSelector{MatchLabels: selectorLabels(r.id, "worker")},
					}},
					Containers: []container{{
						Name: "worker", Image: r.in.Image,
						Command: []string{r.bin}, Args: w.args,
						Env: []envVar{
							// The join token only registers workers of this run;
							// the controller hands each pod a token of its own.
							{Name: "TYPHON_TOKEN", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: r.joinSecret, Key: "token"}}},
							// Each pod name is unique, so each worker has its own
							// identity and a replacement pod gets a new one.
							{Name: "TYPHON_SUBJECT", ValueFrom: &envSource{FieldRef: &fieldRef{FieldPath: "metadata.name"}}},
						},
						Ports:           []containerPort{{Name: "metrics", ContainerPort: workerMetricsPort}},
						VolumeMounts:    w.mounts,
						Resources:       r.in.WorkerResources.apply(workerResources(r.res)),
						SecurityContext: restrictedContainer(),
					}},
					Volumes: w.vols,
				}),
			},
		},
	}
}

// disruptionBudget makes voluntary evictions (node drains) wait for the
// run: an evicted pod would make the fleet verdict invalid. Only the
// controller and workers are covered; both are Jobs with a deadline, so the
// budget cannot block a drain for longer than the run.
func (r *run) disruptionBudget() object {
	return object{
		APIVersion: "policy/v1", Kind: "PodDisruptionBudget",
		Metadata: meta(scopedName(r.id, "pdb"), r.ns, r.id, "run"),
		Spec: pdbSpec{
			MaxUnavailable: new(0),
			Selector: runSelector{
				MatchLabels: map[string]string{"typhon/run-id": r.id, "app.kubernetes.io/name": "typhon"},
				MatchExpressions: []selectorRequirement{{
					Key: "app.kubernetes.io/component", Operator: "In", Values: []string{"controller", "worker"},
				}},
			},
		},
	}
}

// correlatorObjects are the correlator's Service and Job.
func (r *run) correlatorObjects() []any {
	name := scopedName(r.id, "correlator")
	secret := cmp.Or(r.in.CorrelatorSecret, "typhon-correlator")
	return []any{object{
		APIVersion: "v1", Kind: "Service",
		Metadata: meta(name, r.ns, r.id, "correlator"),
		Spec: serviceSpec{
			Selector: selectorLabels(r.id, "correlator"),
			Ports:    []servicePort{{Name: "http", Port: correlatorPort, TargetPort: correlatorPort}},
		},
	}, object{
		// The correlator serves until the run's deadline and is then
		// stopped by the Job controller (it ends DeadlineExceeded,
		// which is expected), so it cannot outlive the run.
		APIVersion: "batch/v1", Kind: "Job",
		Metadata: meta(name, r.ns, r.id, "correlator"),
		Spec: jobSpec{
			Parallelism:             new(1),
			Completions:             new(1),
			BackoffLimit:            new(3),
			ActiveDeadlineSeconds:   r.deadline,
			TTLSecondsAfterFinished: new(workerTTL),
			Template: podTemplate{
				Metadata: podMeta{Labels: selectorLabels(r.id, "correlator")},
				Spec: r.scheduling().apply(podSpec{
					RestartPolicy:                "OnFailure",
					AutomountServiceAccountToken: new(false),
					SecurityContext:              restrictedPod(),
					Containers: []container{{
						Name: "correlator", Image: r.in.Image,
						Command: []string{r.bin}, Args: []string{"correlator", "--listen", fmt.Sprintf("0.0.0.0:%d", correlatorPort)},
						// Every request needs this bearer token.
						Env:             []envVar{{Name: "TYPHON_CORRELATOR_TOKEN", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: secret, Key: "token"}}}},
						Ports:           []containerPort{{Name: "http", ContainerPort: correlatorPort}},
						Resources:       correlatorResources(),
						SecurityContext: restrictedContainer(),
					}},
				}),
			},
		},
	}}
}

func (r *run) tlsSecretObject(name string, t runTLS) object {
	return object{
		APIVersion: "v1", Kind: "Secret",
		Metadata:   meta(name, r.ns, r.id, "tls"),
		Type:       "kubernetes.io/tls",
		StringData: map[string]string{"tls.crt": t.Cert, "tls.key": t.Key, "ca.crt": t.CACert},
	}
}

func (r *run) evidenceClaimObject(name string) object {
	return object{
		APIVersion: "v1", Kind: "PersistentVolumeClaim",
		Metadata: meta(name, r.ns, r.id, "evidence"),
		Spec: claimSpec{
			AccessModes: []string{"ReadWriteOnce"},
			Resources:   claimResources{Requests: map[string]string{"storage": r.in.EvidenceSize}},
		},
	}
}

func (r *run) joinSecretObject() object {
	return object{
		APIVersion: "v1", Kind: "Secret",
		Metadata:   meta(r.joinSecret, r.ns, r.id, "join"),
		Type:       "Opaque",
		StringData: map[string]string{"token": r.in.JoinToken},
	}
}

// cleanupCommand deletes every object kind the run may have rendered.
func cleanupCommand(ns, runID string, claim, serviceMonitor bool) string {
	kinds := "job,service,configmap,secret,poddisruptionbudget,networkpolicy"
	if claim {
		kinds += ",persistentvolumeclaim"
	}
	if serviceMonitor {
		kinds += ",servicemonitor"
	}
	return fmt.Sprintf("kubectl delete -n %s %s -l typhon/run-id=%s", ns, kinds, runID)
}

// encodeManifest writes the header and then each document.
func encodeManifest(head []byte, docs []any) ([]byte, error) {
	var buf bytes.Buffer
	buf.Write(head)
	enc := yaml.NewEncoder(&buf)
	for _, doc := range docs {
		if err := enc.Encode(doc); err != nil {
			return nil, fmt.Errorf("provisioner: encode manifest: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("provisioner: encode manifest: %w", err)
	}
	return buf.Bytes(), nil
}

// HardEnd is the run length the rendered Jobs are sized for: the plan's
// hardEnd, read the way the controller reads it.
func HardEnd(plan *planv0.Plan) time.Duration { return hardEnd(plan) }

// hardEnd reads the plan deadline the way the controller does.
func hardEnd(plan *planv0.Plan) time.Duration {
	n := plan.GetHeader().GetHardEndUnixNano()
	if n >= int64(minHardEnd) {
		return time.Duration(n)
	}
	return defaultHardEnd
}

type object struct {
	APIVersion string            `yaml:"apiVersion"`
	Kind       string            `yaml:"kind"`
	Metadata   objectMeta        `yaml:"metadata"`
	Type       string            `yaml:"type,omitempty"`
	Data       map[string]string `yaml:"data,omitempty"`
	BinaryData map[string]string `yaml:"binaryData,omitempty"`
	StringData map[string]string `yaml:"stringData,omitempty"`
	Spec       any               `yaml:"spec,omitempty"`
}

type objectMeta struct {
	Name      string `yaml:"name"`
	Namespace string `yaml:"namespace"`
	Labels    labels `yaml:"labels"`
}

// labels are the run's labels. Component keeps each workload's selector
// disjoint from the others'.
type labels struct {
	App       string `yaml:"app.kubernetes.io/name"`
	Component string `yaml:"app.kubernetes.io/component"`
	RunID     string `yaml:"typhon/run-id"`
}

func selectorLabels(runID, component string) labels {
	return labels{App: "typhon", Component: component, RunID: runID}
}

func meta(name, ns, runID, component string) objectMeta {
	return objectMeta{Name: name, Namespace: ns, Labels: selectorLabels(runID, component)}
}

type serviceSpec struct {
	Selector labels        `yaml:"selector"`
	Ports    []servicePort `yaml:"ports"`
}

type servicePort struct {
	Name       string `yaml:"name"`
	Port       int    `yaml:"port"`
	TargetPort int    `yaml:"targetPort"`
}

type jobSpec struct {
	Parallelism             *int              `yaml:"parallelism,omitempty"`
	Completions             *int              `yaml:"completions,omitempty"`
	BackoffLimit            *int              `yaml:"backoffLimit"`
	ActiveDeadlineSeconds   int64             `yaml:"activeDeadlineSeconds,omitempty"`
	TTLSecondsAfterFinished *int              `yaml:"ttlSecondsAfterFinished,omitempty"`
	PodFailurePolicy        *podFailurePolicy `yaml:"podFailurePolicy,omitempty"`
	Template                podTemplate       `yaml:"template"`
}

type podFailurePolicy struct {
	Rules []podFailureRule `yaml:"rules"`
}

type podFailureRule struct {
	Action          string                `yaml:"action"`
	OnPodConditions []podConditionPattern `yaml:"onPodConditions,omitempty"`
	OnExitCodes     *podExitCodes         `yaml:"onExitCodes,omitempty"`
}

type podExitCodes struct {
	ContainerName string  `yaml:"containerName,omitempty"`
	Operator      string  `yaml:"operator"`
	Values        []int32 `yaml:"values"`
}

type podConditionPattern struct {
	Type string `yaml:"type"`
}

type pdbSpec struct {
	MaxUnavailable *int        `yaml:"maxUnavailable"`
	Selector       runSelector `yaml:"selector"`
}

type runSelector struct {
	MatchLabels      map[string]string     `yaml:"matchLabels"`
	MatchExpressions []selectorRequirement `yaml:"matchExpressions,omitempty"`
}

type selectorRequirement struct {
	Key      string   `yaml:"key"`
	Operator string   `yaml:"operator"`
	Values   []string `yaml:"values"`
}

type claimSpec struct {
	AccessModes []string       `yaml:"accessModes"`
	Resources   claimResources `yaml:"resources"`
}

type claimResources struct {
	Requests map[string]string `yaml:"requests"`
}

type topologySpread struct {
	MaxSkew           int           `yaml:"maxSkew"`
	TopologyKey       string        `yaml:"topologyKey"`
	WhenUnsatisfiable string        `yaml:"whenUnsatisfiable"`
	LabelSelector     labelSelector `yaml:"labelSelector"`
}

type podSecurity struct {
	RunAsNonRoot   bool            `yaml:"runAsNonRoot"`
	RunAsUser      int64           `yaml:"runAsUser"`
	RunAsGroup     int64           `yaml:"runAsGroup"`
	FSGroup        int64           `yaml:"fsGroup"`
	SeccompProfile *seccompProfile `yaml:"seccompProfile"`
}

type seccompProfile struct {
	Type string `yaml:"type"`
}

type containerSecurity struct {
	AllowPrivilegeEscalation bool         `yaml:"allowPrivilegeEscalation"`
	ReadOnlyRootFilesystem   bool         `yaml:"readOnlyRootFilesystem"`
	Capabilities             capabilities `yaml:"capabilities"`
}

type capabilities struct {
	Drop []string `yaml:"drop"`
}

// nonrootUID is the distroless nonroot user the image runs as. It is
// numeric here because runAsNonRoot cannot verify a named user.
const nonrootUID = 65532

// restrictedPod and restrictedContainer meet the Kubernetes "restricted"
// Pod Security Standard.
func restrictedPod() *podSecurity {
	return &podSecurity{
		RunAsNonRoot: true, RunAsUser: nonrootUID, RunAsGroup: nonrootUID, FSGroup: nonrootUID,
		SeccompProfile: &seccompProfile{Type: "RuntimeDefault"},
	}
}

func restrictedContainer() *containerSecurity {
	return &containerSecurity{ReadOnlyRootFilesystem: true, Capabilities: capabilities{Drop: []string{"ALL"}}}
}

// scopedName is "typhon-<run>-<suffix>", kept within the 63 characters
// a Service or Job name may have. A run id too long to fit is cut and
// given a hash of the whole id, so two long ids still get distinct names.
func scopedName(runID, suffix string) string {
	name := "typhon-" + runID + "-" + suffix
	if len(name) <= 63 {
		return name
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(runID))
	tag := fmt.Sprintf("%08x", h.Sum32())
	keep := 63 - len("typhon-") - len("-"+tag) - len("-"+suffix)
	return "typhon-" + strings.Trim(runID[:keep], "-") + "-" + tag + "-" + suffix
}

type labelSelector struct {
	MatchLabels labels `yaml:"matchLabels"`
}

type podTemplate struct {
	Metadata podMeta `yaml:"metadata"`
	Spec     podSpec `yaml:"spec"`
}

type podMeta struct {
	Labels      labels            `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations,omitempty"`
}

type podSpec struct {
	RestartPolicy                string            `yaml:"restartPolicy,omitempty"`
	ServiceAccountName           string            `yaml:"serviceAccountName,omitempty"`
	PriorityClassName            string            `yaml:"priorityClassName,omitempty"`
	NodeSelector                 map[string]string `yaml:"nodeSelector,omitempty"`
	Tolerations                  []Toleration      `yaml:"tolerations,omitempty"`
	AutomountServiceAccountToken *bool             `yaml:"automountServiceAccountToken,omitempty"`
	SecurityContext              *podSecurity      `yaml:"securityContext,omitempty"`
	TopologySpreadConstraints    []topologySpread  `yaml:"topologySpreadConstraints,omitempty"`
	Containers                   []container       `yaml:"containers"`
	Volumes                      []volume          `yaml:"volumes,omitempty"`
}

type container struct {
	Name         string          `yaml:"name"`
	Image        string          `yaml:"image"`
	Command      []string        `yaml:"command"`
	Args         []string        `yaml:"args,omitempty"`
	Env          []envVar        `yaml:"env,omitempty"`
	Ports        []containerPort `yaml:"ports,omitempty"`
	VolumeMounts []volumeMount   `yaml:"volumeMounts,omitempty"`
	Resources    resourceReqs    `yaml:"resources"`
	// Probes are set on the controller only.
	ReadinessProbe *probe `yaml:"readinessProbe,omitempty"`
	LivenessProbe  *probe `yaml:"livenessProbe,omitempty"`
	// SecurityContext is last so it reads after the workload fields.
	SecurityContext *containerSecurity `yaml:"securityContext,omitempty"`
}

type containerPort struct {
	Name          string `yaml:"name"`
	ContainerPort int    `yaml:"containerPort"`
}

type envVar struct {
	Name      string     `yaml:"name"`
	Value     string     `yaml:"value,omitempty"`
	ValueFrom *envSource `yaml:"valueFrom,omitempty"`
}

type envSource struct {
	SecretKeyRef *keyRef   `yaml:"secretKeyRef,omitempty"`
	FieldRef     *fieldRef `yaml:"fieldRef,omitempty"`
}

type keyRef struct {
	Name string `yaml:"name"`
	Key  string `yaml:"key"`
}

type fieldRef struct {
	FieldPath string `yaml:"fieldPath"`
}

type volume struct {
	Name                  string        `yaml:"name"`
	ConfigMap             *configMapVol `yaml:"configMap,omitempty"`
	EmptyDir              *struct{}     `yaml:"emptyDir,omitempty"`
	PersistentVolumeClaim *claimVol     `yaml:"persistentVolumeClaim,omitempty"`
	Secret                *secretVol    `yaml:"secret,omitempty"`
}

type secretVol struct {
	SecretName string    `yaml:"secretName"`
	Items      []keyPath `yaml:"items,omitempty"`
}

type configMapVol struct {
	Name  string    `yaml:"name"`
	Items []keyPath `yaml:"items,omitempty"`
}

type keyPath struct {
	Key  string `yaml:"key"`
	Path string `yaml:"path"`
}

type claimVol struct {
	ClaimName string `yaml:"claimName"`
}

type volumeMount struct {
	Name      string `yaml:"name"`
	MountPath string `yaml:"mountPath"`
	ReadOnly  bool   `yaml:"readOnly,omitempty"`
}

type resourceReqs struct {
	Requests requests  `yaml:"requests"`
	Limits   *requests `yaml:"limits,omitempty"`
}

type requests struct {
	CPU    string `yaml:"cpu"`
	Memory string `yaml:"memory"`
}

// configKey maps a file name onto the ConfigMap key alphabet [-._a-zA-Z0-9].
func configKey(name string) string {
	var b strings.Builder
	for _, r := range name {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '.' || r == '_'
		if ok {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "scenario.yaml"
	}
	out := b.String()
	if len(out) > 200 { // keys are at most 253 characters, with the index
		out = out[len(out)-200:]
	}
	return out
}

func dnsLabel(raw, fallback string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		s = fallback
	}
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
			prevDash = false
			continue
		}
		if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 63 {
		out = strings.Trim(out[:63], "-")
	}
	if out == "" {
		return "", fmt.Errorf("provisioner: %q is not a legal Kubernetes label", raw)
	}
	return out, nil
}

// fileLayout is where the shipped files land in the scenario mount.
type fileLayout struct {
	size   int               // bytes the ConfigMap stores
	args   []string          // scenario paths in the pod, in argument order
	data   map[string]string // UTF-8 files by ConfigMap key
	binary map[string]string // other files, base64, by ConfigMap key
	items  []keyPath         // key to path under the mount
}

// layoutFiles mounts every file at its path relative to the deepest directory
// that holds them all. Keys are indexed names, since a ConfigMap key cannot
// hold a slash; items put each key back at its relative path. A file named
// twice (an include shared by two scenarios) ships once.
func layoutFiles(scenarios, extra []ScenarioFile) (fileLayout, error) {
	all := append(append([]ScenarioFile(nil), scenarios...), extra...)
	abs, err := absNames(all)
	if err != nil {
		return fileLayout{}, err
	}
	root := commonDir(abs)
	out := fileLayout{data: map[string]string{}}
	at := map[string]string{} // abs path -> path in the pod
	total := 0
	for i, f := range all {
		if mounted, ok := at[abs[i]]; ok {
			if i < len(scenarios) {
				out.args = append(out.args, mounted)
			}
			continue
		}
		rel, err := filepath.Rel(root, abs[i])
		if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
			return fileLayout{}, fmt.Errorf("provisioner: cannot place %s under %s", f.Name, root)
		}
		rel = filepath.ToSlash(rel)
		key := fmt.Sprintf("%02d-%s", len(out.items), configKey(filepath.Base(f.Name)))
		total += len(key) + storedSize(f.Content) + len(rel)
		if total > maxConfigMapBytes {
			return fileLayout{}, fmt.Errorf("provisioner: shipped files exceed %d bytes, over the ConfigMap limit; build large data files into the image", maxConfigMapBytes)
		}
		out.store(key, f.Content)
		out.size = total
		out.items = append(out.items, keyPath{Key: key, Path: rel})
		mounted := scenarioMount + "/" + rel
		at[abs[i]] = mounted
		if i < len(scenarios) {
			out.args = append(out.args, mounted)
		}
	}
	return out, nil
}

func absNames(files []ScenarioFile) ([]string, error) {
	abs := make([]string, len(files))
	for i, f := range files {
		p, err := filepath.Abs(f.Name)
		if err != nil {
			return nil, fmt.Errorf("provisioner: %s: %w", f.Name, err)
		}
		abs[i] = p
	}
	return abs, nil
}

// storedSize is the bytes the API server counts for a file's value:
// base64 for files that are not UTF-8.
func storedSize(content []byte) int {
	if utf8.Valid(content) {
		return len(content)
	}
	return base64.StdEncoding.EncodedLen(len(content))
}

// store puts content under key, in data when it is UTF-8 and base64 in
// binary otherwise.
func (l *fileLayout) store(key string, content []byte) {
	if utf8.Valid(content) {
		l.data[key] = string(content)
		return
	}
	if l.binary == nil {
		l.binary = map[string]string{}
	}
	l.binary[key] = base64.StdEncoding.EncodeToString(content)
}

// commonDir is the deepest directory that contains every path.
func commonDir(paths []string) string {
	if len(paths) == 0 {
		return string(filepath.Separator)
	}
	root := filepath.Dir(paths[0])
	for _, p := range paths[1:] {
		for !within(root, p) {
			parent := filepath.Dir(root)
			if parent == root {
				break
			}
			root = parent
		}
	}
	return root
}

func within(dir, path string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// SupportFiles reads the files a compiled run needs besides its scenarios:
// the includes the compiler read (visited, as compiler.Options.Visit reports
// them) and the csv and jsonl data sources, which resolve next to the first
// scenario as they do at run time. A data source with an absolute path is an
// error, since the pod cannot see the machine that renders.
func SupportFiles(scenarios, visited []string, plan *planv0.Plan) ([]ScenarioFile, error) {
	if len(scenarios) == 0 {
		return nil, errors.New("provisioner: no scenarios")
	}
	seen := map[string]bool{}
	for _, p := range scenarios {
		if a, err := filepath.Abs(p); err == nil {
			seen[a] = true
		}
	}
	var names []string
	add := func(p string) error {
		a, err := filepath.Abs(p)
		if err != nil {
			return fmt.Errorf("provisioner: %s: %w", p, err)
		}
		if !seen[a] {
			seen[a] = true
			names = append(names, p)
		}
		return nil
	}
	for _, p := range visited {
		if err := add(p); err != nil {
			return nil, err
		}
	}
	data, err := dataFiles(filepath.Dir(scenarios[0]), plan)
	if err != nil {
		return nil, err
	}
	for _, p := range data {
		if err := add(p); err != nil {
			return nil, err
		}
	}
	// A plan that starts sidecar adapters needs their pins beside it on
	// every worker: without adapters.lock a worker refuses to start them.
	if sc, _ := extadapter.FromPlan(plan); len(sc) > 0 {
		lock := filepath.Join(filepath.Dir(scenarios[0]), extadapter.LockFile)
		if _, err := os.Stat(lock); err == nil {
			if err := add(lock); err != nil {
				return nil, err
			}
		}
	}
	return readFiles(names)
}

// dataFiles are the paths of the plan's csv and jsonl data sources,
// resolved against base.
func dataFiles(base string, plan *planv0.Plan) ([]string, error) {
	var out []string
	for _, ds := range plan.GetDataSources() {
		switch strings.TrimSpace(ds.GetFormat()) {
		case "csv", "jsonl":
		default:
			continue
		}
		loc := ds.GetLocation()
		if loc == "" {
			continue
		}
		if filepath.IsAbs(loc) {
			return nil, fmt.Errorf("provisioner: data source %s is an absolute path; use a path relative to the scenario so it ships with it", loc)
		}
		out = append(out, filepath.Join(base, loc))
	}
	return out, nil
}

func readFiles(names []string) ([]ScenarioFile, error) {
	files := make([]ScenarioFile, 0, len(names))
	for _, p := range names {
		body, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("provisioner: %w", err)
		}
		files = append(files, ScenarioFile{Name: p, Content: body})
	}
	return files, nil
}

// jobDeadlineSeconds adds the Job's time parts in seconds, saturating
// instead of wrapping: an absurd graceful stop must not turn into a
// negative activeDeadlineSeconds.
func jobDeadlineSeconds(parts ...time.Duration) int64 {
	var total time.Duration
	for _, p := range parts {
		if p <= 0 {
			continue
		}
		if total > math.MaxInt64-p {
			return int64(math.MaxInt64 / time.Second)
		}
		total += p
	}
	return int64(total / time.Second)
}
