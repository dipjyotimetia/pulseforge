// Package provisioner estimates replica resources from a plan and renders the
// Kubernetes objects for one distributed run. It does not talk to a cluster.
//
// The rendered run is self-driving: a controller Job runs
// `pulseforge controller --auto`, which waits for every worker, starts the
// run, merges evidence, and exits with the fleet verdict code. Worker pods
// come from a Job that replaces failed pods; a replacement takes over the
// dead worker's slot once that worker's lease lapses.
package provisioner

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

const (
	controllerPort = 9090
	correlatorPort = 9091
	scenarioMount  = "/etc/pulseforge/scenarios"
	evidenceMount  = "/var/lib/pulseforge/evidence"
	tlsMount       = "/etc/pulseforge/tls"
	// minHardEnd and defaultHardEnd mirror the controller's reading of
	// Header.hard_end_unix_nano as a duration.
	minHardEnd     = time.Second
	defaultHardEnd = 30 * time.Second
	// deadlineSlack covers worker registration, upload, and the finish grace.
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
// YAML passed to `pulseforge controller` and `pulseforge worker`, in argument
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
	Plan      *planv0.Plan
	// Scenarios are the files the plan was compiled from. They ship in a
	// ConfigMap so the controller and every worker compile the same plan.
	Scenarios []ScenarioFile
	// Files are the includes and data files the scenarios read. They ship in
	// the same ConfigMap, at the same paths relative to the scenarios.
	Files []ScenarioFile
	// SecretName is an existing Secret whose key "secret" holds the auth
	// secret. Empty is "pulseforge-auth". Only the controller mounts it, and
	// its value is never rendered.
	SecretName string
	// JoinSecretName is the Secret whose key "token" holds the run's join
	// token (`pulseforge token --role join --subject <run id>`). Workers
	// register with it and get a token of their own back, so no worker pod
	// holds the auth secret. Empty is "pulseforge-join".
	JoinSecretName string
	// JoinToken, when set, renders the JoinSecretName Secret with this
	// token. Leave it empty to reference a Secret created separately.
	JoinToken string
	// Binary is the executable inside Image. Empty is "pulseforge".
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
	// must name pulseforge-controller.<namespace>.svc.
	TLSSecret string
	// CorrelatorSecret is the Secret whose key "token" the correlator
	// requires as a bearer token. Empty is "pulseforge-correlator".
	CorrelatorSecret string
}

// Calibrate estimates per-worker CPU and memory, and the worker replica count.
// The plan's in-flight ceilings are spread across the replicas.
// A nil plan returns an error. workers below 1 is one replica.
func Calibrate(plan *planv0.Plan, workers int) (Resources, error) {
	if plan == nil {
		return Resources{}, errors.New("provisioner: nil plan")
	}
	replicas := workers
	if replicas < 1 {
		replicas = 1
	}
	var sum int64
	for _, sc := range plan.GetScenarios() {
		if sc == nil {
			continue
		}
		sum += int64(sc.GetInFlightCeiling())
	}
	perReplica := (sum + int64(replicas) - 1) / int64(replicas)
	cpu := int64(250) + 50*perReplica
	mem := int64(128) + 32*int64(len(plan.GetScenarios()))
	return Resources{
		CPUMillis: clamp(cpu, 250, 4000),
		MemoryMi:  clamp(mem, 128, 2048),
		Replicas:  replicas,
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

// Render writes, in order: the scenario ConfigMap, the controller Service,
// the controller Job, the worker Job, and (with Correlator) the correlator
// Deployment. Image and at least one scenario file are required.
// An empty namespace is pulseforge.
func Render(in RenderInput) ([]byte, error) {
	if strings.TrimSpace(in.Image) == "" {
		return nil, errors.New("provisioner: image is required")
	}
	if len(in.Scenarios) == 0 {
		return nil, errors.New("provisioner: at least one scenario file is required")
	}
	res, err := Calibrate(in.Plan, in.Workers)
	if err != nil {
		return nil, err
	}
	ns, err := dnsLabel(in.Namespace, "pulseforge")
	if err != nil {
		return nil, err
	}
	runID, err := dnsLabel(in.RunID, "run")
	if err != nil {
		return nil, err
	}
	secret := in.SecretName
	if secret == "" {
		secret = "pulseforge-auth"
	}
	joinSecret := in.JoinSecretName
	if joinSecret == "" {
		joinSecret = "pulseforge-join"
	}
	bin := in.Binary
	if bin == "" {
		bin = "pulseforge"
	}

	layout, err := layoutFiles(in.Scenarios, in.Files)
	if err != nil {
		return nil, err
	}
	paths := layout.args
	data, binary, items := layout.data, layout.binary, layout.items
	// Object names carry the run id, so two runs can share a namespace
	// without one's apply replacing the other's ConfigMap or Jobs.
	cmName := scopedName(runID, "scenarios")
	ctrlName := scopedName(runID, "controller")
	workerName := scopedName(runID, "worker")
	addr := fmt.Sprintf("%s.%s.svc:%d", ctrlName, ns, controllerPort)

	secretEnv := envVar{Name: "PULSEFORGE_SECRET", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: secret, Key: "secret"}}}
	joinEnv := envVar{Name: "PULSEFORGE_TOKEN", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: joinSecret, Key: "token"}}}
	scenarioVol := volume{Name: "scenarios", ConfigMap: &configMapVol{Name: cmName, Items: items}}
	scenarioMnt := volumeMount{Name: "scenarios", MountPath: scenarioMount, ReadOnly: true}
	// The root filesystem is read-only; the engine's scratch space and
	// the worker's evidence staging go to /tmp.
	tmpVol := volume{Name: "tmp", EmptyDir: &struct{}{}}
	tmpMnt := volumeMount{Name: "tmp", MountPath: "/tmp"}
	evidenceVol := volume{Name: "evidence", EmptyDir: &struct{}{}}
	if in.EvidenceClaim != "" {
		evidenceVol = volume{Name: "evidence", PersistentVolumeClaim: &claimVol{ClaimName: in.EvidenceClaim}}
	}

	small := resourceReqs{Requests: requests{CPU: "250m", Memory: "128Mi"}}
	workerReq := resourceReqs{Requests: requests{CPU: fmt.Sprintf("%dm", res.CPUMillis), Memory: fmt.Sprintf("%dMi", res.MemoryMi)}}

	ctrlArgs := []string{
		"controller", "--auto",
		"--listen", fmt.Sprintf("0.0.0.0:%d", controllerPort),
		"--workers", strconv.Itoa(res.Replicas),
		"--evidence-dir", evidenceMount,
	}
	workerArgs := []string{"worker", "--controller", addr}
	ctrlMounts := []volumeMount{scenarioMnt, {Name: "evidence", MountPath: evidenceMount}, tmpMnt}
	ctrlVols := []volume{scenarioVol, evidenceVol, tmpVol}
	workerMounts := []volumeMount{scenarioMnt, tmpMnt}
	workerVols := []volume{scenarioVol, tmpVol}
	if in.TLSSecret != "" {
		tlsVol := volume{Name: "tls", Secret: &secretVol{SecretName: in.TLSSecret}}
		tlsMnt := volumeMount{Name: "tls", MountPath: tlsMount, ReadOnly: true}
		ctrlMounts = append(ctrlMounts, tlsMnt)
		ctrlVols = append(ctrlVols, tlsVol)
		// Workers only verify the controller: they get ca.crt and never
		// the controller's private key.
		workerMounts = append(workerMounts, tlsMnt)
		workerVols = append(workerVols, volume{Name: "tls", Secret: &secretVol{
			SecretName: in.TLSSecret,
			Items:      []keyPath{{Key: "ca.crt", Path: "ca.crt"}},
		}})
		ctrlArgs = append(ctrlArgs, "--tls-cert", tlsMount+"/tls.crt", "--tls-key", tlsMount+"/tls.key")
		workerArgs = append(workerArgs, "--tls-ca", tlsMount+"/ca.crt",
			"--tls-server-name", fmt.Sprintf("%s.%s.svc", ctrlName, ns))
	}
	ctrlArgs = append(ctrlArgs, paths...)
	workerArgs = append(workerArgs, paths...)

	deadline := int64((hardEnd(in.Plan) + deadlineSlack) / time.Second)
	zero := 0
	one := int32(1)
	workerBackoff := res.Replicas
	// Finished Jobs are garbage collected: workers after an hour, the
	// controller after a day, which leaves time to copy its evidence.
	workerTTL := 3600
	ctrlTTL := 86400
	noToken := false
	// A pod evicted mid-run costs the run its validity, so the cluster
	// autoscaler is asked not to move them.
	podAnn := map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}
	docs := []any{
		object{
			APIVersion: "v1", Kind: "ConfigMap",
			Metadata:   meta(cmName, ns, runID, "scenarios"),
			Data:       data,
			BinaryData: binary,
		},
		object{
			APIVersion: "v1", Kind: "Service",
			Metadata: meta(ctrlName, ns, runID, "controller"),
			Spec: serviceSpec{
				Selector: selectorLabels(runID, "controller"),
				Ports:    []servicePort{{Name: "grpc", Port: controllerPort, TargetPort: controllerPort}},
			},
		},
		object{
			APIVersion: "batch/v1", Kind: "Job",
			Metadata: meta(ctrlName, ns, runID, "controller"),
			Spec: jobSpec{
				BackoffLimit:            &zero,
				ActiveDeadlineSeconds:   deadline,
				TTLSecondsAfterFinished: &ctrlTTL,
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "controller"), Annotations: podAnn},
					Spec: podSpec{
						RestartPolicy:                "Never",
						AutomountServiceAccountToken: &noToken,
						SecurityContext:              restrictedPod(),
						Containers: []container{{
							Name: "controller", Image: in.Image,
							Command: []string{bin}, Args: ctrlArgs,
							Env:             []envVar{secretEnv},
							Ports:           []containerPort{{Name: "grpc", ContainerPort: controllerPort}},
							VolumeMounts:    ctrlMounts,
							Resources:       small,
							SecurityContext: restrictedContainer(),
						}},
						Volumes: ctrlVols,
					},
				},
			},
		},
		object{
			APIVersion: "batch/v1", Kind: "Job",
			Metadata: meta(workerName, ns, runID, "worker"),
			Spec: jobSpec{
				Parallelism:             &res.Replicas,
				Completions:             &res.Replicas,
				BackoffLimit:            &workerBackoff,
				ActiveDeadlineSeconds:   deadline,
				TTLSecondsAfterFinished: &workerTTL,
				// A pod lost to a node drain or preemption is replaced
				// without using up the backoff budget meant for crashes.
				PodFailurePolicy: &podFailurePolicy{Rules: []podFailureRule{{
					Action:          "Ignore",
					OnPodConditions: []podConditionPattern{{Type: "DisruptionTarget"}},
				}}},
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "worker"), Annotations: podAnn},
					Spec: podSpec{
						RestartPolicy:                "Never",
						AutomountServiceAccountToken: &noToken,
						SecurityContext:              restrictedPod(),
						// Spread workers over nodes so one node's limits do
						// not cap the whole fleet.
						TopologySpreadConstraints: []topologySpread{{
							MaxSkew:           1,
							TopologyKey:       "kubernetes.io/hostname",
							WhenUnsatisfiable: "ScheduleAnyway",
							LabelSelector:     labelSelector{MatchLabels: selectorLabels(runID, "worker")},
						}},
						Containers: []container{{
							Name: "worker", Image: in.Image,
							Command: []string{bin}, Args: workerArgs,
							Env: []envVar{
								// The join token only registers workers of this run;
								// the controller hands each pod a token of its own.
								joinEnv,
								// Each pod name is unique, so each worker has its own
								// identity and a replacement pod gets a new one.
								{Name: "PULSEFORGE_SUBJECT", ValueFrom: &envSource{FieldRef: &fieldRef{FieldPath: "metadata.name"}}},
							},
							VolumeMounts:    workerMounts,
							Resources:       workerReq,
							SecurityContext: restrictedContainer(),
						}},
						Volumes: workerVols,
					},
				},
			},
		},
		// Voluntary evictions (node drains) wait for the run: an evicted
		// pod would make the fleet verdict invalid.
		object{
			APIVersion: "policy/v1", Kind: "PodDisruptionBudget",
			Metadata: meta(scopedName(runID, "pdb"), ns, runID, "controller"),
			Spec: pdbSpec{
				MaxUnavailable: &zero,
				Selector:       runSelector{MatchLabels: map[string]string{"pulseforge/run-id": runID, "app.kubernetes.io/name": "pulseforge"}},
			},
		},
	}
	if in.Correlator {
		corrName := scopedName(runID, "correlator")
		corrSecret := in.CorrelatorSecret
		if corrSecret == "" {
			corrSecret = "pulseforge-correlator"
		}
		docs = append(docs, object{
			APIVersion: "v1", Kind: "Service",
			Metadata: meta(corrName, ns, runID, "correlator"),
			Spec: serviceSpec{
				Selector: selectorLabels(runID, "correlator"),
				Ports:    []servicePort{{Name: "http", Port: correlatorPort, TargetPort: correlatorPort}},
			},
		}, object{
			APIVersion: "apps/v1", Kind: "Deployment",
			Metadata: meta(corrName, ns, runID, "correlator"),
			Spec: deploySpec{
				Replicas: &one,
				Selector: labelSelector{MatchLabels: selectorLabels(runID, "correlator")},
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "correlator")},
					Spec: podSpec{
						AutomountServiceAccountToken: &noToken,
						SecurityContext:              restrictedPod(),
						Containers: []container{{
							Name: "correlator", Image: in.Image,
							Command: []string{bin}, Args: []string{"correlator", "--listen", fmt.Sprintf("0.0.0.0:%d", correlatorPort)},
							// Every request needs this bearer token.
							Env:             []envVar{{Name: "PULSEFORGE_CORRELATOR_TOKEN", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: corrSecret, Key: "token"}}}},
							Ports:           []containerPort{{Name: "http", ContainerPort: correlatorPort}},
							Resources:       small,
							SecurityContext: restrictedContainer(),
						}},
					},
				},
			},
		})
	}
	if in.JoinToken != "" {
		docs = append(docs, object{
			APIVersion: "v1", Kind: "Secret",
			Metadata:   meta(joinSecret, ns, runID, "join"),
			Type:       "Opaque",
			StringData: map[string]string{"token": in.JoinToken},
		})
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	for _, doc := range docs {
		if err := enc.Encode(doc); err != nil {
			return nil, err
		}
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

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
	RunID     string `yaml:"pulseforge/run-id"`
}

func selectorLabels(runID, component string) labels {
	return labels{App: "pulseforge", Component: component, RunID: runID}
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
	OnPodConditions []podConditionPattern `yaml:"onPodConditions"`
}

type podConditionPattern struct {
	Type string `yaml:"type"`
}

type pdbSpec struct {
	MaxUnavailable *int        `yaml:"maxUnavailable"`
	Selector       runSelector `yaml:"selector"`
}

type runSelector struct {
	MatchLabels map[string]string `yaml:"matchLabels"`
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

// scopedName is "pulseforge-<run>-<suffix>", kept within the 63 characters
// a Service or Job name may have. A run id too long to fit is cut and
// given a hash of the whole id, so two long ids still get distinct names.
func scopedName(runID, suffix string) string {
	name := "pulseforge-" + runID + "-" + suffix
	if len(name) <= 63 {
		return name
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(runID))
	tag := fmt.Sprintf("%08x", h.Sum32())
	keep := 63 - len("pulseforge-") - len("-"+tag) - len("-"+suffix)
	return "pulseforge-" + strings.Trim(runID[:keep], "-") + "-" + tag + "-" + suffix
}

type deploySpec struct {
	Replicas *int32        `yaml:"replicas"`
	Selector labelSelector `yaml:"selector"`
	Template podTemplate   `yaml:"template"`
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
	RestartPolicy                string           `yaml:"restartPolicy,omitempty"`
	AutomountServiceAccountToken *bool            `yaml:"automountServiceAccountToken,omitempty"`
	SecurityContext              *podSecurity     `yaml:"securityContext,omitempty"`
	TopologySpreadConstraints    []topologySpread `yaml:"topologySpreadConstraints,omitempty"`
	Containers                   []container      `yaml:"containers"`
	Volumes                      []volume         `yaml:"volumes,omitempty"`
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
	Requests requests `yaml:"requests"`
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
	abs := make([]string, len(all))
	for i, f := range all {
		p, err := filepath.Abs(f.Name)
		if err != nil {
			return fileLayout{}, fmt.Errorf("provisioner: %s: %w", f.Name, err)
		}
		abs[i] = p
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
		// The API server counts the stored bytes: keys, and base64 for
		// files that are not UTF-8.
		size := len(f.Content)
		if !utf8.Valid(f.Content) {
			size = base64.StdEncoding.EncodedLen(size)
		}
		total += len(key) + size + len(rel)
		if total > maxConfigMapBytes {
			return fileLayout{}, fmt.Errorf("provisioner: shipped files exceed %d bytes, over the ConfigMap limit; build large data files into the image", maxConfigMapBytes)
		}
		if utf8.Valid(f.Content) {
			out.data[key] = string(f.Content)
		} else {
			if out.binary == nil {
				out.binary = map[string]string{}
			}
			out.binary[key] = base64.StdEncoding.EncodeToString(f.Content)
		}
		out.items = append(out.items, keyPath{Key: key, Path: rel})
		mounted := scenarioMount + "/" + rel
		at[abs[i]] = mounted
		if i < len(scenarios) {
			out.args = append(out.args, mounted)
		}
	}
	return out, nil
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
	base := filepath.Dir(scenarios[0])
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
		if err := add(filepath.Join(base, loc)); err != nil {
			return nil, err
		}
	}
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
