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
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

const (
	controllerPort = 9090
	scenarioMount  = "/etc/pulseforge/scenarios"
	evidenceMount  = "/var/lib/pulseforge/evidence"
	tlsMount       = "/etc/pulseforge/tls"
	// minHardEnd and defaultHardEnd mirror the controller's reading of
	// Header.hard_end_unix_nano as a duration.
	minHardEnd     = time.Second
	defaultHardEnd = 30 * time.Second
	// deadlineSlack covers worker registration, upload, and the finish grace.
	deadlineSlack = 10 * time.Minute
)

// Resources is the per-replica request and the worker replica count.
type Resources struct {
	CPUMillis int
	MemoryMi  int
	Replicas  int
}

// ScenarioFile is one scenario YAML passed to `pulseforge controller` and
// `pulseforge worker`, in argument order (the first is the base, the rest
// are overlays).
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
	// SecretName is an existing Secret whose key "secret" holds the auth
	// secret. Empty is "pulseforge-auth". The secret value is never rendered.
	SecretName string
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
	bin := in.Binary
	if bin == "" {
		bin = "pulseforge"
	}

	data := map[string]string{}
	var paths []string
	for i, f := range in.Scenarios {
		key := fmt.Sprintf("%02d-%s", i, configKey(filepath.Base(f.Name)))
		data[key] = string(f.Content)
		paths = append(paths, scenarioMount+"/"+key)
	}
	cmName := "pulseforge-scenarios"
	ctrlName := "pulseforge-controller"
	addr := fmt.Sprintf("%s.%s.svc:%d", ctrlName, ns, controllerPort)

	secretEnv := envVar{Name: "PULSEFORGE_SECRET", ValueFrom: &envSource{SecretKeyRef: &keyRef{Name: secret, Key: "secret"}}}
	scenarioVol := volume{Name: "scenarios", ConfigMap: &configMapVol{Name: cmName}}
	scenarioMnt := volumeMount{Name: "scenarios", MountPath: scenarioMount, ReadOnly: true}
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
	ctrlMounts := []volumeMount{scenarioMnt, {Name: "evidence", MountPath: evidenceMount}}
	ctrlVols := []volume{scenarioVol, evidenceVol}
	workerMounts := []volumeMount{scenarioMnt}
	workerVols := []volume{scenarioVol}
	if in.TLSSecret != "" {
		tlsVol := volume{Name: "tls", Secret: &secretVol{SecretName: in.TLSSecret}}
		tlsMnt := volumeMount{Name: "tls", MountPath: tlsMount, ReadOnly: true}
		ctrlMounts = append(ctrlMounts, tlsMnt)
		ctrlVols = append(ctrlVols, tlsVol)
		workerMounts = append(workerMounts, tlsMnt)
		workerVols = append(workerVols, tlsVol)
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
	docs := []any{
		object{
			APIVersion: "v1", Kind: "ConfigMap",
			Metadata: meta(cmName, ns, runID, "scenarios"),
			Data:     data,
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
				BackoffLimit:          &zero,
				ActiveDeadlineSeconds: deadline,
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "controller")},
					Spec: podSpec{
						RestartPolicy: "Never",
						Containers: []container{{
							Name: "controller", Image: in.Image,
							Command: []string{bin}, Args: ctrlArgs,
							Env:          []envVar{secretEnv},
							Ports:        []containerPort{{Name: "grpc", ContainerPort: controllerPort}},
							VolumeMounts: ctrlMounts,
							Resources:    small,
						}},
						Volumes: ctrlVols,
					},
				},
			},
		},
		object{
			APIVersion: "batch/v1", Kind: "Job",
			Metadata: meta("pulseforge-worker", ns, runID, "worker"),
			Spec: jobSpec{
				Parallelism:           &res.Replicas,
				Completions:           &res.Replicas,
				BackoffLimit:          &workerBackoff,
				ActiveDeadlineSeconds: deadline,
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "worker")},
					Spec: podSpec{
						RestartPolicy: "Never",
						Containers: []container{{
							Name: "worker", Image: in.Image,
							Command: []string{bin}, Args: workerArgs,
							Env: []envVar{
								secretEnv,
								// Each pod name is unique, so each worker has its own
								// identity and a replacement pod gets a new one.
								{Name: "PULSEFORGE_SUBJECT", ValueFrom: &envSource{FieldRef: &fieldRef{FieldPath: "metadata.name"}}},
							},
							VolumeMounts: workerMounts,
							Resources:    workerReq,
						}},
						Volumes: workerVols,
					},
				},
			},
		},
	}
	if in.Correlator {
		docs = append(docs, object{
			APIVersion: "apps/v1", Kind: "Deployment",
			Metadata: meta("pulseforge-correlator", ns, runID, "correlator"),
			Spec: deploySpec{
				Replicas: &one,
				Selector: labelSelector{MatchLabels: selectorLabels(runID, "correlator")},
				Template: podTemplate{
					Metadata: podMeta{Labels: selectorLabels(runID, "correlator")},
					Spec: podSpec{
						Containers: []container{{
							Name: "correlator", Image: in.Image,
							Command: []string{bin}, Args: []string{"correlator", "--listen", "0.0.0.0:9091"},
							Resources: small,
						}},
					},
				},
			},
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
	if n >= int64(minHardEnd) && time.Duration(n) <= 7*24*time.Hour {
		return time.Duration(n)
	}
	return defaultHardEnd
}

type object struct {
	APIVersion string            `yaml:"apiVersion"`
	Kind       string            `yaml:"kind"`
	Metadata   objectMeta        `yaml:"metadata"`
	Data       map[string]string `yaml:"data,omitempty"`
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
	Parallelism           *int        `yaml:"parallelism,omitempty"`
	Completions           *int        `yaml:"completions,omitempty"`
	BackoffLimit          *int        `yaml:"backoffLimit"`
	ActiveDeadlineSeconds int64       `yaml:"activeDeadlineSeconds,omitempty"`
	Template              podTemplate `yaml:"template"`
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
	Labels labels `yaml:"labels"`
}

type podSpec struct {
	RestartPolicy string      `yaml:"restartPolicy,omitempty"`
	Containers    []container `yaml:"containers"`
	Volumes       []volume    `yaml:"volumes,omitempty"`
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
	SecretName string `yaml:"secretName"`
}

type configMapVol struct {
	Name string `yaml:"name"`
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
	return b.String()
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
