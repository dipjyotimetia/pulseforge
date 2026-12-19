package provisioner

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// workerMetricsPort is where each worker serves live Prometheus metrics.
	workerMetricsPort = 9464
	// clientApplyLimit is the most a ConfigMap can hold and still be applied
	// with client-side `kubectl apply`, which copies the whole object into
	// the kubectl.kubernetes.io/last-applied-configuration annotation
	// (annotations are capped at 256 KiB in all).
	clientApplyLimit = 256 << 10
	// certValidity is how long a rendered controller certificate is valid
	// on top of the run's own deadline. Re-render for each run.
	certValidity = 30 * 24 * time.Hour
)

// Manifest is one rendered run.
type Manifest struct {
	// YAML is the multi-document manifest, starting with a comment header
	// that names the apply and cleanup commands and repeats any warnings.
	YAML []byte
	// Warnings are things the operator should know before applying.
	Warnings []string
	// Cleanup is a one-line kubectl command that deletes every object of
	// the run. Static YAML cannot carry an ownerReference to a Job's UID,
	// so every object carries the typhon/run-id label instead.
	Cleanup string
	// Sensitive is true when the manifest holds a credential (a generated
	// TLS private key or a minted join token); write it owner-only.
	Sensitive bool
	// ExecutionID is the strict execution the manifest runs, or "".
	ExecutionID string
	// Purge deletes a strict execution's evidence claim. Run it only after
	// `typhon collect` exported the evidence.
	Purge string
}

// ContainerResources overrides a container's requests and limits. Empty
// fields keep the rendered default. Values are Kubernetes quantities.
type ContainerResources struct {
	CPURequest, MemoryRequest, CPULimit, MemoryLimit string
}

var quantityRE = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?(m|k|Ki|M|Mi|G|Gi|T|Ti|P|Pi|E|Ei)?$`)

// ParseContainerResources reads "requests.cpu=500m,limits.memory=1Gi".
// Keys are requests.cpu, requests.memory, limits.cpu and limits.memory.
func ParseContainerResources(s string) (ContainerResources, error) {
	var r ContainerResources
	if strings.TrimSpace(s) == "" {
		return r, nil
	}
	for kv := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		v = strings.TrimSpace(v)
		if !ok || !quantityRE.MatchString(v) {
			return r, fmt.Errorf("provisioner: resources %q: want key=quantity, e.g. limits.memory=1Gi", kv)
		}
		switch strings.TrimSpace(k) {
		case "requests.cpu", "cpu":
			r.CPURequest = v
		case "requests.memory", "memory":
			r.MemoryRequest = v
		case "limits.cpu":
			r.CPULimit = v
		case "limits.memory":
			r.MemoryLimit = v
		default:
			return r, fmt.Errorf("provisioner: resources key %q: want requests.cpu, requests.memory, limits.cpu or limits.memory", k)
		}
	}
	return r, nil
}

func (o ContainerResources) apply(r resourceReqs) resourceReqs {
	if r.Limits == nil {
		r.Limits = &requests{}
	}
	lim := *r.Limits
	set := func(dst *string, v string) {
		if v != "" {
			*dst = v
		}
	}
	set(&r.Requests.CPU, o.CPURequest)
	set(&r.Requests.Memory, o.MemoryRequest)
	set(&lim.CPU, o.CPULimit)
	set(&lim.Memory, o.MemoryLimit)
	r.Limits = &lim
	return r
}

// ParseKeyValues reads "k=v,k2=v2" (node selectors and pod labels).
func ParseKeyValues(s string) (map[string]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for kv := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("provisioner: %q: want key=value", kv)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}

// Toleration is a pod toleration.
type Toleration struct {
	Key      string `yaml:"key,omitempty"`
	Operator string `yaml:"operator,omitempty"`
	Value    string `yaml:"value,omitempty"`
	Effect   string `yaml:"effect,omitempty"`
}

// ParseToleration reads "key[=value][:Effect]". Without a value the
// operator is Exists.
func ParseToleration(s string) (Toleration, error) {
	s = strings.TrimSpace(s)
	var t Toleration
	if s == "" {
		return t, fmt.Errorf("provisioner: empty toleration")
	}
	body, effect, _ := strings.Cut(s, ":")
	switch effect {
	case "", "NoSchedule", "PreferNoSchedule", "NoExecute":
		t.Effect = effect
	default:
		return t, fmt.Errorf("provisioner: toleration %q: effect must be NoSchedule, PreferNoSchedule or NoExecute", s)
	}
	k, v, hasValue := strings.Cut(body, "=")
	t.Key = k
	if hasValue {
		t.Operator, t.Value = "Equal", v
	} else {
		t.Operator = "Exists"
	}
	if t.Key == "" && t.Operator == "Equal" {
		return t, fmt.Errorf("provisioner: toleration %q: a value needs a key", s)
	}
	return t, nil
}

// controllerCPU is the controller's CPU limit for a fleet: the merge runs
// its buckets and series in parallel, and uploads are admitted one per CPU.
func controllerCPU(workers int) int {
	switch {
	case workers <= 50:
		return 2
	case workers <= 200:
		return 4
	}
	return 8
}

// controllerResources sizes the controller from the fleet and the plan.
// It keeps per worker its session state and, per upload, an index of the intervals and the run-total
// histograms (~4 KiB per series), holds the uploads it is reading (one per
// CPU, 4 to 16, each about one bundle twice over) and merges a window of
// at most 256 MiB of intervals at a time:
//
//	memory = 512Mi + workers x (4Mi + series x 4KiB + intervals x 0.1KiB)
//	         + uploads x 2 x series x intervals x 0.5KiB
//
// requested, with twice that as the limit, from 256Mi to 16Gi. The CPU
// limit is 2 up to 50 workers, 4 up to 200 and 8 beyond; a fleet over 50
// workers requests half of it. --controller-resources overrides it.
func controllerResources(workers int, l planLoad) resourceReqs {
	cpu := controllerCPU(workers)
	uploads := int64(min(max(cpu, 4), 16))
	w := int64(max(workers, 1))
	kib := int64(512*1024) +
		w*(4*1024+l.series*4+l.intervals/10) +
		uploads*2*l.series*l.intervals/2
	mem := clamp(kib/1024, 256, 16384)
	req := "250m"
	if workers > 50 {
		req = fmt.Sprintf("%dm", cpu*500)
	}
	return resourceReqs{
		Requests: requests{CPU: req, Memory: fmt.Sprintf("%dMi", mem)},
		Limits:   &requests{CPU: strconv.Itoa(cpu), Memory: fmt.Sprintf("%dMi", 2*mem)},
	}
}

// mergeNanosPerHist is the controller's merge cost per interval histogram
// on one core (BenchmarkMergeIntervals: ~35 us), with headroom.
const mergeNanosPerHist = 50_000

// deadlineSlackFor is what the Jobs' deadline allows past the hard end and
// graceful stop: registration and setup (10 minutes, as before), the
// uploads' queue (a quarter second per worker, as --finish-grace's default
// adds) and twice the estimated merge time, so a large fleet's controller
// is not killed before its verdict.
func deadlineSlackFor(workers int, l planLoad) time.Duration {
	w := int64(max(workers, 1))
	merge := time.Duration(w*l.series*l.intervals*mergeNanosPerHist) / time.Duration(controllerCPU(workers))
	return deadlineSlack + time.Duration(w)*250*time.Millisecond + 2*merge
}

// workerResources gives workers limits at twice the calibrated request:
// headroom for bursts without letting one worker starve its node.
func workerResources(res Resources) resourceReqs {
	return resourceReqs{
		Requests: requests{CPU: fmt.Sprintf("%dm", res.CPUMillis), Memory: fmt.Sprintf("%dMi", res.MemoryMi)},
		Limits:   &requests{CPU: fmt.Sprintf("%dm", 2*res.CPUMillis), Memory: fmt.Sprintf("%dMi", 2*res.MemoryMi)},
	}
}

// correlatorResources leaves room for the correlator's default 256 MiB
// queue of undelivered payloads.
func correlatorResources() resourceReqs {
	return resourceReqs{
		Requests: requests{CPU: "250m", Memory: "128Mi"},
		Limits:   &requests{CPU: "1", Memory: "512Mi"},
	}
}

// controllerProbes are TCP probes on the control port: the controller has
// no unauthenticated health route that works for both h2c and TLS, and a
// TCP accept is what workers need. Liveness is lenient: a restart loses the
// run (restartPolicy Never), so only a controller wedged for two minutes is
// killed.
func controllerProbes() (readiness, liveness *probe) {
	tcp := &tcpAction{Port: controllerPort}
	return &probe{TCPSocket: tcp, PeriodSeconds: 5, TimeoutSeconds: 2, FailureThreshold: 3},
		&probe{TCPSocket: tcp, InitialDelaySeconds: 15, PeriodSeconds: 20, TimeoutSeconds: 5, FailureThreshold: 6}
}

type probe struct {
	TCPSocket           *tcpAction `yaml:"tcpSocket"`
	InitialDelaySeconds int        `yaml:"initialDelaySeconds,omitempty"`
	PeriodSeconds       int        `yaml:"periodSeconds"`
	TimeoutSeconds      int        `yaml:"timeoutSeconds"`
	FailureThreshold    int        `yaml:"failureThreshold"`
}

type tcpAction struct {
	Port int `yaml:"port"`
}

// runTLS is a CA and a controller certificate generated at render time.
type runTLS struct {
	CACert, Cert, Key string
}

// generateRunTLS makes a throwaway CA and a serving certificate for the
// controller's in-cluster names. The CA key is discarded: nothing else can
// be signed by it, so trusting ca.crt trusts only this controller.
func generateRunTLS(ctrlName, ns string, now time.Time, life time.Duration) (runTLS, error) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return runTLS{}, err
	}
	serial := func() (*big.Int, error) {
		return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	}
	notBefore := now.Add(-time.Hour) // tolerate clock skew between nodes
	notAfter := now.Add(life)
	caSerial, err := serial()
	if err != nil {
		return runTLS{}, err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "typhon run CA " + ctrlName},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return runTLS{}, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return runTLS{}, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return runTLS{}, err
	}
	srvSerial, err := serial()
	if err != nil {
		return runTLS{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: srvSerial,
		Subject:      pkix.Name{CommonName: ctrlName + "." + ns + ".svc"},
		DNSNames: []string{
			ctrlName,
			ctrlName + "." + ns,
			ctrlName + "." + ns + ".svc",
			ctrlName + "." + ns + ".svc.cluster.local",
		},
		NotBefore:   notBefore,
		NotAfter:    notAfter,
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		return runTLS{}, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return runTLS{}, err
	}
	return runTLS{
		CACert: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})),
		Cert:   string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		Key:    string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})),
	}, nil
}

// digestPinned reports whether image names an immutable digest.
func digestPinned(image string) bool {
	_, digest, ok := strings.Cut(image, "@")
	return ok && strings.HasPrefix(digest, "sha256:") && len(digest) == len("sha256:")+64
}

// NetworkPolicy and ServiceMonitor objects.

type netpolSpec struct {
	PodSelector labelSelectorAny `yaml:"podSelector"`
	PolicyTypes []string         `yaml:"policyTypes"`
	Ingress     []netpolIngress  `yaml:"ingress"`
}

// labelSelectorAny is a free-form matchLabels selector.
type labelSelectorAny struct {
	MatchLabels map[string]string `yaml:"matchLabels,omitempty"`
}

type netpolIngress struct {
	From  []netpolPeer `yaml:"from,omitempty"`
	Ports []netpolPort `yaml:"ports"`
}

type netpolPeer struct {
	NamespaceSelector *labelSelectorAny `yaml:"namespaceSelector,omitempty"`
	PodSelector       *labelSelectorAny `yaml:"podSelector,omitempty"`
}

type netpolPort struct {
	Protocol string `yaml:"protocol"`
	Port     int    `yaml:"port"`
}

func labelMap(l labels) map[string]string {
	return map[string]string{"app.kubernetes.io/name": l.App, "app.kubernetes.io/component": l.Component, "typhon/run-id": l.RunID}
}

// metricsPeer is who may scrape metrics: pods matching podLabels in
// namespace ns (either may be empty; both empty is nobody).
func metricsPeer(ns string, podLabels map[string]string) *netpolPeer {
	if ns == "" && len(podLabels) == 0 {
		return nil
	}
	p := &netpolPeer{}
	if ns != "" {
		p.NamespaceSelector = &labelSelectorAny{MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns}}
	}
	if len(podLabels) > 0 {
		p.PodSelector = &labelSelectorAny{MatchLabels: podLabels}
	}
	return p
}

type serviceMonitorSpec struct {
	Selector  labelSelectorAny  `yaml:"selector"`
	Endpoints []monitorEndpoint `yaml:"endpoints"`
}

type monitorEndpoint struct {
	Port      string            `yaml:"port"`
	Path      string            `yaml:"path"`
	Scheme    string            `yaml:"scheme"`
	Interval  string            `yaml:"interval,omitempty"`
	TLSConfig *monitorTLSConfig `yaml:"tlsConfig,omitempty"`
}

type monitorTLSConfig struct {
	CA         monitorSecretRef `yaml:"ca"`
	ServerName string           `yaml:"serverName"`
}

type monitorSecretRef struct {
	Secret keyRef `yaml:"secret"`
}

// header is the comment block at the top of the manifest.
func header(runID, ns string, m Manifest) []byte {
	var b strings.Builder
	if m.ExecutionID != "" {
		fmt.Fprintf(&b, "# Typhon strict execution %q in namespace %q.\n", m.ExecutionID, ns)
		b.WriteString("# Submit create-only, so nothing of another execution is ever replaced:\n")
		b.WriteString("#   kubectl create -f <this file>\n")
		b.WriteString("# Delete the execution's compute objects (its evidence claim stays):\n")
		fmt.Fprintf(&b, "#   %s\n", m.Cleanup)
		b.WriteString("# Purge the evidence claim only after `typhon collect` exported it:\n")
		fmt.Fprintf(&b, "#   %s\n", m.Purge)
	} else {
		fmt.Fprintf(&b, "# Typhon run %q in namespace %q.\n", runID, ns)
		b.WriteString("# Apply with server-side apply (client-side apply fails for ConfigMaps over 256 KiB):\n")
		b.WriteString("#   kubectl apply --server-side -f <this file>\n")
		b.WriteString("# Delete every object of this run (copy the evidence first):\n")
		fmt.Fprintf(&b, "#   %s\n", m.Cleanup)
	}
	for _, w := range m.Warnings {
		fmt.Fprintf(&b, "# WARNING: %s\n", w)
	}
	return []byte(b.String())
}

// scheduling is the placement every pod gets.
type scheduling struct {
	nodeSelector  map[string]string
	tolerations   []Toleration
	priorityClass string
}

func (s scheduling) apply(p podSpec) podSpec {
	p.NodeSelector = s.nodeSelector
	p.Tolerations = s.tolerations
	p.PriorityClassName = s.priorityClass
	return p
}

// networkPolicies admit, per run: the run's workers to the controller's
// control port and the correlator, the configured scraper to /metrics, and
// nothing else. Egress is left open: workers must reach the system under
// test. `kubectl port-forward` is not subject to NetworkPolicy.
func networkPolicies(in RenderInput, ns, runID string) []any {
	workers := labelMap(selectorLabels(runID, "worker"))
	fromWorkers := netpolPeer{PodSelector: &labelSelectorAny{MatchLabels: workers}}
	scraper := metricsPeer(in.MetricsNamespace, in.MetricsPodLabels)
	tcp := func(port int) []netpolPort { return []netpolPort{{Protocol: "TCP", Port: port}} }
	policy := func(component string, rules []netpolIngress) object {
		if rules == nil {
			rules = []netpolIngress{} // render "ingress: []": deny all
		}
		return object{
			APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy",
			Metadata: meta(scopedName(runID, component+"-ingress"), ns, runID, component),
			Spec: netpolSpec{
				PodSelector: labelSelectorAny{MatchLabels: labelMap(selectorLabels(runID, component))},
				PolicyTypes: []string{"Ingress"},
				Ingress:     rules,
			},
		}
	}
	ctrlRules := []netpolIngress{{From: []netpolPeer{fromWorkers}, Ports: tcp(controllerPort)}}
	var workerRules []netpolIngress
	if scraper != nil {
		ctrlRules = append(ctrlRules, netpolIngress{From: []netpolPeer{*scraper}, Ports: tcp(controllerPort)})
		workerRules = append(workerRules, netpolIngress{From: []netpolPeer{*scraper}, Ports: tcp(workerMetricsPort)})
	}
	out := []any{policy("controller", ctrlRules), policy("worker", workerRules)}
	if in.Correlator {
		from := []netpolPeer{fromWorkers}
		for _, n := range in.CorrelatorAllowNamespaces {
			from = append(from, netpolPeer{NamespaceSelector: &labelSelectorAny{MatchLabels: map[string]string{"kubernetes.io/metadata.name": n}}})
		}
		out = append(out, policy("correlator", []netpolIngress{{From: from, Ports: tcp(correlatorPort)}}))
	}
	return out
}

// metricsObjects are a headless Service over the workers' metrics port and
// a ServiceMonitor that scrapes it and the controller's /metrics.
func metricsObjects(in RenderInput, ns, runID, ctrlName, tlsSecret string) []any {
	ctrlEP := monitorEndpoint{Port: "grpc", Path: "/metrics", Scheme: "http", Interval: "15s"}
	if tlsSecret != "" {
		ctrlEP.Scheme = "https"
		ctrlEP.TLSConfig = &monitorTLSConfig{
			CA:         monitorSecretRef{Secret: keyRef{Name: tlsSecret, Key: "ca.crt"}},
			ServerName: ctrlName + "." + ns + ".svc",
		}
	}
	return []any{
		object{
			APIVersion: "v1", Kind: "Service",
			Metadata: meta(scopedName(runID, "worker-metrics"), ns, runID, "worker"),
			Spec: headlessServiceSpec{
				ClusterIP: "None",
				Selector:  selectorLabels(runID, "worker"),
				Ports:     []servicePort{{Name: "metrics", Port: workerMetricsPort, TargetPort: workerMetricsPort}},
			},
		},
		object{
			APIVersion: "monitoring.coreos.com/v1", Kind: "ServiceMonitor",
			Metadata: meta(scopedName(runID, "metrics"), ns, runID, "metrics"),
			Spec: serviceMonitorSpec{
				Selector: labelSelectorAny{MatchLabels: map[string]string{"app.kubernetes.io/name": "typhon", "typhon/run-id": runID}},
				Endpoints: []monitorEndpoint{
					{Port: "metrics", Path: "/metrics", Scheme: "http", Interval: "15s"},
					ctrlEP,
				},
			},
		},
	}
}

type headlessServiceSpec struct {
	ClusterIP string        `yaml:"clusterIP"`
	Selector  labels        `yaml:"selector"`
	Ports     []servicePort `yaml:"ports"`
}
