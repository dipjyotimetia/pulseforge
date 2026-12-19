package provisioner

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

type gdoc = map[string]any

func renderGeneric(t *testing.T, in RenderInput) (Manifest, []gdoc) {
	t.Helper()
	m, err := RenderManifest(in)
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(m.YAML))
	var docs []gdoc
	for {
		var d gdoc
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode: %v\n%s", err, m.YAML)
		}
		if d != nil {
			docs = append(docs, d)
		}
	}
	return m, docs
}

// at walks a decoded document by map keys and list indexes.
func at(v any, path ...any) any {
	for _, p := range path {
		switch k := p.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				return nil
			}
			v = m[k]
		case int:
			l, ok := v.([]any)
			if !ok || k >= len(l) {
				return nil
			}
			v = l[k]
		}
	}
	return v
}

func str(v any, path ...any) string {
	s, _ := at(v, path...).(string)
	return s
}

func get(t *testing.T, docs []gdoc, kind, name string) gdoc {
	t.Helper()
	for _, d := range docs {
		if d["kind"] == kind && str(d, "metadata", "name") == name {
			return d
		}
	}
	t.Fatalf("no %s %s", kind, name)
	return nil
}

func baseInput() RenderInput {
	return RenderInput{
		Image: "ghcr.io/x/typhon:1", RunID: "r", Namespace: "load", Workers: 4,
		Plan:      &planv0.Plan{Header: &planv0.Header{HardEndUnixNano: int64(time.Minute)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 8}}},
		Scenarios: []ScenarioFile{{Name: "s.yaml", Content: []byte("x: 1\n")}},
	}
}

func matches(sel map[string]any, podLabels map[string]any) bool {
	for k, v := range at(sel, "matchLabels").(map[string]any) {
		if podLabels[k] != v {
			return false
		}
	}
	exprs, _ := at(sel, "matchExpressions").([]any)
	for _, e := range exprs {
		key := str(e, "key")
		if str(e, "operator") != "In" {
			return false
		}
		in := false
		for _, v := range at(e, "values").([]any) {
			in = in || podLabels[key] == v
		}
		if !in {
			return false
		}
	}
	return true
}

// S2: the PDB covered the never-ending correlator, blocking drains forever.
func TestPDBSelectsOnlyControllerAndWorkers(t *testing.T) {
	in := baseInput()
	in.Correlator = true
	_, docs := renderGeneric(t, in)
	pdb := get(t, docs, "PodDisruptionBudget", "typhon-r-pdb")
	sel := at(pdb, "spec", "selector").(map[string]any)
	for name, want := range map[string]bool{"typhon-r-controller": true, "typhon-r-worker": true, "typhon-r-correlator": false} {
		labels := at(get(t, docs, "Job", name), "spec", "template", "metadata", "labels").(map[string]any)
		if got := matches(sel, labels); got != want {
			t.Fatalf("PDB selects %s = %v, want %v", name, got, want)
		}
	}
	corr := get(t, docs, "Job", "typhon-r-correlator")
	if d, _ := at(corr, "spec", "activeDeadlineSeconds").(uint64); d == 0 {
		t.Fatalf("correlator needs a bounded lifetime: %v", at(corr, "spec"))
	}
}

// S2: every object carries the run label, and the cleanup command uses it.
func TestEveryObjectCarriesRunLabel(t *testing.T) {
	in := baseInput()
	in.Correlator, in.ServiceMonitor, in.EvidenceSize, in.JoinToken = true, true, "2Gi", "join:r:x"
	m, docs := renderGeneric(t, in)
	for _, d := range docs {
		if str(d, "metadata", "labels", "typhon/run-id") != "r" {
			t.Fatalf("%s %s has no run label", d["kind"], str(d, "metadata", "name"))
		}
	}
	want := "kubectl delete -n load job,service,configmap,secret,poddisruptionbudget,networkpolicy,persistentvolumeclaim,servicemonitor -l typhon/run-id=r"
	if m.Cleanup != want {
		t.Fatalf("cleanup %q", m.Cleanup)
	}
	if !bytes.Contains(m.YAML, []byte("# "+want+"\n")) && !bytes.Contains(m.YAML, []byte(want)) {
		t.Fatal("cleanup command missing from the header")
	}
	if !bytes.Contains(m.YAML, []byte("kubectl apply --server-side")) {
		t.Fatal("header must name server-side apply")
	}
	pvc := get(t, docs, "PersistentVolumeClaim", "typhon-r-evidence")
	if str(pvc, "spec", "resources", "requests", "storage") != "2Gi" {
		t.Fatalf("pvc %v", pvc)
	}
	if !m.Sensitive {
		t.Fatal("a manifest with a join token and TLS key is sensitive")
	}
}

// S1: the controller and correlator admit only this run's workers (and the
// configured scraper); workers admit only the scraper.
func TestNetworkPolicies(t *testing.T) {
	in := baseInput()
	in.Correlator = true
	in.CorrelatorAllowNamespaces = []string{"sut"}
	_, docs := renderGeneric(t, in)
	ctrl := get(t, docs, "NetworkPolicy", "typhon-r-controller-ingress")
	if str(ctrl, "spec", "podSelector", "matchLabels", "app.kubernetes.io/component") != "controller" {
		t.Fatalf("controller policy selector %v", at(ctrl, "spec", "podSelector"))
	}
	rules := at(ctrl, "spec", "ingress").([]any)
	if len(rules) != 1 {
		t.Fatalf("controller rules %v", rules)
	}
	peer := at(rules[0], "from", 0, "podSelector", "matchLabels").(map[string]any)
	if peer["app.kubernetes.io/component"] != "worker" || peer["typhon/run-id"] != "r" || at(rules[0], "from", 0, "namespaceSelector") != nil {
		t.Fatalf("controller peer %v", rules[0])
	}
	if p, _ := at(rules[0], "ports", 0, "port").(uint64); p != controllerPort {
		t.Fatalf("controller port %v", at(rules[0], "ports"))
	}
	w := get(t, docs, "NetworkPolicy", "typhon-r-worker-ingress")
	if r, ok := at(w, "spec", "ingress").([]any); !ok || len(r) != 0 {
		t.Fatalf("workers must deny all ingress without a scraper: %v", at(w, "spec"))
	}
	corr := get(t, docs, "NetworkPolicy", "typhon-r-correlator-ingress")
	from := at(corr, "spec", "ingress", 0, "from").([]any)
	if len(from) != 2 || str(from[1], "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name") != "sut" {
		t.Fatalf("correlator peers %v", from)
	}

	in.MetricsNamespace = "monitoring"
	in.MetricsPodLabels = map[string]string{"app": "prometheus"}
	_, docs = renderGeneric(t, in)
	rules = at(get(t, docs, "NetworkPolicy", "typhon-r-controller-ingress"), "spec", "ingress").([]any)
	if len(rules) != 2 || str(rules[1], "from", 0, "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name") != "monitoring" ||
		str(rules[1], "from", 0, "podSelector", "matchLabels", "app") != "prometheus" {
		t.Fatalf("scrape rule %v", rules)
	}
	wr := at(get(t, docs, "NetworkPolicy", "typhon-r-worker-ingress"), "spec", "ingress").([]any)
	if len(wr) != 1 || at(wr[0], "ports", 0, "port") != uint64(workerMetricsPort) {
		t.Fatalf("worker scrape rule %v", wr)
	}
}

// A 500-worker, 4-hour run with 46 series gets the CPU to merge in time
// and a Job deadline that covers the upload queue and the merge; a small
// run keeps the 10-minute slack.
func TestControllerScalesWithFleet(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{Name: "big", HardEndUnixNano: int64(4 * time.Hour)}}
	for range 13 {
		plan.Metrics = append(plan.Metrics, &planv0.MetricDef{})
	}
	l := loadOf(plan)
	small := controllerResources(4, l)
	big := controllerResources(500, l)
	if small.Limits.CPU != "2" || big.Limits.CPU != "8" || big.Requests.CPU != "4000m" {
		t.Fatalf("cpu small %+v big %+v", small, big)
	}
	slackSmall := deadlineSlackFor(4, l)
	slackBig := deadlineSlackFor(500, l)
	// 500 x 47 series x 1,441 intervals x 50us / 8 CPUs x 2 = ~7 min of
	// merge, plus 125s of upload queue.
	if slackSmall > deadlineSlack+5*time.Minute || slackBig < deadlineSlack+8*time.Minute {
		t.Fatalf("slack small %s big %s", slackSmall, slackBig)
	}
}

// S5: every container has limits; the controller is sized from the worker
// count; overrides win.
func TestResourceLimits(t *testing.T) {
	in := baseInput()
	in.Correlator = true
	_, docs := renderGeneric(t, in)
	for _, name := range []string{"typhon-r-controller", "typhon-r-worker", "typhon-r-correlator"} {
		c := at(get(t, docs, "Job", name), "spec", "template", "spec", "containers", 0)
		if str(c, "resources", "limits", "cpu") == "" || str(c, "resources", "limits", "memory") == "" {
			t.Fatalf("%s has no limits: %v", name, at(c, "resources"))
		}
	}
	small := str(get(t, docs, "Job", "typhon-r-controller"), "spec", "template", "spec", "containers", 0, "resources", "requests", "memory")
	in.Workers = 100
	_, docs = renderGeneric(t, in)
	big := str(get(t, docs, "Job", "typhon-r-controller"), "spec", "template", "spec", "containers", 0, "resources", "requests", "memory")
	if small != "530Mi" || big != "917Mi" {
		t.Fatalf("controller memory %s (4 workers) %s (100 workers)", small, big)
	}
	var err error
	in.WorkerResources, err = ParseContainerResources("requests.cpu=1500m,limits.memory=3Gi")
	if err != nil {
		t.Fatal(err)
	}
	_, docs = renderGeneric(t, in)
	wr := at(get(t, docs, "Job", "typhon-r-worker"), "spec", "template", "spec", "containers", 0, "resources")
	if str(wr, "requests", "cpu") != "1500m" || str(wr, "limits", "memory") != "3Gi" || str(wr, "limits", "cpu") == "" {
		t.Fatalf("worker overrides %v", wr)
	}
	for _, bad := range []string{"cpu", "limits.gpu=1", "limits.cpu=lots"} {
		if _, err := ParseContainerResources(bad); err == nil {
			t.Fatalf("%q must be refused", bad)
		}
	}
}

func TestControllerProbesAndPorts(t *testing.T) {
	_, docs := renderGeneric(t, baseInput())
	c := at(get(t, docs, "Job", "typhon-r-controller"), "spec", "template", "spec", "containers", 0)
	for _, p := range []string{"readinessProbe", "livenessProbe"} {
		if at(c, p, "tcpSocket", "port") != uint64(controllerPort) {
			t.Fatalf("%s %v", p, at(c, p))
		}
	}
	w := at(get(t, docs, "Job", "typhon-r-worker"), "spec", "template")
	if str(w, "spec", "containers", 0, "ports", 0, "name") != "metrics" || at(w, "spec", "containers", 0, "ports", 0, "containerPort") != uint64(workerMetricsPort) {
		t.Fatalf("worker metrics port %v", at(w, "spec", "containers", 0, "ports"))
	}
	if str(w, "metadata", "labels", "app.kubernetes.io/name") != "typhon" {
		t.Fatal("worker pods need the app label")
	}
}

// S1: TLS is the default: a per-run Secret with a CA and a controller cert
// for the Service's DNS name, and workers verify against it.
func TestDefaultTLSSecret(t *testing.T) {
	m, docs := renderGeneric(t, baseInput())
	sec := get(t, docs, "Secret", "typhon-r-tls")
	if sec["type"] != "kubernetes.io/tls" || !m.Sensitive {
		t.Fatalf("tls secret %v sensitive=%v", sec["type"], m.Sensitive)
	}
	parse := func(key string) *x509.Certificate {
		b, _ := pem.Decode([]byte(str(sec, "stringData", key)))
		if b == nil {
			t.Fatalf("%s is not PEM", key)
		}
		c, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	ca, leaf := parse("ca.crt"), parse("tls.crt")
	if blk, _ := pem.Decode([]byte(str(sec, "stringData", "tls.key"))); blk == nil {
		t.Fatal("tls.key is not PEM")
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	if _, err := leaf.Verify(x509.VerifyOptions{DNSName: "typhon-r-controller.load.svc", Roots: pool}); err != nil {
		t.Fatalf("controller cert: %v", err)
	}
	if strings.Contains(str(sec, "stringData", "ca.crt"), "PRIVATE") {
		t.Fatal("the CA key must not be rendered")
	}
	cargs := at(get(t, docs, "Job", "typhon-r-controller"), "spec", "template", "spec", "containers", 0, "args").([]any)
	wargs := at(get(t, docs, "Job", "typhon-r-worker"), "spec", "template", "spec", "containers", 0, "args").([]any)
	join := func(a []any) string {
		var s []string
		for _, v := range a {
			s = append(s, v.(string))
		}
		return strings.Join(s, " ")
	}
	if !strings.Contains(join(cargs), "--tls-cert /etc/typhon/tls/tls.crt") || !strings.Contains(join(wargs), "--tls-ca /etc/typhon/tls/ca.crt --tls-server-name typhon-r-controller.load.svc") {
		t.Fatalf("args %v / %v", cargs, wargs)
	}
	for _, w := range m.Warnings {
		if strings.Contains(w, "INSECURE") {
			t.Fatal("no plaintext warning when TLS is on")
		}
	}

	in := baseInput()
	in.InsecurePlaintext = true
	m, docs = renderGeneric(t, in)
	for _, d := range docs {
		if d["kind"] == "Secret" {
			t.Fatal("plaintext renders no TLS Secret")
		}
	}
	if m.Sensitive || !strings.Contains(string(m.YAML), "# WARNING: INSECURE") {
		t.Fatalf("plaintext must warn loudly:\n%s", m.YAML[:300])
	}
}

func TestWarnings(t *testing.T) {
	in := baseInput()
	in.Files = []ScenarioFile{{Name: "big.csv", Content: bytes.Repeat([]byte("a"), clientApplyLimit+1)}}
	m, err := RenderManifest(in)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(m.Warnings, "\n")
	for _, want := range []string{"--server-side", "not pinned by digest", "evidence is in an emptyDir"} {
		if !strings.Contains(all, want) {
			t.Fatalf("missing warning %q in\n%s", want, all)
		}
	}
	in = baseInput()
	in.Image = "ghcr.io/x/typhon@sha256:" + strings.Repeat("a", 64)
	in.Linger = 10 * time.Minute
	m, err = RenderManifest(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Warnings) != 0 {
		t.Fatalf("unexpected warnings %v", m.Warnings)
	}
}

// S3: linger keeps the controller up after the verdict and extends the
// Job deadline to cover it.
func TestLinger(t *testing.T) {
	in := baseInput()
	_, docs := renderGeneric(t, in)
	base := at(get(t, docs, "Job", "typhon-r-controller"), "spec", "activeDeadlineSeconds").(uint64)
	in.Linger = 15 * time.Minute
	_, docs = renderGeneric(t, in)
	ctrl := get(t, docs, "Job", "typhon-r-controller")
	if d := at(ctrl, "spec", "activeDeadlineSeconds").(uint64); d != base+900 {
		t.Fatalf("deadline %d, want %d", d, base+900)
	}
	args := at(ctrl, "spec", "template", "spec", "containers", 0, "args").([]any)
	found := false
	for i, a := range args {
		found = found || (a == "--linger" && args[i+1] == "15m0s")
	}
	if !found {
		t.Fatalf("args %v", args)
	}
}

func TestSchedulingAndIdentity(t *testing.T) {
	in := baseInput()
	in.Correlator = true
	in.NodeSelector = map[string]string{"pool": "load"}
	tol, err := ParseToleration("dedicated=load:NoSchedule")
	if err != nil {
		t.Fatal(err)
	}
	in.Tolerations = []Toleration{tol}
	in.PriorityClass = "load-high"
	in.ServiceAccount = "pf-irsa"
	_, docs := renderGeneric(t, in)
	for _, name := range []string{"typhon-r-controller", "typhon-r-worker", "typhon-r-correlator"} {
		ps := at(get(t, docs, "Job", name), "spec", "template", "spec")
		if str(ps, "nodeSelector", "pool") != "load" || str(ps, "priorityClassName") != "load-high" ||
			str(ps, "tolerations", 0, "key") != "dedicated" || str(ps, "tolerations", 0, "operator") != "Equal" || str(ps, "tolerations", 0, "effect") != "NoSchedule" {
			t.Fatalf("%s scheduling %v", name, ps)
		}
		sa := str(ps, "serviceAccountName")
		if (name == "typhon-r-worker") != (sa == "pf-irsa") {
			t.Fatalf("%s service account %q", name, sa)
		}
	}
	if tol, err := ParseToleration("spot"); err != nil || tol.Operator != "Exists" || tol.Effect != "" {
		t.Fatalf("%+v %v", tol, err)
	}
	if _, err := ParseToleration("k=v:Sometimes"); err == nil {
		t.Fatal("bad effect must be refused")
	}
}

func TestServiceMonitor(t *testing.T) {
	in := baseInput()
	in.ServiceMonitor = true
	in.MetricsNamespace = "monitoring"
	_, docs := renderGeneric(t, in)
	sm := get(t, docs, "ServiceMonitor", "typhon-r-metrics")
	eps := at(sm, "spec", "endpoints").([]any)
	if len(eps) != 2 || str(eps[0], "port") != "metrics" || str(eps[1], "scheme") != "https" ||
		str(eps[1], "tlsConfig", "ca", "secret", "name") != "typhon-r-tls" {
		t.Fatalf("endpoints %v", eps)
	}
	svc := get(t, docs, "Service", "typhon-r-worker-metrics")
	if str(svc, "spec", "clusterIP") != "None" || str(svc, "spec", "ports", 0, "name") != "metrics" {
		t.Fatalf("worker metrics service %v", svc)
	}
}
