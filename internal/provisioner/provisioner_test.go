package provisioner

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

func TestCalibrateCeilings(t *testing.T) {
	plan := &planv0.Plan{
		Scenarios: []*planv0.Scenario{
			{InFlightCeiling: 2},
			{InFlightCeiling: 4},
		},
	}
	got, err := Calibrate(plan, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got.CPUMillis != 254 || got.MemoryMi != 192 || got.Replicas != 3 { // 250 + 2*ceil(6/3)
		t.Fatalf("resources %+v", got)
	}
	zero, err := Calibrate(plan, 0)
	if err != nil {
		t.Fatal(err)
	}
	if zero.Replicas != 1 {
		t.Fatalf("replicas %d", zero.Replicas)
	}
	if _, err := Calibrate(nil, 1); err == nil {
		t.Fatal("expected nil plan error")
	}
}

func TestCalibrateClamp(t *testing.T) {
	empty, err := Calibrate(&planv0.Plan{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if empty.CPUMillis != 250 || empty.MemoryMi != 128 {
		t.Fatalf("floor %+v", empty)
	}
	hot := &planv0.Plan{Scenarios: []*planv0.Scenario{{InFlightCeiling: 1_000_000}}}
	for range 99 {
		hot.Scenarios = append(hot.Scenarios, &planv0.Scenario{})
	}
	capped, err := Calibrate(hot, 1)
	if err != nil {
		t.Fatal(err)
	}
	if capped.CPUMillis != 8000 || capped.MemoryMi != 8192 {
		t.Fatalf("cap %+v", capped)
	}
}

// Worker memory follows what the worker holds: closed-loop users, its
// share of the arrival rate and a long run's interval histograms, not
// only the scenario count.
func TestCalibrateSizesForLoad(t *testing.T) {
	small, err := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:10/s"}}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	users, _ := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "vus:40000"}}}, 4)
	if users.MemoryMi < small.MemoryMi+200 || users.CPUMillis <= small.CPUMillis { // 10,000 users x 25 KiB each
		t.Fatalf("40,000 users on 4 workers: %+v (10/s: %+v)", users, small)
	}
	hot, _ := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:200000/s"}}}, 2)
	if hot.MemoryMi < small.MemoryMi+150 || hot.CPUMillis < small.CPUMillis+15000/5 {
		t.Fatalf("200,000/s on 2 workers: %+v", hot)
	}
	long := &planv0.Plan{Header: &planv0.Header{HardEndUnixNano: int64(4 * time.Hour)}, Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:10/s"}}}
	for range 50 {
		long.Metrics = append(long.Metrics, &planv0.MetricDef{})
	}
	lr, _ := Calibrate(long, 1)
	if lr.MemoryMi < small.MemoryMi+150 { // 158 series x 1,441 intervals x 1 KiB
		t.Fatalf("4h with 50 metrics: %+v", lr)
	}
}

func TestCalibrateSpreadsAcrossReplicas(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{InFlightCeiling: 2}, {InFlightCeiling: 4}}}
	got, err := Calibrate(plan, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got.CPUMillis != 256 {
		t.Fatalf("per-replica cpu %d, want 250+2*3", got.CPUMillis)
	}
}

// A 200-user worker asks for well under one CPU (2,000 users measured
// about 1.4 cores), while a high request rate still scales its CPU up
// (H4).
func TestCalibrateUsersAreCheap(t *testing.T) {
	users, err := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "vus:200"}}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if users.CPUMillis >= 1000 {
		t.Fatalf("200 users: %dm CPU, want under 1 CPU", users.CPUMillis)
	}
	thinking, _ := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "vus:2000,think=1s"}}}, 1)
	if thinking.CPUMillis != 250+2*2000+2000/5 {
		t.Fatalf("2,000 users at up to 2,000 iterations/s: %dm", thinking.CPUMillis)
	}
	hot, _ := Calibrate(&planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:20000/s"}}}, 1)
	if hot.CPUMillis < 4000 {
		t.Fatalf("20,000/s: %dm CPU, want at least 4 CPUs", hot.CPUMillis)
	}
}

type doc struct {
	APIVersion string            `yaml:"apiVersion"`
	Kind       string            `yaml:"kind"`
	Metadata   objectMeta        `yaml:"metadata"`
	Data       map[string]string `yaml:"data"`
	Spec       struct {
		Parallelism             *int              `yaml:"parallelism"`
		Completions             *int              `yaml:"completions"`
		BackoffLimit            *int              `yaml:"backoffLimit"`
		TTLSecondsAfterFinished *int              `yaml:"ttlSecondsAfterFinished"`
		PodFailurePolicy        *podFailurePolicy `yaml:"podFailurePolicy"`
		Selector                labels            `yaml:"selector"`
		Ports                   []servicePort     `yaml:"ports"`
		Template                podTemplate       `yaml:"template"`
	} `yaml:"spec"`
}

func renderDocs(t *testing.T, in RenderInput) []doc {
	t.Helper()
	out, err := Render(in)
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(out))
	var docs []doc
	for {
		var d doc
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode: %v\n%s", err, out)
		}
		docs = append(docs, d)
	}
	return docs
}

func findDoc(t *testing.T, docs []doc, kind, name string) doc {
	t.Helper()
	for _, d := range docs {
		if d.Kind == kind && d.Metadata.Name == name {
			return d
		}
	}
	t.Fatalf("no %s %s in %d docs", kind, name, len(docs))
	return doc{}
}

func TestRender(t *testing.T) {
	plan := &planv0.Plan{
		Header:    &planv0.Header{HardEndUnixNano: int64(time.Minute)},
		Scenarios: []*planv0.Scenario{{InFlightCeiling: 2}, {InFlightCeiling: 4}},
	}
	files := []ScenarioFile{{Name: "dir/base.yaml", Content: []byte("name: run-1\n")}, {Name: "over lay.yaml", Content: []byte("seed: 2\n")}}
	if _, err := Render(RenderInput{Plan: plan, Workers: 2, RunID: "run-1", Scenarios: files}); err == nil {
		t.Fatal("expected empty image error")
	}
	if _, err := Render(RenderInput{Image: "img", Plan: plan, Workers: 2, RunID: "run-1"}); err == nil {
		t.Fatal("expected missing scenario error")
	}
	docs := renderDocs(t, RenderInput{
		Image:             "ghcr.io/example/typhon:1",
		RunID:             "run-1",
		Workers:           2,
		Plan:              plan,
		Scenarios:         files,
		InsecurePlaintext: true,
	})
	wantKinds := []string{"ConfigMap", "Service", "Job", "Job", "PodDisruptionBudget", "NetworkPolicy", "NetworkPolicy"}
	if len(docs) != len(wantKinds) {
		t.Fatalf("docs %d", len(docs))
	}
	for i, d := range docs {
		if d.Kind != wantKinds[i] || d.Metadata.Namespace != "typhon" || d.Metadata.Labels.RunID != "run-1" {
			t.Fatalf("doc %d %+v", i, d)
		}
	}
	cm, svc, ctrl, worker := docs[0], docs[1], docs[2], docs[3]
	if cm.Data["00-base.yaml"] != "name: run-1\n" || cm.Data["01-over_lay.yaml"] != "seed: 2\n" {
		t.Fatalf("configmap %+v", cm.Data)
	}
	if svc.Spec.Selector.Component != "controller" || len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 9090 {
		t.Fatalf("service %+v", svc.Spec)
	}
	if ctrl.Spec.Template.Metadata.Labels.Component != "controller" || worker.Spec.Template.Metadata.Labels.Component != "worker" {
		t.Fatal("pod labels must keep workloads apart")
	}
	if *ctrl.Spec.BackoffLimit != 0 || ctrl.Spec.Template.Spec.RestartPolicy != "Never" {
		t.Fatalf("controller job %+v", ctrl.Spec)
	}
	c := ctrl.Spec.Template.Spec.Containers[0]
	wantCtrl := "controller --auto --listen 0.0.0.0:9090 --workers 2 --evidence-dir /var/lib/typhon/evidence /etc/typhon/scenarios/dir/base.yaml /etc/typhon/scenarios/over lay.yaml"
	if strings.Join(c.Args, " ") != wantCtrl || c.Command[0] != "typhon" {
		t.Fatalf("controller args %v", c.Args)
	}
	if len(c.Env) != 1 || c.Env[0].ValueFrom.SecretKeyRef.Name != "typhon-auth" || c.Env[0].Value != "" {
		t.Fatalf("controller env %+v", c.Env)
	}
	if *worker.Spec.Parallelism != 2 || *worker.Spec.Completions != 2 || *worker.Spec.BackoffLimit != 2 {
		t.Fatalf("worker job %+v", worker.Spec)
	}
	w := worker.Spec.Template.Spec.Containers[0]
	if cm.Metadata.Name != "typhon-run-1-scenarios" || svc.Metadata.Name != "typhon-run-1-controller" || worker.Metadata.Name != "typhon-run-1-worker" {
		t.Fatalf("object names must carry the run id: %s %s %s", cm.Metadata.Name, svc.Metadata.Name, worker.Metadata.Name)
	}
	for _, d := range []doc{ctrl, worker} {
		ps := d.Spec.Template.Spec
		if ps.SecurityContext == nil || !ps.SecurityContext.RunAsNonRoot || ps.SecurityContext.RunAsUser == 0 {
			t.Fatalf("%s pod security %+v", d.Metadata.Name, ps.SecurityContext)
		}
		cs := ps.Containers[0].SecurityContext
		if cs == nil || !cs.ReadOnlyRootFilesystem || cs.AllowPrivilegeEscalation || len(cs.Capabilities.Drop) != 1 {
			t.Fatalf("%s container security %+v", d.Metadata.Name, cs)
		}
		if d.Spec.TTLSecondsAfterFinished == nil {
			t.Fatalf("%s has no ttlSecondsAfterFinished", d.Metadata.Name)
		}
		tmp := false
		for _, m := range ps.Containers[0].VolumeMounts {
			tmp = tmp || m.MountPath == "/tmp"
		}
		if !tmp {
			t.Fatalf("%s has no writable /tmp", d.Metadata.Name)
		}
	}
	if worker.Spec.PodFailurePolicy == nil || len(worker.Spec.Template.Spec.TopologySpreadConstraints) != 1 {
		t.Fatalf("worker job %+v", worker.Spec)
	}
	if w.Args[0] != "worker" || w.Args[2] != "typhon-run-1-controller.typhon.svc:9090" || w.Args[3] != "--metrics-listen" || w.Args[4] != ":9464" {
		t.Fatalf("worker args %v", w.Args)
	}
	var subject, join bool
	for _, e := range w.Env {
		switch {
		case e.Name == "TYPHON_SUBJECT" && e.ValueFrom != nil && e.ValueFrom.FieldRef.FieldPath == "metadata.name":
			subject = true
		case e.Name == "TYPHON_TOKEN" && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef.Name == "typhon-run-1-join" && e.ValueFrom.SecretKeyRef.Key == "token":
			join = true
		case e.Name == "TYPHON_SECRET":
			t.Fatal("worker pods must not hold the auth secret")
		}
	}
	if !subject || !join {
		t.Fatalf("worker env %+v", w.Env)
	}
	if w.Resources.Requests.CPU != "256m" || w.Resources.Requests.Memory != "192Mi" {
		t.Fatalf("worker requests %+v", w.Resources.Requests)
	}
}

func TestRenderCorrelatorAndClaim(t *testing.T) {
	docs := renderDocs(t, RenderInput{
		Image: "img", Plan: &planv0.Plan{}, Workers: 1, RunID: "r",
		Scenarios:     []ScenarioFile{{Name: "s.yaml", Content: []byte("x: 1\n")}},
		SecretName:    "custom",
		EvidenceClaim: "evidence-pvc",
		Correlator:    true,
	})
	corrSvc, corr := findDoc(t, docs, "Service", "typhon-r-correlator"), findDoc(t, docs, "Job", "typhon-r-correlator")
	if corrSvc.Spec.Selector.Component != "correlator" || corr.Spec.Template.Metadata.Labels.Component != "correlator" {
		t.Fatalf("correlator %+v", corr)
	}
	if env := corr.Spec.Template.Spec.Containers[0].Env; len(env) != 1 || env[0].Name != "TYPHON_CORRELATOR_TOKEN" {
		t.Fatalf("correlator must require a token: %+v", env)
	}
	vols := docs[2].Spec.Template.Spec.Volumes
	if len(vols) != 4 || vols[1].PersistentVolumeClaim == nil || vols[1].PersistentVolumeClaim.ClaimName != "evidence-pvc" {
		t.Fatalf("volumes %+v", vols)
	}
	if docs[2].Spec.Template.Spec.Containers[0].Env[0].ValueFrom.SecretKeyRef.Name != "custom" {
		t.Fatal("secret name")
	}
}

func TestRenderTLS(t *testing.T) {
	docs := renderDocs(t, RenderInput{
		Image: "img", Plan: &planv0.Plan{}, Workers: 1, RunID: "r", Namespace: "load",
		Scenarios: []ScenarioFile{{Name: "s.yaml", Content: []byte("x: 1\n")}},
		TLSSecret: "pf-tls",
	})
	ctrl := docs[2].Spec.Template.Spec
	args := strings.Join(ctrl.Containers[0].Args, " ")
	if !strings.Contains(args, "--tls-cert /etc/typhon/tls/tls.crt --tls-key /etc/typhon/tls/tls.key") {
		t.Fatalf("controller args %s", args)
	}
	if last := ctrl.Containers[0].Args[len(ctrl.Containers[0].Args)-1]; !strings.HasSuffix(last, "s.yaml") {
		t.Fatalf("scenario path must stay last: %s", args)
	}
	wargs := strings.Join(docs[3].Spec.Template.Spec.Containers[0].Args, " ")
	if !strings.Contains(wargs, "--tls-ca /etc/typhon/tls/ca.crt --tls-server-name typhon-r-controller.load.svc") {
		t.Fatalf("worker args %s", wargs)
	}
	for _, d := range docs[2:4] {
		found := false
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.Secret != nil && v.Secret.SecretName == "pf-tls" {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s has no TLS volume", d.Metadata.Name)
		}
	}
	for _, v := range docs[3].Spec.Template.Spec.Volumes {
		if v.Secret != nil && (len(v.Secret.Items) != 1 || v.Secret.Items[0].Key != "ca.crt") {
			t.Fatalf("workers must mount only ca.crt: %+v", v.Secret)
		}
	}
}

func TestScopedNameFits(t *testing.T) {
	long := strings.Repeat("a", 63)
	a, b := scopedName(long, "controller"), scopedName(long[:62]+"b", "controller")
	if len(a) > 63 || len(b) > 63 || a == b {
		t.Fatalf("scoped names %q %q", a, b)
	}
	if got := scopedName("run-1", "worker"); got != "typhon-run-1-worker" {
		t.Fatal(got)
	}
}

func TestRenderShipsSupportFilesWithLayout(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, body string) string {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	base := write("perf/scenario.yaml", "includes: [common/http.yaml]\n")
	inc := write("perf/common/http.yaml", "seed: 1\n")
	write("data/users.csv", "id\n1\n")
	write("perf/bin.dat", "")
	if err := os.WriteFile(filepath.Join(dir, "perf/bin.dat"), []byte{0xff, 0xfe, 0}, 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{
		{Location: "../data/users.csv", Format: "csv"},
		{Location: "bin.dat", Format: "jsonl"},
		{Location: "seq", Format: "generator"},
		{Location: "example.com", Format: "allow"},
	}}
	support, err := SupportFiles([]string{base}, []string{base, inc, inc}, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(support) != 3 {
		t.Fatalf("support files %+v", support)
	}
	body, _ := os.ReadFile(base)
	docs := renderDocs(t, RenderInput{
		Image: "img", Plan: plan, RunID: "r",
		Scenarios: []ScenarioFile{{Name: base, Content: body}},
		Files:     support,
	})
	cm := docs[0]
	vol := docs[3].Spec.Template.Spec.Volumes[0].ConfigMap
	got := map[string]string{}
	for _, it := range vol.Items {
		got[it.Path] = it.Key
	}
	for _, want := range []string{"perf/scenario.yaml", "perf/common/http.yaml", "data/users.csv", "perf/bin.dat"} {
		if _, ok := got[want]; !ok {
			t.Fatalf("missing %s in items %+v", want, vol.Items)
		}
	}
	if cm.Data[got["data/users.csv"]] != "id\n1\n" {
		t.Fatalf("data file %+v", cm.Data)
	}
	if _, ok := cm.Data[got["perf/bin.dat"]]; ok {
		t.Fatal("binary file must go in binaryData")
	}
	args := docs[3].Spec.Template.Spec.Containers[0].Args
	if last := args[len(args)-1]; last != "/etc/typhon/scenarios/perf/scenario.yaml" {
		t.Fatalf("scenario arg %s", last)
	}

	if _, err := SupportFiles([]string{base}, nil, &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "/abs/users.csv", Format: "csv"}}}); err == nil {
		t.Fatal("an absolute data path must be refused")
	}
	if _, err := SupportFiles([]string{base}, nil, &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "missing.csv", Format: "csv"}}}); err == nil {
		t.Fatal("a missing data file must be an error")
	}
}

func TestRenderRefusesOversizedFiles(t *testing.T) {
	big := bytes.Repeat([]byte("a"), maxConfigMapBytes+1)
	_, err := Render(RenderInput{
		Image: "img", Plan: &planv0.Plan{}, RunID: "r",
		Scenarios: []ScenarioFile{{Name: "s.yaml", Content: []byte("x: 1\n")}},
		Files:     []ScenarioFile{{Name: "big.csv", Content: big}},
	})
	if err == nil || !strings.Contains(err.Error(), "ConfigMap limit") {
		t.Fatalf("err %v", err)
	}
}

func TestRenderJoinSecret(t *testing.T) {
	in := RenderInput{
		Image: "img", Plan: &planv0.Plan{}, RunID: "r",
		Scenarios:      []ScenarioFile{{Name: "s.yaml", Content: []byte("x: 1\n")}},
		JoinSecretName: "my-join",
	}
	for _, d := range renderDocs(t, in) {
		if d.Kind == "Secret" && d.Metadata.Name == "my-join" {
			t.Fatal("no join token must render no join Secret")
		}
	}
	in.JoinToken = "join:r:abc"
	out, err := Render(in)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "kind: Secret") || !strings.Contains(string(out), "token: join:r:abc") || !strings.Contains(string(out), "name: my-join") {
		t.Fatalf("join secret missing:\n%s", out)
	}
	for _, e := range renderDocs(t, in)[3].Spec.Template.Spec.Containers[0].Env {
		if e.Name == "TYPHON_TOKEN" && e.ValueFrom.SecretKeyRef.Name != "my-join" {
			t.Fatalf("worker token env %+v", e)
		}
	}
}

// LogFormat reaches the controller and worker containers as --log-format;
// empty passes nothing, and an unknown format is refused.
func TestRenderLogFormat(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{HardEndUnixNano: int64(time.Minute)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 2}}}
	files := []ScenarioFile{{Name: "s.yaml", Content: []byte("name: run-1\n")}}
	in := RenderInput{Image: "img", RunID: "run-1", Workers: 1, Plan: plan, Scenarios: files, InsecurePlaintext: true}
	argsOf := func(in RenderInput) (ctrl, worker string) {
		docs := renderDocs(t, in)
		c := findDoc(t, docs, "Job", "typhon-run-1-controller")
		w := findDoc(t, docs, "Job", "typhon-run-1-worker")
		return strings.Join(c.Spec.Template.Spec.Containers[0].Args, " "), strings.Join(w.Spec.Template.Spec.Containers[0].Args, " ")
	}
	ctrl, worker := argsOf(in)
	if strings.Contains(ctrl, "--log-format") || strings.Contains(worker, "--log-format") {
		t.Fatalf("empty LogFormat added a flag: %s | %s", ctrl, worker)
	}
	in.LogFormat = "json"
	ctrl, worker = argsOf(in)
	if !strings.Contains(ctrl, "--log-format json") || !strings.Contains(worker, "--log-format json") {
		t.Fatalf("json LogFormat: %s | %s", ctrl, worker)
	}
	// The scenario paths stay the last arguments.
	if !strings.HasSuffix(ctrl, "s.yaml") || !strings.HasSuffix(worker, "s.yaml") {
		t.Fatalf("scenario not last: %s | %s", ctrl, worker)
	}
	in.LogFormat = "xml"
	if _, err := Render(in); err == nil {
		t.Fatal("unknown log format rendered")
	}
}
