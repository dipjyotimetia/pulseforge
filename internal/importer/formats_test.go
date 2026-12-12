package importer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
)

func read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestJMeter(t *testing.T) {
	y, err := JMeter(read(t, "testdata/plan.jmx"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"name: Shop_API",
		"hardEnd: 120s",
		"allowHosts: [api.shop.test]",
		"name: Browse_users",
		`workload: "vus:25,rampUp=10s"`,
		"url: https://api.shop.test/items?page=1",
		"      - pause: 500ms",
		"kind: post",
		"Content-Type: application/json",
		"Accept: application/json",
		`body: "{\"sku\": \"A-1\", \"qty\": 2}"`,
		"expectStatus: [200]",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if strings.Contains(y, "/nope") {
		t.Errorf("disabled sampler imported:\n%s", y)
	}
	mustValidate(t, y)
	if _, err := JMeter("<html/>"); err == nil {
		t.Fatal("non-JMeter XML accepted")
	}
}

func TestHAR(t *testing.T) {
	src := read(t, "testdata/capture.har")
	y, err := HAR(src, HAROptions{KeepPauses: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"allowHosts: [shop.test]",
		"url: https://shop.test/api/cart",
		"kind: post",
		`body: "{\"sku\":1}"`,
		"Skipped 1 OPTIONS (CORS preflight)",
		"      - pause: 1500ms",
		"1 skipped",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	for _, bad := range []string{"logo.png", ":authority", "Cookie", "Content-Length"} {
		if strings.Contains(y, bad) {
			t.Errorf("%q should be dropped:\n%s", bad, y)
		}
	}
	mustValidate(t, y)
	all, err := HAR(src, HAROptions{IncludeAssets: true})
	if err != nil || !strings.Contains(all, "logo.png") || !strings.Contains(all, "cdn.shop.test") {
		t.Fatalf("include assets: %v\n%s", err, all)
	}
	if _, err := HAR(`{"log":{"entries":[]}}`, HAROptions{}); err == nil {
		t.Fatal("empty HAR accepted")
	}
}

func TestK6Options(t *testing.T) {
	y, err := K6("export const options = { vus: 10, duration: '45s' };\nexport default function () { http.put('https://api.test/x'); http.del(`https://api.test/y`); }")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(y, "workload: vus:10") || !strings.Contains(y, "hardEnd: 45s") || !strings.Contains(y, "kind: put") || !strings.Contains(y, "kind: delete") {
		t.Fatalf("k6 yaml:\n%s", y)
	}
	mustValidate(t, y)
}

func TestK6OptionsMapping(t *testing.T) {
	for name, tc := range map[string]struct {
		src, workload string
		hard          time.Duration
	}{
		"compound duration": {"export const options = { vus: 3, duration: '1m30s' };", "vus:3", 90 * time.Second},
		"stages": {`export let options = {
  stages: [
    { duration: '30s', target: 20 },
    { target: 20, duration: "1m" },
    { duration: '10s', target: 0 },
  ],
};`, "vustages:1,30s:20,60s:20,10s:0", 100 * time.Second},
		"stages from vus":          {"export const options = { vus: 5, stages: [{ duration: '10s', target: 10 }] };", "vustages:5,10s:10", 10 * time.Second},
		"duration outside options": {"const pause = { duration: '5s' };\nexport const options = { vus: 2 };", "vus:2", 0},
		"no options":               {"const x = { vus: 9, duration: '5s' };", "", 0},
	} {
		t.Run(name, func(t *testing.T) {
			w, hard := k6Options(tc.src)
			want := tc.workload
			if w != want || hard != tc.hard {
				t.Fatalf("workload %q hard %s, want %q %s", w, hard, want, tc.hard)
			}
		})
	}
	y, err := K6("export const options = { stages: [{ duration: '20s', target: 4 }, { duration: '10s', target: 0 }] };\nexport default function () { http.get('https://api.test/x'); }")
	if err != nil {
		t.Fatal(err)
	}
	mustValidate(t, y)
}

// Recorded values that YAML would read as numbers, or that look like
// template substitutions, come back through the compiler as the same text.
func TestTrickyValuesRoundTrip(t *testing.T) {
	values := []string{"0x1F", "0o17", ".inf", ".NaN", "123", "1e3", "-", "*ref", "&anchor", "#hash", "a: b", "yes", "~",
		`{"query":"{{ user }}"}`, "{{", "tail }}", "line1\nline2", "tab\there"}
	var reqs []Request
	for i, v := range values {
		reqs = append(reqs, Request{Method: "POST", URL: "https://api.test/x?q=" + strconv.Itoa(i), Headers: [][2]string{{"X-Val", v}}, Body: v})
	}
	y := Doc{Name: "tricky", Scenarios: []Scenario{{Name: "s", Requests: reqs}}}.YAML()
	mustValidate(t, y)
	path := filepath.Join(t.TempDir(), "t.yaml")
	if err := os.WriteFile(path, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var rendered []string
	for _, tpl := range plan.GetTemplates() {
		var sb strings.Builder
		for _, sg := range tpl.GetSegments() {
			if _, isLit := sg.GetPart().(*planv0.TemplateSegment_Literal); !isLit {
				t.Fatalf("recorded text became a substitution: %+v", sg)
			}
			sb.Write(sg.GetLiteral())
		}
		rendered = append(rendered, sb.String())
	}
	all := strings.Join(rendered, "\n")
	for _, v := range values {
		want, _ := json.Marshal(v)
		if !strings.Contains(all, string(want)) {
			t.Errorf("value %q not carried through; templates:\n%s", v, all)
		}
	}
}

// A JMeter name with carriage returns cannot inject YAML keys through the
// notes written as comments.
func TestJMeterNamesCannotInjectKeys(t *testing.T) {
	src := `<?xml version="1.0"?><jmeterTestPlan><hashTree><TestPlan testname="p"/><hashTree>
<ThreadGroup testname="tg&#13;includes: [x.yaml]&#13;x"><stringProp name="ThreadGroup.num_threads">1</stringProp><stringProp name="ThreadGroup.ramp_time">soon</stringProp></ThreadGroup><hashTree>
<HTTPSamplerProxy testname="get"><stringProp name="HTTPSampler.domain">api.test</stringProp><stringProp name="HTTPSampler.protocol">https</stringProp><stringProp name="HTTPSampler.path">/x</stringProp><stringProp name="HTTPSampler.method">GET</stringProp></HTTPSamplerProxy><hashTree/>
<FooElement testname="evil&#13;hardEnd: 999h"/><hashTree/>
</hashTree></hashTree></hashTree></jmeterTestPlan>`
	y, err := JMeter(src)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(y, "\n") {
		if strings.HasPrefix(line, "includes:") || strings.HasPrefix(line, "hardEnd: 999h") {
			t.Fatalf("injected key %q in\n%s", line, y)
		}
	}
	if strings.ContainsAny(y, "\r  ") {
		t.Fatalf("line break kept:\n%q", y)
	}
	mustValidate(t, y)
}

func TestHARFormParams(t *testing.T) {
	src := `{"log":{"entries":[{"request":{"method":"POST","url":"https://shop.test/login","headers":[],
		"postData":{"mimeType":"application/x-www-form-urlencoded","text":"","params":[{"name":"user","value":"a b"},{"name":"pw","value":"x"}]}},
		"response":{"content":{"mimeType":"text/html"}}}]}}`
	y, err := HAR(src, HAROptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"body: pw=x&user=a+b", "Content-Type: application/x-www-form-urlencoded"} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	mustValidate(t, y)
}

func TestK6Notes(t *testing.T) {
	src := "import http from 'k6/http';\nimport { check, sleep } from 'k6';\nexport const options = { vus: 2, duration: '10s', thresholds: { http_req_duration: ['p(95)<200'] } };\nexport default function () {\n  const r = http.get('https://shop.test/');\n  check(r, { ok: (r) => r.status === 200 });\n  sleep(1);\n}\n"
	y, err := K6(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"check() calls", "thresholds", "sleep() calls"} {
		if !strings.Contains(y, want) {
			t.Errorf("missing note %q in\n%s", want, y)
		}
	}
	mustValidate(t, y)
}

func TestJMeterHeaderPrecedenceLoopsAndSetup(t *testing.T) {
	src := `<?xml version="1.0"?><jmeterTestPlan><hashTree><TestPlan testname="p" enabled="true"/><hashTree>
<HeaderManager testname="outer" enabled="true"><collectionProp name="HeaderManager.headers"><elementProp name="" elementType="Header"><stringProp name="Header.name">Accept</stringProp><stringProp name="Header.value">text/html</stringProp></elementProp></collectionProp></HeaderManager><hashTree/>
<SetupThreadGroup testname="setup" enabled="true"><stringProp name="ThreadGroup.num_threads">1</stringProp></SetupThreadGroup><hashTree>
<HTTPSamplerProxy testname="seed" enabled="true"><stringProp name="HTTPSampler.domain">shop.test</stringProp><stringProp name="HTTPSampler.path">/seed</stringProp><stringProp name="HTTPSampler.method">POST</stringProp></HTTPSamplerProxy><hashTree/>
</hashTree>
<ThreadGroup testname="users" enabled="true"><stringProp name="ThreadGroup.num_threads">2</stringProp></ThreadGroup><hashTree>
<HeaderManager testname="inner" enabled="true"><collectionProp name="HeaderManager.headers"><elementProp name="" elementType="Header"><stringProp name="Header.name">accept</stringProp><stringProp name="Header.value">application/json</stringProp></elementProp></collectionProp></HeaderManager><hashTree/>
<LoopController testname="thrice" enabled="true"><stringProp name="LoopController.loops">3</stringProp></LoopController><hashTree>
<HTTPSamplerProxy testname="item" enabled="true"><stringProp name="HTTPSampler.domain">shop.test</stringProp><stringProp name="HTTPSampler.path">/item</stringProp><stringProp name="HTTPSampler.method">GET</stringProp></HTTPSamplerProxy><hashTree/>
</hashTree></hashTree></hashTree></hashTree></jmeterTestPlan>`
	y, err := JMeter(src)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(y, "url: http://shop.test/item"); n != 1 || !strings.Contains(y, "loop:\n          count: 3\n") {
		t.Errorf("loop of 3 must be one loop step with count 3:\n%s", y)
	}
	if strings.Contains(y, "/seed") || !strings.Contains(y, "setUp/tearDown") {
		t.Errorf("setUp group imported as load:\n%s", y)
	}
	if strings.Contains(y, "text/html") || !strings.Contains(y, "application/json") {
		t.Errorf("inner header manager must win:\n%s", y)
	}
	mustValidate(t, y)
}
