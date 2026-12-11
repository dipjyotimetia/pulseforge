package importer

import (
	"os"
	"strings"
	"testing"
	"time"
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
		"not imported: ResponseAssertion",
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
		"kind: request",
		"method: OPTIONS",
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
