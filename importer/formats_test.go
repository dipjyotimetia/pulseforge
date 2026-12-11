package importer

import (
	"os"
	"strings"
	"testing"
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
		"workload: vus:25",
		"url: https://api.shop.test/items?page=1",
		"      - pause: 500ms",
		"kind: post",
		"Content-Type: application/json",
		"Accept: application/json",
		`body: "{\"sku\": \"A-1\", \"qty\": 2}"`,
		"not imported: ResponseAssertion",
		"ramp-up of 10s",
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
