package cli_test

import (
	"archive/zip"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/cli"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// A closed-loop scenario next to an open-loop one runs on every worker
// process, each with its share of the users, instead of on whichever
// worker the weighted split gave it.
func TestLocalSpreadsVirtualUsersOverWorkers(t *testing.T) {
	restore := cli.SetWorkerExecutable(buildTyphon(t))
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "shop.yaml")
	step := func(name string) string {
		return "      - name: " + name + "\n        op: http\n        kind: get\n        url: " + srv.URL + "/" + name + "\n        timeout: 2s\n      - end: true\n"
	}
	src := "name: shop\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: browse\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" + step("view") +
		"  - name: checkout\n    workload: vus:15,think=50ms\n    slots: 1\n    inFlight: 15\n    steps:\n" + step("buy") +
		"metrics:\n  - {scenario: browse, step: view, measure: latency_nano}\n  - {scenario: checkout, step: buy, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	evidence := filepath.Join(dir, "evidence")
	// Sharding, not generator timing: the timing gates are off.
	code := cli.Execute([]string{"local", "--processes", "3", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "missed_arrival_rate=off", "--evidence-dir", evidence, scenario})
	if code != 0 {
		t.Fatalf("local exit %d", code)
	}
	workers, err := os.ReadDir(filepath.Join(runDir(t, evidence, "shop"), "workers"))
	if err != nil || len(workers) != 3 {
		t.Fatalf("worker uploads %v %v", workers, err)
	}
	per := map[string]int64{}
	var total int64
	for _, w := range workers {
		n := seriesCount(t, filepath.Join(runDir(t, evidence, "shop"), "workers", w.Name(), "bundle.bin"), "checkout.buy.latency_nano")
		per[w.Name()] = n
		total += n
	}
	if total == 0 {
		t.Fatal("no checkout requests")
	}
	t.Logf("checkout requests per worker: %v", per)
	for id, n := range per {
		share := float64(n) / float64(total)
		if share < 0.20 || share > 0.47 {
			t.Fatalf("worker %s ran %.0f%% of checkout requests (%v), want about a third each", id, 100*share, per)
		}
	}
}

// seriesCount is how many values series recorded in a worker bundle.
func seriesCount(t *testing.T, bundle, series string) int64 {
	t.Helper()
	zr, err := zip.OpenReader(bundle)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	f, err := zr.Open("histograms/" + series + ".pb")
	if err != nil {
		return 0
	}
	defer f.Close()
	raw, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev0.Histogram
	if err := proto.Unmarshal(raw, &msg); err != nil {
		t.Fatal(err)
	}
	h, err := iev.Decompress(msg.GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	return h.TotalCount()
}
