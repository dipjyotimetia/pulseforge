package accuracy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"time"
)

// Harness talks to a running refserver HTTP control plane.
type Harness struct {
	BaseURL string
	Client  *http.Client
}

func NewHarness(base string) *Harness {
	if base == "" {
		base = os.Getenv("REFSERVER_URL")
	}
	return &Harness{
		BaseURL: stringsTrimRightSlash(base),
		Client:  &http.Client{Timeout: 2 * time.Minute},
	}
}

func stringsTrimRightSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}

// ApplyScript POSTs JSON to /control/script.
func (h *Harness) ApplyScript(ctx context.Context, scriptJSON []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+"/control/script", bytes.NewReader(scriptJSON))
	if err != nil {
		return err
	}
	resp, err := h.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("control/script: %s", b)
	}
	return nil
}

// TruthRecord mirrors refserver ground truth.
type TruthRecord struct {
	ServiceTimeNS int64 `json:"service_time_ns"`
	StatusCode    int   `json:"status_code,omitempty"`
}

type truthResp struct {
	Records []TruthRecord `json:"records"`
}

// FetchTruth returns recent ground-truth rows.
func (h *Harness) FetchTruth(ctx context.Context, limit int) ([]TruthRecord, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/control/truth?limit=%d", h.BaseURL, limit), nil)
	if err != nil {
		return nil, err
	}
	resp, err := h.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out truthResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Records, nil
}

// Percentile computes p in [0,1] from sorted samples.
func Percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

// CompareLatency checks generator vs truth percentiles with tolerance.
func CompareLatency(arrivalsNS []int64, truth []TruthRecord, baselineNS int64, tolNS int64) error {
	if len(arrivalsNS) < 10 {
		return fmt.Errorf("too few arrival samples: %d", len(arrivalsNS))
	}
	service := make([]int64, 0, len(truth))
	for _, tr := range truth {
		if tr.StatusCode == 0 || tr.StatusCode == 200 {
			service = append(service, tr.ServiceTimeNS)
		}
	}
	if len(service) < 10 {
		return fmt.Errorf("too few truth samples: %d", len(service))
	}
	sort.Slice(arrivalsNS, func(i, j int) bool { return arrivalsNS[i] < arrivalsNS[j] })
	sort.Slice(service, func(i, j int) bool { return service[i] < service[j] })

	for _, p := range []float64{0.5, 0.9} {
		a := Percentile(arrivalsNS, p)
		want := Percentile(service, p) + baselineNS
		diff := a - want
		if diff < 0 {
			diff = -diff
		}
		if diff > tolNS {
			return fmt.Errorf("p%0.0f arrival %d vs truth+baseline %d (diff %d > tol %d)", p*100, a, want, diff, tolNS)
		}
	}
	return nil
}

// StartRefserver builds and runs refserver; returns cleanup and base URL.
func StartRefserver(ctx context.Context) (baseURL string, cleanup func(), err error) {
	dir, err := os.MkdirTemp("", "refserver-*")
	if err != nil {
		return "", nil, err
	}
	bin := filepath.Join(dir, "refserver")
	moduleRoot, err := findModuleRoot()
	if err != nil {
		os.RemoveAll(dir)
		return "", nil, err
	}
	build := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/refserver")
	build.Dir = moduleRoot
	if out, err := build.CombinedOutput(); err != nil {
		os.RemoveAll(dir)
		return "", nil, fmt.Errorf("build refserver: %w: %s", err, out)
	}

	httpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, err
	}
	httpPort := httpLn.Addr().String()
	_ = httpLn.Close()
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, err
	}
	grpcPort := grpcLn.Addr().String()
	_ = grpcLn.Close()

	cmd := exec.Command(bin, "-http", httpPort, "-grpc", grpcPort)
	cmd.Dir = moduleRoot
	if err := cmd.Start(); err != nil {
		os.RemoveAll(dir)
		return "", nil, err
	}

	baseURL = "http://" + httpPort
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/control/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}

	cleanup = func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		os.RemoveAll(dir)
	}
	return baseURL, cleanup, nil
}

func findModuleRoot() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found from %s", wd)
		}
		dir = parent
	}
}
