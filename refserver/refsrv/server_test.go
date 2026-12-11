package refsrv

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestHealthAndEcho(t *testing.T) {
	httpAddr := freeAddr(t)
	grpcAddr := freeAddr(t)
	srv, err := NewServer(httpAddr, grpcAddr, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	time.Sleep(50 * time.Millisecond)

	raw := []byte(`{"latency":{"kind":"fixed","fixed_ns":2000000},"rand_seed":42}`)
	req, _ := http.NewRequest(http.MethodPost, "http://"+httpAddr+"/control/script", bytes.NewReader(raw))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	resp, err = http.Get("http://" + httpAddr + "/control/health")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("health: %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp, err = http.Get("http://" + httpAddr + "/http/echo?body=hi")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "hi" {
		t.Fatalf("echo body %q", b)
	}
}
