package goproto_test

import (
	"context"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/prototypes/go/internal/httpecho"
	"github.com/dipjyotimetia/pulseforge/prototypes/go/internal/scheduler"
	"github.com/dipjyotimetia/pulseforge/prototypes/go/internal/unixecho"
)

func TestShortHTTPLoop(t *testing.T) {
	echo, url, err := httpecho.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()

	_, err = scheduler.Run(context.Background(), scheduler.Config{
		Rate: 2000, Duration: 500 * time.Millisecond, Workers: 2,
		MaxInflight: 64, Arrival: "constant", Mode: "http", URL: url,
		Deadline: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestShortSidecarLoop(t *testing.T) {
	sock := t.TempDir() + "/echo.sock"
	srv, err := unixecho.Start(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	_, err = scheduler.Run(context.Background(), scheduler.Config{
		Rate: 1000, Duration: 400 * time.Millisecond, Workers: 2,
		MaxInflight: 32, Arrival: "poisson", Mode: "sidecar", Socket: sock,
	})
	if err != nil {
		t.Fatal(err)
	}
}
