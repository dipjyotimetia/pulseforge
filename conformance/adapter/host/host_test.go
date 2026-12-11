package host_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/conformance/adapter/host"
	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/echo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1 << 20

func startInProcess(t *testing.T) (*grpc.ClientConn, func()) {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	echo.NewServer().Register(srv)
	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("serve: %v", err)
		}
	}()
	dialer := func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(dialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	return conn, func() {
		conn.Close()
		srv.Stop()
	}
}

func TestEchoInProcess(t *testing.T) {
	conn, stop := startInProcess(t)
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := host.Run(ctx, host.RunOptions{Conn: conn}); err != nil {
		t.Fatal(err)
	}
}

func TestEchoSubprocess(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join("..", "..", ".."))
	echoMain := filepath.Join(repoRoot, "examples", "echo-adapter", "go")

	socket := filepath.Join(os.TempDir(), fmt.Sprintf("pulseforge-echo-test-%d.sock", time.Now().UnixNano()))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bin := filepath.Join(t.TempDir(), "echo-adapter")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Dir = echoMain
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build echo adapter: %v\n%s", err, out)
	}

	cmd := exec.CommandContext(ctx, bin, "-socket", socket)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		waitDone := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}
		_ = os.Remove(socket)
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("socket not created")
		}
		time.Sleep(20 * time.Millisecond)
	}

	conn, err := host.DialUnix(ctx, socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := host.Run(ctx, host.RunOptions{Conn: conn}); err != nil {
		t.Fatal(err)
	}
}
