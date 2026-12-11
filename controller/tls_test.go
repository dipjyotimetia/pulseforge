package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/engine/run"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/test/bufconn"
)

type testPKI struct {
	dir                                              string
	ca, serverCert, serverKey, clientCert, clientKey string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "pulseforge-test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	p := testPKI{dir: dir, ca: filepath.Join(dir, "ca.pem")}
	writePEM(t, p.ca, "CERTIFICATE", caDER)
	leaf := func(name string, serial int64, usage x509.ExtKeyUsage) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
			DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		c, k := filepath.Join(dir, name+".pem"), filepath.Join(dir, name+"-key.pem")
		writePEM(t, c, "CERTIFICATE", der)
		writePEM(t, k, "EC PRIVATE KEY", keyDER)
		return c, k
	}
	p.serverCert, p.serverKey = leaf("controller.test", 2, x509.ExtKeyUsageServerAuth)
	p.clientCert, p.clientKey = leaf("worker-a", 3, x509.ExtKeyUsageClientAuth)
	return p
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// runTLSWorker serves a manager with mutual TLS on bufconn and runs one
// worker with the given client config.
func runTLSWorker(t *testing.T, pki testPKI, client *tls.Config) error {
	t.Helper()
	srvCfg, err := ServerTLS(pki.serverCert, pki.serverKey, pki.ca)
	if err != nil {
		t.Fatal(err)
	}
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), TLS: srvCfg})
	plan := testPlan("demo", int64(time.Hour), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	subject := "worker-a"
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, ok := m.WorkerAssignment(subject); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = WithDialer(ctx, func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })
	ctx = WithTransportCredentials(ctx, credentials.NewTLS(client))
	return RunWorker(ctx, "passthrough:///controller.test", plan, IssueToken(testSecret, RoleWorker, subject), nil, 0, 1, exec)
}

func TestMutualTLS(t *testing.T) {
	pki := newTestPKI(t)
	good, err := ClientTLS(pki.ca, pki.clientCert, pki.clientKey, "controller.test")
	if err != nil {
		t.Fatal(err)
	}
	if err := runTLSWorker(t, pki, good); err != nil {
		t.Fatalf("worker with a client certificate: %v", err)
	}
}

func TestMutualTLSRejectsWorkerWithoutCertificate(t *testing.T) {
	pki := newTestPKI(t)
	noCert, err := ClientTLS(pki.ca, "", "", "controller.test")
	if err != nil {
		t.Fatal(err)
	}
	if err := runTLSWorker(t, pki, noCert); err == nil {
		t.Fatal("worker without a client certificate was accepted")
	}
}

func TestClientTLSNeedsBothHalves(t *testing.T) {
	if _, err := ClientTLS("", "cert.pem", "", ""); err == nil {
		t.Fatal("certificate without key accepted")
	}
	if _, err := ServerTLS("", "", ""); err == nil {
		t.Fatal("server TLS without a certificate accepted")
	}
}
