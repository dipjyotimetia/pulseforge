package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc/credentials"
)

// DefaultMaxUploadBytes bounds one UploadEvidence message. gRPC's own default
// is 4 MiB, which a long run's histograms and samples easily exceed.
const DefaultMaxUploadBytes = 256 << 20

// ServerTLS loads the controller's certificate. With clientCA set, workers
// must present a certificate that chains to it (mutual TLS); bearer tokens
// are still checked on top.
func ServerTLS(certFile, keyFile, clientCA string) (*tls.Config, error) {
	if certFile == "" || keyFile == "" {
		return nil, errors.New("controller: TLS needs both a certificate and a key")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("controller: load TLS key pair: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if clientCA != "" {
		pool, err := loadPool(clientCA)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientTLS builds a worker's TLS config. caFile pins the controller's CA
// (empty uses the system roots); certFile and keyFile, when both set, are
// the worker's client certificate for mutual TLS. serverName overrides the
// name checked against the controller's certificate.
func ClientTLS(caFile, certFile, keyFile, serverName string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if caFile != "" {
		pool, err := loadPool(caFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	switch {
	case certFile != "" && keyFile != "":
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("controller: load client key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	case certFile != "" || keyFile != "":
		return nil, errors.New("controller: a client certificate needs both --tls-cert and --tls-key")
	}
	return cfg, nil
}

func loadPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("controller: read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("controller: %s holds no PEM certificates", path)
	}
	return pool, nil
}

type credsCtxKey struct{}

// WithTransportCredentials returns a context RunWorker dials with instead of
// plaintext.
func WithTransportCredentials(ctx context.Context, creds credentials.TransportCredentials) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, credsCtxKey{}, creds)
}
