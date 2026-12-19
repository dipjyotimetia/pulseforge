package controller

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/dipjyotimetia/typhon/contracts/worker/v0/workerv0connect"
)

// NewRunAdminClient dials a multi-run controller's RunAdmin service at
// addr (host:port or a URL), over TLS when tlsCfg is set. Pass the admin
// or a run's token in the Authorization header of each call. The returned
// func closes idle connections.
func NewRunAdminClient(addr string, tlsCfg *tls.Config) (workerv0connect.RunAdminClient, func(), error) {
	if err := checkControllerScheme(addr, tlsCfg != nil); err != nil {
		return nil, nil, err
	}
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:               nil,
		ForceAttemptHTTP2:   true,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext:         d.DialContext,
		Protocols:           new(http.Protocols),
	}
	tr.Protocols.SetHTTP1(true)
	var rt http.RoundTripper = tr
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg.Clone()
		tr.Protocols.SetHTTP2(true)
		rt = httpsOnly{tr}
	}
	base := controllerURL(addr, tlsCfg != nil)
	client := workerv0connect.NewRunAdminClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: rt}, base)))
	return client, tr.CloseIdleConnections, nil
}

// WithBearer returns ctx with a Connect client call context that sends
// token as the bearer token.
func WithBearer(ctx context.Context, token string) context.Context {
	return withHeader(ctx, http.Header{"Authorization": {"Bearer " + token}})
}
