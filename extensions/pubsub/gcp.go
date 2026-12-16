package pubsub

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// GCPBackend publishes and pulls with the Google Cloud Pub/Sub REST API, or
// the Pub/Sub emulator when the emulator option is set. A step's topic is
// the topic ID; for pull, group is the subscription ID. Pulled messages are
// acknowledged straight away.
type GCPBackend struct {
	Project string
	// Endpoint is the API root: https://pubsub.googleapis.com, or
	// http://<emulator host> for the emulator.
	Endpoint string
	// Token returns an OAuth2 access token. Nil sends no Authorization
	// header (the emulator needs none).
	Token func(ctx context.Context) (string, error)
	HTTP  *http.Client
}

// FromConfig returns a GCPBackend for the adapter options, and nil when
// project is not set (the adapter then keeps its in-memory broker).
// Options: project, emulator (host:port of the Pub/Sub emulator; no
// credentials are sent), endpoint (API root, default
// https://pubsub.googleapis.com). Credentials, in order: none for the
// emulator, the token option (usually a secret:// reference), then the
// GCE/GKE metadata server (workload identity).
func FromConfig(config, secrets map[string]string) (*GCPBackend, error) {
	project := strings.TrimSpace(config["project"])
	if project == "" {
		return nil, nil
	}
	b := &GCPBackend{
		Project:  project,
		Endpoint: "https://pubsub.googleapis.com",
		HTTP:     &http.Client{Timeout: 60 * time.Second},
	}
	if host := strings.TrimSpace(config["emulator"]); host != "" {
		b.Endpoint = "http://" + host
		return b, nil
	}
	if ep := strings.TrimRight(strings.TrimSpace(config["endpoint"]), "/"); ep != "" {
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, errors.New("pubsub: endpoint must be an http(s) URL")
		}
		b.Endpoint = ep
	}
	tok := strings.TrimSpace(secrets["token"])
	if tok == "" {
		tok = strings.TrimSpace(config["token"])
	}
	if tok != "" {
		b.Token = func(context.Context) (string, error) { return tok, nil }
		return b, nil
	}
	b.Token = metadataToken(b.HTTP)
	return b, nil
}

// Host is the API host, for allowlist checks.
func (b *GCPBackend) Host() string {
	u, err := url.Parse(b.Endpoint)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

// Publish sends body as one message to topic.
func (b *GCPBackend) Publish(ctx context.Context, topic, body string) error {
	req := map[string]any{"messages": []map[string]string{{"data": base64.StdEncoding.EncodeToString([]byte(body))}}}
	var out struct {
		MessageIDs []string `json:"messageIds"`
	}
	if err := b.call(ctx, "/v1/projects/"+url.PathEscape(b.Project)+"/topics/"+url.PathEscape(topic)+":publish", req, &out); err != nil {
		return err
	}
	if len(out.MessageIDs) != 1 {
		return errors.New("pubsub: publish returned no message id")
	}
	return nil
}

// Pull takes one message from subscription group and acknowledges it. The
// topic is not needed by the API; it is accepted for the step contract.
func (b *GCPBackend) Pull(ctx context.Context, _ string, group string) (string, bool, error) {
	if group == "" {
		return "", false, errors.New("pubsub: pull needs group set to a subscription ID")
	}
	sub := "/v1/projects/" + url.PathEscape(b.Project) + "/subscriptions/" + url.PathEscape(group)
	var out struct {
		Received []struct {
			AckID   string `json:"ackId"`
			Message struct {
				Data string `json:"data"`
			} `json:"message"`
		} `json:"receivedMessages"`
	}
	if err := b.call(ctx, sub+":pull", map[string]any{"maxMessages": 1}, &out); err != nil {
		return "", false, err
	}
	if len(out.Received) == 0 {
		return "", false, nil
	}
	m := out.Received[0]
	// Acknowledge before decoding: a message whose data does not decode
	// would otherwise be redelivered to every later pull forever.
	if err := b.call(ctx, sub+":acknowledge", map[string]any{"ackIds": []string{m.AckID}}, nil); err != nil {
		return "", false, err
	}
	data, err := base64.StdEncoding.DecodeString(m.Message.Data)
	if err != nil {
		return "", false, fmt.Errorf("pubsub: message data: %w", err)
	}
	return string(data), true, nil
}

func (b *GCPBackend) call(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(b.Endpoint, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if b.Token != nil {
		tok, err := b.Token(ctx)
		if err != nil {
			return fmt.Errorf("pubsub: credentials: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	hc := b.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	respBody, rerr := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if res.StatusCode/100 != 2 {
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(respBody, &e)
		msg := e.Error.Message
		if msg == "" {
			msg = strings.TrimSpace(string(respBody))
		}
		msg = truncate(msg, maxErrorText)
		return fmt.Errorf("pubsub: HTTP %d: %s", res.StatusCode, msg)
	}
	// A 2xx whose body was cut off or timed out is a failed call.
	if rerr != nil {
		return fmt.Errorf("pubsub: read response: %w", rerr)
	}
	if out == nil || len(respBody) == 0 {
		return nil
	}
	return json.Unmarshal(respBody, out)
}

// metadataTokenURL is the GCE/GKE metadata server's token endpoint.
const metadataTokenURL = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"

// metadataToken fetches and caches access tokens from the GCE/GKE metadata
// server.
func metadataToken(hc *http.Client) func(context.Context) (string, error) {
	return metadataTokenFrom(hc, metadataTokenURL, time.Now)
}

// metadataTimeout bounds one token fetch. The fetch is shared by every
// caller waiting on it, so it runs on none of their contexts.
const metadataTimeout = 30 * time.Second

// metadataTokenFrom fetches tokens from endpoint and reuses one until it is
// within a minute of expiry by now. Callers that find no usable token share
// a single fetch, and each waits for it only as long as its own context
// allows; the cache's lock is never held across the request.
func metadataTokenFrom(hc *http.Client, endpoint string, now func() time.Time) func(context.Context) (string, error) {
	type fetch struct {
		done chan struct{}
		tok  string
		err  error
	}
	var (
		mu       sync.Mutex
		tok      string
		expires  time.Time
		inflight *fetch
	)
	return func(ctx context.Context) (string, error) {
		mu.Lock()
		if tok != "" && expires.Sub(now()) > time.Minute {
			t := tok
			mu.Unlock()
			return t, nil
		}
		f := inflight
		if f == nil {
			f = &fetch{done: make(chan struct{})}
			inflight = f
			go func() {
				fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metadataTimeout)
				defer cancel()
				t, ttl, err := fetchMetadataToken(fctx, hc, endpoint)
				mu.Lock()
				if err == nil {
					tok, expires = t, now().Add(ttl)
				}
				inflight = nil
				mu.Unlock()
				f.tok, f.err = t, err
				close(f.done)
			}()
		}
		mu.Unlock()
		select {
		case <-f.done:
			return f.tok, f.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// fetchMetadataToken asks the metadata server for an access token and its
// lifetime.
func fetchMetadataToken(ctx context.Context, hc *http.Client, endpoint string) (string, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	res, err := hc.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("metadata server: %w (set the token option outside GCP)", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("metadata server: HTTP %d", res.StatusCode)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", 0, err
	}
	return out.AccessToken, time.Duration(out.ExpiresIn) * time.Second, nil
}

// maxErrorText bounds the server text kept in an error: a failing op's
// message is recorded per op, and an HTML error page can be megabytes.
const maxErrorText = 512

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Cut on a rune boundary.
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
