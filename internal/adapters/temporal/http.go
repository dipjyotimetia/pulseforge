package temporal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dipjyotimetia/typhon/internal/envvar"
)

// HTTPClient talks to a real Temporal cluster through the frontend's HTTP
// API (/api/v1/namespaces/...), so this package still needs no Temporal SDK.
// The HTTP API is served by Temporal Server 1.22+ (port 7243 by default,
// 8233 on `temporal server start-dev`) and by Temporal Cloud.
type HTTPClient struct {
	// BaseURL is the HTTP API root, e.g. http://temporal-frontend:7243.
	BaseURL   string
	Namespace string
	// TaskQueue receives started workflows.
	TaskQueue string
	// APIKey, when set, is sent as a bearer token (Temporal Cloud API keys).
	APIKey   string
	Identity string
	HTTP     *http.Client
}

// Environment variables read by FromEnv.
const (
	EnvHTTP      = "TYPHON_TEMPORAL_HTTP"
	EnvNamespace = "TYPHON_TEMPORAL_NAMESPACE"
	EnvTaskQueue = "TYPHON_TEMPORAL_TASK_QUEUE"
	EnvAPIKey    = "TYPHON_TEMPORAL_API_KEY"
)

// FromEnv returns an HTTPClient when TYPHON_TEMPORAL_HTTP is set, and nil
// otherwise (the adapter then uses MemClient).
func FromEnv() (*HTTPClient, error) {
	base := strings.TrimSpace(envvar.Get(EnvHTTP))
	if base == "" {
		return nil, nil
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("temporal: %s must be an http(s) URL", EnvHTTP)
	}
	ns := strings.TrimSpace(envvar.Get(EnvNamespace))
	if ns == "" {
		ns = "default"
	}
	return &HTTPClient{
		BaseURL:   strings.TrimRight(base, "/"),
		Namespace: ns,
		TaskQueue: strings.TrimSpace(envvar.Get(EnvTaskQueue)),
		APIKey:    envvar.Get(EnvAPIKey),
		Identity:  "typhon",
		HTTP:      &http.Client{Timeout: 30 * time.Second},
	}, nil
}

// Host is the API host, for allowlist checks.
func (c *HTTPClient) Host() string {
	u, err := url.Parse(c.BaseURL)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

type apiPayload struct {
	Metadata map[string]string `json:"metadata"`
	Data     string            `json:"data"`
}

type apiPayloads struct {
	Payloads []apiPayload `json:"payloads"`
}

// jsonPayloads encodes input as one json/plain payload. Text that is not
// valid JSON is sent as a JSON string. Empty input sends no payloads.
func jsonPayloads(input string) *apiPayloads {
	if input == "" {
		return nil
	}
	data := []byte(input)
	if !json.Valid(data) {
		data, _ = json.Marshal(input)
	}
	return &apiPayloads{Payloads: []apiPayload{{
		Metadata: map[string]string{"encoding": base64.StdEncoding.EncodeToString([]byte("json/plain"))},
		Data:     base64.StdEncoding.EncodeToString(data),
	}}}
}

// StartWorkflow starts workflow on the configured task queue. An empty id
// gets a random one.
func (c *HTTPClient) StartWorkflow(ctx context.Context, workflow, id, input string) (string, error) {
	if c.TaskQueue == "" {
		return "", fmt.Errorf("temporal: %s is required to start workflows", EnvTaskQueue)
	}
	if id == "" {
		id = "typhon-" + randomHex(8)
	}
	body := map[string]any{
		"workflowType": map[string]string{"name": workflow},
		"taskQueue":    map[string]string{"name": c.TaskQueue},
		"requestId":    randomHex(16),
		"identity":     c.Identity,
	}
	if p := jsonPayloads(input); p != nil {
		body["input"] = p
	}
	var out struct {
		RunID string `json:"runId"`
	}
	if err := c.post(ctx, "/workflows/"+url.PathEscape(id), body, &out); err != nil {
		return "", err
	}
	return out.RunID, nil
}

// Signal sends signal to a workflow; an empty runID targets the latest run.
func (c *HTTPClient) Signal(ctx context.Context, workflowID, runID, signal, input string) error {
	body := map[string]any{
		"workflowExecution": map[string]string{"workflowId": workflowID, "runId": runID},
		"signalName":        signal,
		"identity":          c.Identity,
		"requestId":         randomHex(16),
	}
	if p := jsonPayloads(input); p != nil {
		body["input"] = p
	}
	return c.post(ctx, "/workflows/"+url.PathEscape(workflowID)+"/signal/"+url.PathEscape(signal), body, nil)
}

// Query runs a query and returns its first result payload as text: JSON
// for json/plain results, with a JSON string unquoted.
func (c *HTTPClient) Query(ctx context.Context, workflowID, runID, query string) (string, error) {
	body := map[string]any{
		"execution": map[string]string{"workflowId": workflowID, "runId": runID},
		"query":     map[string]string{"queryType": query},
	}
	var out struct {
		QueryResult json.RawMessage `json:"queryResult"`
	}
	if err := c.post(ctx, "/workflows/"+url.PathEscape(workflowID)+"/query/"+url.PathEscape(query), body, &out); err != nil {
		return "", err
	}
	return firstPayloadText(out.QueryResult)
}

// firstPayloadText reads either the standard {payloads:[{metadata,data}]}
// form or the HTTP API's shorthand form (a plain JSON array of values).
func firstPayloadText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var std apiPayloads
	if err := json.Unmarshal(raw, &std); err == nil && len(std.Payloads) > 0 && std.Payloads[0].Data != "" {
		data, err := base64.StdEncoding.DecodeString(std.Payloads[0].Data)
		if err != nil {
			return "", fmt.Errorf("temporal: query result: %w", err)
		}
		return unquote(data), nil
	}
	var short []json.RawMessage
	if err := json.Unmarshal(raw, &short); err == nil {
		if len(short) == 0 {
			return "", nil
		}
		return unquote(short[0]), nil
	}
	return unquote(raw), nil
}

func unquote(data []byte) string {
	var s string
	if json.Unmarshal(data, &s) == nil {
		return s
	}
	return string(data)
}

func (c *HTTPClient) post(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	u := c.BaseURL + "/api/v1/namespaces/" + url.PathEscape(c.Namespace) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	respBody, rerr := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if res.StatusCode/100 != 2 {
		var e struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(respBody, &e)
		msg := e.Message
		if msg == "" {
			msg = strings.TrimSpace(string(respBody))
		}
		msg = truncate(msg, maxErrorText)
		return &apiError{Status: res.StatusCode, Message: msg}
	}
	// A 2xx whose body was cut off or timed out is a failed call.
	if rerr != nil {
		return fmt.Errorf("temporal: read response: %w", rerr)
	}
	if out == nil || len(respBody) == 0 {
		return nil
	}
	return json.Unmarshal(respBody, out)
}

// apiError is a non-2xx answer from the Temporal HTTP API.
type apiError struct {
	Status  int
	Message string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("temporal: HTTP %d: %s", e.Status, e.Message)
}

// IsNotFound reports a missing workflow or namespace.
func IsNotFound(err error) bool {
	ae, ok := errors.AsType[*apiError](err)
	return ok && ae.Status == http.StatusNotFound
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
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
