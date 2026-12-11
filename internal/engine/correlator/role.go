package correlator

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Role owns one FNV partition of a correlator engine.
type Role struct {
	Eng *Engine
	N   int
	ID  int
	// Token, when set, is the bearer token every request must carry.
	Token string
	// MaxBodyBytes bounds one request body. Zero is DefaultMaxBodyBytes.
	MaxBodyBytes int64
}

// DefaultMaxBodyBytes bounds a correlator request: a key and one
// base64 payload.
const DefaultMaxBodyBytes int64 = 16 << 20

// Accept delivers payload only when Shard(key, N) equals this role's id.
// Any other key returns false and is not queued.
func (r *Role) Accept(key string, payload []byte) bool {
	if r == nil || r.Eng == nil {
		return false
	}
	if Shard(key, r.N) != r.ID {
		return false
	}
	return r.Eng.Deliver(key, payload)
}

type wireReq struct {
	Key        string `json:"key"`
	PayloadB64 string `json:"payload_b64"`
	TimeoutMS  int64  `json:"timeout_ms"`
}

type wireResp struct {
	OK         bool   `json:"ok"`
	PayloadB64 string `json:"payload_b64,omitempty"`
	Error      string `json:"error,omitempty"`
}

// Handler serves POST /v0/deliver, POST /v0/await, and GET /v0/stats.
func (r *Role) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v0/deliver", r.handleDeliver)
	mux.HandleFunc("POST /v0/await", r.handleAwait)
	mux.HandleFunc("GET /v0/stats", r.handleStats)
	limit := DefaultMaxBodyBytes
	token := ""
	if r != nil {
		token = r.Token
		if r.MaxBodyBytes > 0 {
			limit = r.MaxBodyBytes
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if token != "" {
			got, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
			if !ok || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(got)), []byte(token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		req.Body = http.MaxBytesReader(w, req.Body, limit)
		mux.ServeHTTP(w, req)
	})
}

func (r *Role) handleDeliver(w http.ResponseWriter, req *http.Request) {
	body, payload, ok := readWire(w, req)
	if !ok {
		return
	}
	if !r.Accept(body.Key, payload) {
		writeJSON(w, wireResp{OK: false, Error: "rejected"})
		return
	}
	writeJSON(w, wireResp{OK: true})
}

func (r *Role) handleAwait(w http.ResponseWriter, req *http.Request) {
	body, _, ok := readWire(w, req)
	if !ok {
		return
	}
	if r == nil || r.Eng == nil {
		writeJSON(w, wireResp{OK: false, Error: "no engine"})
		return
	}
	if Shard(body.Key, r.N) != r.ID {
		writeJSON(w, wireResp{OK: false, Error: "rejected"})
		return
	}
	timeout := time.Duration(body.TimeoutMS) * time.Millisecond
	payload, err := r.Eng.Await(req.Context(), body.Key, timeout)
	if err != nil {
		writeJSON(w, wireResp{OK: false, Error: err.Error()})
		return
	}
	writeJSON(w, wireResp{OK: true, PayloadB64: base64.StdEncoding.EncodeToString(payload)})
}

func (r *Role) handleStats(w http.ResponseWriter, _ *http.Request) {
	if r == nil || r.Eng == nil {
		http.Error(w, "no engine", http.StatusInternalServerError)
		return
	}
	st := r.Eng.Stats()
	writeJSON(w, map[string]uint64{
		"registered": st.Registered,
		"delivered":  st.Delivered,
		"matched":    st.Matched,
		"expired":    st.Expired,
		"rejected":   st.Rejected,
		"dropped":    st.Dropped,
		"stale":      st.Stale,
	})
}

func readWire(w http.ResponseWriter, req *http.Request) (wireReq, []byte, bool) {
	var body wireReq
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return wireReq{}, nil, false
	}
	if body.PayloadB64 == "" {
		return body, nil, true
	}
	payload, err := base64.StdEncoding.DecodeString(body.PayloadB64)
	if err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return wireReq{}, nil, false
	}
	return body, payload, true
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// Client calls a role's HTTP handler.
type Client struct {
	BaseURL string
	// Token is sent as a bearer token when set.
	Token string
}

// Deliver posts key and payload to /v0/deliver.
func (c *Client) Deliver(ctx context.Context, key string, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := c.post(ctx, "/v0/deliver", wireReq{
		Key:        key,
		PayloadB64: base64.StdEncoding.EncodeToString(payload),
	})
	if err != nil {
		return err
	}
	if !resp.OK {
		if resp.Error == "" {
			return errors.New("rejected")
		}
		return errors.New(resp.Error)
	}
	return nil
}

// Await posts key and timeout_ms to /v0/await.
// A cancelled ctx is returned as ctx.Err(). An engine timeout is ErrTimeout.
func (c *Client) Await(ctx context.Context, key string, timeout time.Duration) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := c.post(ctx, "/v0/await", wireReq{
		Key:       key,
		TimeoutMS: timeout.Milliseconds(),
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK {
		if resp.Error == ErrTimeout.Error() {
			return nil, ErrTimeout
		}
		if resp.Error == "" {
			return nil, errors.New("rejected")
		}
		return nil, errors.New(resp.Error)
	}
	if resp.PayloadB64 == "" {
		return []byte{}, nil
	}
	return base64.StdEncoding.DecodeString(resp.PayloadB64)
}

func (c *Client) post(ctx context.Context, path string, body wireReq) (wireResp, error) {
	if c == nil || c.BaseURL == "" {
		return wireResp{}, errors.New("correlator: empty base url")
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		return wireResp{}, err
	}
	url := strings.TrimRight(c.BaseURL, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &buf)
	if err != nil {
		return wireResp{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return wireResp{}, ctx.Err()
		}
		return wireResp{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return wireResp{}, fmt.Errorf("correlator: %s: %s", res.Status, bytes.TrimSpace(b))
	}
	var out wireResp
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return wireResp{}, err
	}
	return out, nil
}
