package mockserver

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// catalogSize is how many products a listing pages through. Any positive
// id is a product, so plans can use run-unique numbers as ids.
const catalogSize = 500

type product struct {
	ID          int     `json:"id"`
	SKU         string  `json:"sku"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Price       float64 `json:"price"`
	Stock       int     `json:"stock"`
	Category    string  `json:"category"`
}

var categories = []string{"books", "garden", "kitchen", "music", "outdoor", "toys"}

func productByID(id int) product {
	return product{
		ID:          id,
		SKU:         fmt.Sprintf("SKU-%05d", id),
		Name:        fmt.Sprintf("Product %d", id),
		Description: "A sturdy, well reviewed item from the mock catalogue, kept short so responses stay realistic.",
		Price:       float64(499+(id*137)%9500) / 100,
		Stock:       (id * 31) % 200,
		Category:    categories[id%len(categories)],
	}
}

var idSeq atomic.Uint64

func nextID(prefix string) string {
	return fmt.Sprintf("%s_%08d", prefix, idSeq.Add(1))
}

func (s *Server) httpRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /mock/stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.stats.Snapshot())
	})
	mux.HandleFunc("POST /mock/reset", func(w http.ResponseWriter, _ *http.Request) {
		s.stats.Reset()
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	})
	mux.HandleFunc("GET /mock/config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(s.cfg.JSON())
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		s.stats.WritePrometheus(w)
	})

	mux.HandleFunc("POST /api/login", s.handleLogin)
	mux.HandleFunc("GET /api/products", s.handleProducts)
	mux.HandleFunc("GET /api/products/{id}", s.handleProduct)
	mux.HandleFunc("POST /api/cart", s.handleCart)
	mux.HandleFunc("POST /api/checkout", s.handleCheckout)
	mux.HandleFunc("GET /ws/chat", s.handleChat)
	return mux
}

// reply sleeps ep's service time, then writes status and body unless the
// draw is a scripted error, and records the request. ok decides the
// recorded outcome of a non-error reply (a 4xx the client caused is an
// error too).
func (s *Server) reply(w http.ResponseWriter, r *http.Request, ep string, in int, status int, body any) {
	start := time.Now()
	failed, err := s.work(r.Context(), ep)
	if err != nil {
		return // client went away
	}
	if failed {
		status = s.beh.errorStatus(ep)
		body = map[string]string{"error": "scripted failure", "endpoint": ep}
	}
	raw, _ := json.Marshal(body)
	service := time.Since(start)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Server-Timing", fmt.Sprintf("app;dur=%.3f", float64(service.Microseconds())/1000))
	w.WriteHeader(status)
	n, _ := w.Write(raw)
	s.stats.Record(ep, service, status >= 400, in, n)
}

func readBody(r *http.Request) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r.Body, 1<<20))
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	raw, _ := readBody(r)
	var req struct {
		User string `json:"user"`
	}
	if json.Unmarshal(raw, &req) != nil || req.User == "" {
		s.reply(w, r, EPLogin, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"user": "..."}`})
		return
	}
	s.reply(w, r, EPLogin, len(raw), http.StatusOK, map[string]any{
		"token":      "tok_" + req.User + "_" + strconv.FormatUint(idSeq.Add(1), 36),
		"user":       req.User,
		"expires_in": 3600,
	})
}

func (s *Server) handleProducts(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	const per = 20
	items := make([]product, 0, per)
	for i := 0; i < per; i++ {
		id := ((page-1)*per+i)%catalogSize + 1
		items = append(items, productByID(id))
	}
	s.reply(w, r, EPProducts, 0, http.StatusOK, map[string]any{"page": page, "per_page": per, "total": catalogSize, "items": items})
}

func (s *Server) handleProduct(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		s.reply(w, r, EPProduct, 0, http.StatusNotFound, map[string]string{"error": "no such product"})
		return
	}
	s.reply(w, r, EPProduct, 0, http.StatusOK, productByID(id))
}

func authorized(r *http.Request) bool {
	return strings.HasPrefix(r.Header.Get("Authorization"), "Bearer tok_")
}

func (s *Server) handleCart(w http.ResponseWriter, r *http.Request) {
	raw, _ := readBody(r)
	if !authorized(r) {
		s.reply(w, r, EPCart, len(raw), http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
		return
	}
	var req struct {
		SKU string `json:"sku"`
		Qty int    `json:"qty"`
	}
	if json.Unmarshal(raw, &req) != nil || req.SKU == "" {
		s.reply(w, r, EPCart, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"sku": "...", "qty": N}`})
		return
	}
	if req.Qty < 1 {
		req.Qty = 1
	}
	s.reply(w, r, EPCart, len(raw), http.StatusCreated, map[string]any{
		"cart_id": nextID("cart"),
		"items":   []map[string]any{{"sku": req.SKU, "qty": req.Qty}},
	})
}

func (s *Server) handleCheckout(w http.ResponseWriter, r *http.Request) {
	raw, _ := readBody(r)
	if !authorized(r) {
		s.reply(w, r, EPCheckout, len(raw), http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
		return
	}
	var req struct {
		CartID string `json:"cart_id"`
	}
	if json.Unmarshal(raw, &req) != nil || req.CartID == "" {
		s.reply(w, r, EPCheckout, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"cart_id": "..."}`})
		return
	}
	s.reply(w, r, EPCheckout, len(raw), http.StatusOK, map[string]any{
		"order_id": nextID("ord"),
		"cart_id":  req.CartID,
		"status":   "confirmed",
	})
}

// handleChat is a WebSocket chat room of one: a message containing "join"
// is answered {"type":"joined"}, any other with {"type":"ack","echo":...},
// each after ws.message's service time.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	failed, err := s.work(r.Context(), EPWSConnect)
	if err != nil {
		return
	}
	if failed {
		st := s.beh.errorStatus(EPWSConnect)
		http.Error(w, "scripted failure", st)
		s.stats.Record(EPWSConnect, time.Since(start), true, 0, 0)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		s.stats.Record(EPWSConnect, time.Since(start), true, 0, 0)
		return
	}
	s.stats.Record(EPWSConnect, time.Since(start), false, 0, 0)
	defer c.CloseNow()
	c.SetReadLimit(1 << 20)
	ctx := r.Context()
	for {
		typ, msg, err := c.Read(ctx)
		if err != nil {
			return
		}
		start := time.Now()
		failed, err := s.work(ctx, EPWSMessage)
		if err != nil {
			return
		}
		var out []byte
		switch {
		case failed:
			out = []byte(`{"type":"error","error":"scripted failure"}`)
		case strings.Contains(string(msg), "join"):
			out, _ = json.Marshal(map[string]string{"type": "joined", "room": "lobby", "session": nextID("ws")})
		default:
			echo := string(msg)
			if typ == websocket.MessageBinary {
				echo = fmt.Sprintf("%d binary bytes", len(msg))
			}
			out, _ = json.Marshal(map[string]string{"type": "ack", "echo": echo})
		}
		service := time.Since(start)
		if err := c.Write(ctx, websocket.MessageText, out); err != nil {
			return
		}
		s.stats.Record(EPWSMessage, service, failed, len(msg), len(out))
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
