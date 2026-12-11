package importer

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type harFile struct {
	Log struct {
		Entries []harEntry `json:"entries"`
	} `json:"log"`
}

type harEntry struct {
	StartedDateTime string `json:"startedDateTime"`
	ResourceType    string `json:"_resourceType"`
	Request         struct {
		Method   string                         `json:"method"`
		URL      string                         `json:"url"`
		Headers  []struct{ Name, Value string } `json:"headers"`
		PostData *struct {
			MimeType string `json:"mimeType"`
			Text     string `json:"text"`
			Params   []struct {
				Name     string `json:"name"`
				Value    string `json:"value"`
				FileName string `json:"fileName"`
			} `json:"params"`
		} `json:"postData"`
	} `json:"request"`
	Response struct {
		Status  int                            `json:"status"`
		Headers []struct{ Name, Value string } `json:"headers"`
		Content struct {
			MimeType string `json:"mimeType"`
			Text     string `json:"text"`
			Encoding string `json:"encoding"`
		} `json:"content"`
	} `json:"response"`
	WebSocketMessages []json.RawMessage `json:"_webSocketMessages"`
}

// HAROptions tunes HAR import.
type HAROptions struct {
	// IncludeAssets keeps images, stylesheets, fonts, media and scripts.
	// By default only document, XHR/fetch and other API calls are kept.
	IncludeAssets bool
	// KeepPauses inserts the recorded gap between requests as a pause step,
	// capped at 10s.
	KeepPauses bool
}

// headers a HAR records that the HTTP client sets itself, or that would pin
// one browser session.
var harSkipHeaders = map[string]bool{
	"host": true, "content-length": true, "connection": true, "accept-encoding": true,
	"cookie": true, "keep-alive": true, "transfer-encoding": true, "upgrade": true,
	"te": true, "trailer": true, "proxy-connection": true,
}

var assetTypes = map[string]bool{"image": true, "stylesheet": true, "font": true, "media": true, "script": true, "manifest": true, "ping": true}

// HAR converts a browser HAR capture into one scenario that replays its
// requests in order, with method, headers and body.
func HAR(text string, opts HAROptions) (string, error) {
	var f harFile
	if err := json.Unmarshal([]byte(text), &f); err != nil {
		return "", fmt.Errorf("har: %w", err)
	}
	sc := Scenario{Name: "har"}
	doc := Doc{Name: "har-import"}
	skipped, preflights, multipart := 0, 0, 0
	var websockets []string
	var prev time.Time
	// kept[i] is the entry behind sc.Requests[i], for correlation.
	var kept []harEntry
	for _, e := range f.Log.Entries {
		u := e.Request.URL
		if isWebSocket(e) {
			websockets = append(websockets, u)
			continue
		}
		if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			skipped++
			continue
		}
		if !opts.IncludeAssets && isAsset(e) {
			skipped++
			continue
		}
		if strings.EqualFold(e.Request.Method, "OPTIONS") {
			// CORS preflights: the browser sends them on its own, and a
			// load generator is not subject to CORS.
			preflights++
			continue
		}
		r := Request{Method: strings.ToUpper(e.Request.Method), URL: u}
		for _, h := range e.Request.Headers {
			name := strings.TrimSpace(h.Name)
			if name == "" || strings.HasPrefix(name, ":") || harSkipHeaders[strings.ToLower(name)] {
				continue
			}
			r.Headers = append(r.Headers, [2]string{name, h.Value})
		}
		if pd := e.Request.PostData; pd != nil {
			r.Body = pd.Text
			if r.Body == "" && len(pd.Params) > 0 {
				// Some recorders keep a form only as params.
				if strings.HasPrefix(strings.ToLower(pd.MimeType), "multipart/") {
					multipart++
				} else {
					q := url.Values{}
					for _, p := range pd.Params {
						q.Add(p.Name, p.Value)
					}
					r.Body = q.Encode()
					if !hasHeader(r.Headers, "Content-Type") {
						r.Headers = append(r.Headers, [2]string{"Content-Type", "application/x-www-form-urlencoded"})
					}
				}
			}
		}
		if at, err := time.Parse(time.RFC3339Nano, e.StartedDateTime); err == nil {
			if opts.KeepPauses && !prev.IsZero() && len(sc.Requests) > 0 {
				gap := at.Sub(prev).Round(time.Millisecond)
				if gap > 10*time.Second {
					gap = 10 * time.Second
				}
				if gap > 0 {
					sc.Requests[len(sc.Requests)-1].After = gap
				}
			}
			prev = at
		}
		recordedStatus(&r, e.Response.Status)
		sc.Requests = append(sc.Requests, r)
		kept = append(kept, e)
	}
	if len(sc.Requests) == 0 {
		return "", fmt.Errorf("har: no HTTP requests to import")
	}
	if skipped > 0 {
		doc.Notes = append(doc.Notes, fmt.Sprintf("Imported from HAR: %d requests kept, %d skipped (static assets or non-HTTP). Pass --include-assets to keep assets.", len(sc.Requests), skipped))
	}
	if preflights > 0 {
		doc.Notes = append(doc.Notes, fmt.Sprintf("Skipped %d OPTIONS (CORS preflight) requests.", preflights))
	}
	if multipart > 0 {
		doc.Notes = append(doc.Notes, fmt.Sprintf("%d multipart form bodies were recorded only as params and are not imported; add their bodies by hand.", multipart))
	}
	if len(websockets) > 0 {
		doc.Notes = append(doc.Notes, fmt.Sprintf("%d WebSocket connections were recorded and not replayed (%s): add op: websocket steps for them.", len(websockets), strings.Join(firstN(websockets, 3), ", ")))
	}
	doc.Notes = append(doc.Notes, correlate(sc.Requests, kept)...)
	doc.Notes = append(doc.Notes, "Review recorded headers: auth tokens and session ids are copied as-is unless a recorded response issued them.")
	doc.Scenarios = []Scenario{sc}
	return doc.YAML(), nil
}

func isAsset(e harEntry) bool {
	if t := strings.ToLower(e.ResourceType); t != "" {
		return assetTypes[t]
	}
	mt := strings.ToLower(e.Response.Content.MimeType)
	for _, p := range []string{"image/", "font/", "text/css", "audio/", "video/", "application/javascript", "text/javascript"} {
		if strings.HasPrefix(mt, p) {
			return true
		}
	}
	return false
}

func hasHeader(h [][2]string, name string) bool {
	for _, kv := range h {
		if strings.EqualFold(kv[0], name) {
			return true
		}
	}
	return false
}

func isWebSocket(e harEntry) bool {
	u := strings.ToLower(e.Request.URL)
	if strings.HasPrefix(u, "ws://") || strings.HasPrefix(u, "wss://") || strings.EqualFold(e.ResourceType, "websocket") ||
		len(e.WebSocketMessages) > 0 || e.Response.Status == 101 {
		return true
	}
	for _, h := range e.Request.Headers {
		if strings.EqualFold(h.Name, "Upgrade") && strings.EqualFold(h.Value, "websocket") {
			return true
		}
	}
	return false
}

func firstN(s []string, n int) []string {
	if len(s) > n {
		return append(s[:n:n], "...")
	}
	return s
}

// recordedStatus turns the recorded response status into expectStatus: a
// success class for 2xx, the exact code for errors the capture expected.
// Redirects are left alone (the client follows them), and 304 also allows
// the 200 a fresh cache gets.
func recordedStatus(r *Request, status int) {
	switch {
	case status >= 200 && status < 300:
		r.ExpectStatus = []string{"2xx"}
	case status == 304:
		r.ExpectStatus = []string{"2xx", "304"}
	case status >= 400 && status < 600:
		r.ExpectStatus = []string{strconv.Itoa(status)}
		r.Comments = append(r.Comments, fmt.Sprintf("recorded status %d: kept as expected; drop expectStatus if it was a failure", status))
	case status >= 300 && status < 400:
		r.Comments = append(r.Comments, fmt.Sprintf("recorded redirect %d: the client follows redirects", status))
	}
}

// tokenHeader reports whether a request header carries a token that a
// server issued: a bearer token or a CSRF/XSRF header.
func tokenHeader(name, value string) (string, string, bool) {
	n := strings.ToLower(name)
	if n == "authorization" {
		if tok, ok := strings.CutPrefix(value, "Bearer "); ok && len(tok) >= 8 {
			return "bearer token", strings.TrimSpace(tok), true
		}
		return "", "", false
	}
	if (strings.Contains(n, "csrf") || strings.Contains(n, "xsrf")) && len(value) >= 8 {
		return "CSRF token (" + name + ")", value, true
	}
	return "", "", false
}

// correlate finds recorded tokens (bearer, CSRF) that a request sends and
// that an earlier recorded response issued: it captures the token from that
// response into a slot and sends the slot instead. Tokens no response
// issued are listed as hints.
func correlate(reqs []Request, entries []harEntry) []string {
	var notes []string
	slots := map[string]int{}
	hinted := map[string]bool{}
	for i := range reqs {
		for hi, h := range reqs[i].Headers {
			what, tok, ok := tokenHeader(h[0], h[1])
			if !ok {
				continue
			}
			slot, have := slots[tok]
			if !have {
				capt, from, found := findIssuer(tok, entries[:i])
				if !found {
					if !hinted[tok] {
						hinted[tok] = true
						notes = append(notes, fmt.Sprintf("Correlation hint: step %d sends a recorded %s that no recorded response issued; move it to a secret (secrets: [secret://env/NAME], then {{secret.NAME}}) or capture it from the login step.", i+1, what))
					}
					continue
				}
				slot = len(slots)
				slots[tok] = slot
				capt.Slot = slot
				reqs[from].Captures = append(reqs[from].Captures, capt)
				notes = append(notes, fmt.Sprintf("Correlated: the %s that step %d sends is captured from step %d (%s %s) into slot %d.", what, i+1, from+1, capt.Type, capt.Rule, slot))
			}
			reqs[i].Headers[hi][1] = strings.ReplaceAll(h[1], tok, SlotRef(slot))
		}
		// The same token in a later URL or body.
		for tok, slot := range slots {
			reqs[i].URL = strings.ReplaceAll(reqs[i].URL, tok, SlotRef(slot))
			reqs[i].Body = strings.ReplaceAll(reqs[i].Body, tok, SlotRef(slot))
		}
	}
	return notes
}

// findIssuer looks for tok in the recorded responses, latest first: a JSON
// body field, a response header, or text in the body.
func findIssuer(tok string, entries []harEntry) (Capture, int, bool) {
	for j := len(entries) - 1; j >= 0; j-- {
		resp := entries[j].Response
		for _, h := range resp.Headers {
			if h.Value == tok && !strings.EqualFold(h.Name, "set-cookie") {
				return Capture{Type: "header", Rule: h.Name}, j, true
			}
		}
		body := resp.Content.Text
		if strings.EqualFold(resp.Content.Encoding, "base64") || !strings.Contains(body, tok) {
			continue
		}
		var doc any
		if json.Unmarshal([]byte(body), &doc) == nil {
			if ptr, ok := jsonFind(doc, tok, ""); ok {
				return Capture{Type: "json_pointer", Rule: "/body" + ptr}, j, true
			}
		}
		at := strings.Index(body, tok)
		lead := body[max(0, at-24):at]
		if k := strings.LastIndexAny(lead, "\n\r"); k >= 0 {
			lead = lead[k+1:]
		}
		if strings.TrimSpace(lead) == "" {
			continue
		}
		return Capture{Type: "regex", Rule: regexp.QuoteMeta(lead) + `([^"'<>\s&]+)`}, j, true
	}
	return Capture{}, 0, false
}

// jsonFind returns the JSON pointer of the first string equal to tok.
func jsonFind(v any, tok, at string) (string, bool) {
	switch x := v.(type) {
	case string:
		return at, x == tok
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			esc := strings.ReplaceAll(strings.ReplaceAll(k, "~", "~0"), "/", "~1")
			if p, ok := jsonFind(x[k], tok, at+"/"+esc); ok {
				return p, true
			}
		}
	case []any:
		for i, e := range x {
			if p, ok := jsonFind(e, tok, at+"/"+strconv.Itoa(i)); ok {
				return p, true
			}
		}
	}
	return "", false
}
