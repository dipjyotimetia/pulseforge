package importer

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

type pmCollection struct {
	Info struct {
		Name   string `json:"name"`
		Schema string `json:"schema"`
	} `json:"info"`
	Item     []pmItem  `json:"item"`
	Variable []pmKV    `json:"variable"`
	Auth     *pmAuth   `json:"auth"`
	Event    []pmEvent `json:"event"`
}

type pmItem struct {
	Name    string          `json:"name"`
	Item    []pmItem        `json:"item"`
	Request json.RawMessage `json:"request"`
	Event   []pmEvent       `json:"event"`
	Auth    *pmAuth         `json:"auth"`
}

type pmKV struct {
	Key      string `json:"key"`
	Value    any    `json:"value"`
	Disabled bool   `json:"disabled"`
	Type     string `json:"type"`
	Src      any    `json:"src"`
}

func (kv pmKV) text() string {
	switch v := kv.Value.(type) {
	case string:
		return v
	case nil:
		return ""
	default:
		raw, _ := json.Marshal(v)
		return string(raw)
	}
}

type pmAuth struct {
	Type   string `json:"type"`
	Bearer []pmKV `json:"bearer"`
	Basic  []pmKV `json:"basic"`
	APIKey []pmKV `json:"apikey"`
}

type pmEvent struct {
	Listen string `json:"listen"`
	Script struct {
		Exec any `json:"exec"`
	} `json:"script"`
}

func (e pmEvent) source() string {
	switch v := e.Script.Exec.(type) {
	case string:
		return v
	case []any:
		var lines []string
		for _, l := range v {
			if s, ok := l.(string); ok {
				lines = append(lines, s)
			}
		}
		return strings.Join(lines, "\n")
	}
	return ""
}

type pmRequest struct {
	Method string          `json:"method"`
	Header []pmKV          `json:"header"`
	URL    json.RawMessage `json:"url"`
	Auth   *pmAuth         `json:"auth"`
	Body   *struct {
		Mode       string `json:"mode"`
		Raw        string `json:"raw"`
		URLEncoded []pmKV `json:"urlencoded"`
		FormData   []pmKV `json:"formdata"`
		GraphQL    *struct {
			Query     string `json:"query"`
			Variables string `json:"variables"`
		} `json:"graphql"`
		Options struct {
			Raw struct {
				Language string `json:"language"`
			} `json:"raw"`
		} `json:"options"`
	} `json:"body"`
}

type pmURL struct {
	Raw   string `json:"raw"`
	Query []pmKV `json:"query"`
}

var (
	pmVarRef = regexp.MustCompile(`\{\{\s*([^{}]+?)\s*\}\}`)
	// pm.environment.set("token", jsonData.data.token) and the like.
	pmSetVar    = regexp.MustCompile(`pm\.(?:environment|collectionVariables|globals|variables)\.set\(\s*["']([^"']+)["']\s*,\s*(?:pm\.response\.json\(\)|[A-Za-z_$][\w$]*)((?:\.[A-Za-z_$][\w$]*|\[\d+\]|\[["'][^"']+["']\])+)\s*\)`)
	pmSetHeader = regexp.MustCompile(`pm\.(?:environment|collectionVariables|globals|variables)\.set\(\s*["']([^"']+)["']\s*,\s*pm\.response\.headers\.get\(\s*["']([^"']+)["']\s*\)\s*\)`)
	pmStatus    = regexp.MustCompile(`pm\.response\.to\.have\.status\(\s*(\d{3})\s*\)|pm\.expect\(\s*pm\.response\.code\s*\)\.to\.(?:eql|equal|be\.equal)\(\s*(\d{3})\s*\)`)
)

// Postman converts a Postman collection (schema v2.1 or v2.0) into one
// scenario that sends its requests in order, folders flattened. Collection
// variables are substituted; a variable a test script sets from a response
// (pm.environment.set("token", jsonData.token), or from a response header)
// becomes a capture, and pm.response.to.have.status(N) an expectStatus.
// Bearer, basic and API-key auth become headers. Anything else in scripts is
// listed as a note.
func Postman(text string) (string, error) {
	var c pmCollection
	if err := json.Unmarshal([]byte(text), &c); err != nil {
		return "", fmt.Errorf("postman: %w", err)
	}
	if len(c.Item) == 0 {
		return "", fmt.Errorf("postman: no items (is this a Postman collection?)")
	}
	if c.Info.Schema != "" && !strings.Contains(c.Info.Schema, "v2.") {
		return "", fmt.Errorf("postman: schema %s is not supported (want v2.0 or v2.1)", c.Info.Schema)
	}
	im := &pmImport{vars: map[string]string{}, slots: map[string]int{}, notes: map[string]bool{}}
	for _, v := range c.Variable {
		if !v.Disabled && v.Key != "" {
			im.vars[v.Key] = v.text()
		}
	}
	for _, e := range c.Event {
		if strings.TrimSpace(e.source()) != "" {
			im.notes["collection-level "+e.Listen+" script"] = true
		}
	}
	im.walk(c.Item, c.Auth, "")
	if len(im.reqs) == 0 {
		return "", fmt.Errorf("postman: no requests")
	}
	name := c.Info.Name
	if name == "" {
		name = "postman-import"
	}
	doc := Doc{Name: sanitizeName(name, "postman-import"), Scenarios: []Scenario{{Name: "collection", Requests: im.reqs}}}
	var notes []string
	for n := range im.notes {
		notes = append(notes, "not imported: "+n)
	}
	slices.Sort(notes)
	doc.Notes = append([]string{"Imported from Postman. Review the notes below."}, notes...)
	return doc.YAML(), nil
}

type pmImport struct {
	vars  map[string]string
	slots map[string]int
	notes map[string]bool
	reqs  []Request
}

func (im *pmImport) walk(items []pmItem, auth *pmAuth, folder string) {
	for _, it := range items {
		if it.Auth != nil {
			auth = it.Auth
		}
		if len(it.Item) > 0 || len(it.Request) == 0 {
			for _, e := range it.Event {
				if strings.TrimSpace(e.source()) != "" {
					im.notes[e.Listen+" script on folder "+quoteName(it.Name)] = true
				}
			}
			im.walk(it.Item, auth, it.Name)
			continue
		}
		im.request(it, auth)
	}
}

func quoteName(s string) string { return jsonString(s) }

func (im *pmImport) request(it pmItem, auth *pmAuth) {
	where := "request " + quoteName(it.Name)
	var req pmRequest
	if s := strings.TrimSpace(string(it.Request)); strings.HasPrefix(s, `"`) {
		var u string
		_ = json.Unmarshal(it.Request, &u)
		req.Method, req.URL = "GET", json.RawMessage(jsonString(u))
	} else if err := json.Unmarshal(it.Request, &req); err != nil {
		im.notes[where+": "+err.Error()] = true
		return
	}
	if req.Auth != nil {
		auth = req.Auth
	}
	r := Request{Name: it.Name, Method: strings.ToUpper(req.Method)}
	if r.Method == "" {
		r.Method = "GET"
	}
	var u pmURL
	if s := strings.TrimSpace(string(req.URL)); strings.HasPrefix(s, `"`) {
		_ = json.Unmarshal(req.URL, &u.Raw)
	} else if len(req.URL) > 0 {
		_ = json.Unmarshal(req.URL, &u)
	}
	raw := u.Raw
	if raw == "" {
		im.notes[where+" has no URL"] = true
		return
	}
	// Disabled query parameters stay in raw in some exports: drop them.
	for _, q := range u.Query {
		if q.Disabled {
			raw = strings.Replace(raw, q.Key+"="+q.text(), "", 1)
		}
	}
	raw = strings.TrimRight(strings.ReplaceAll(strings.ReplaceAll(raw, "?&", "?"), "&&", "&"), "?&")
	r.URL = im.expand(raw, where)
	if !strings.Contains(r.URL, "://") {
		r.URL = "https://" + r.URL
		im.notes[where+": URL has no scheme; https assumed"] = true
	}
	for _, h := range req.Header {
		if h.Disabled || h.Key == "" {
			continue
		}
		r.Headers = append(r.Headers, [2]string{h.Key, im.expand(h.text(), where)})
	}
	im.auth(&r, auth, where)
	if b := req.Body; b != nil {
		switch b.Mode {
		case "raw":
			r.Body = im.expand(b.Raw, where)
			if b.Options.Raw.Language == "json" && !hasHeader(r.Headers, "Content-Type") {
				r.Headers = append(r.Headers, [2]string{"Content-Type", "application/json"})
			}
		case "urlencoded":
			q := url.Values{}
			for _, kv := range b.URLEncoded {
				if !kv.Disabled {
					q.Add(im.expand(kv.Key, where), im.expand(kv.text(), where))
				}
			}
			r.Body = unescapeSlotRefs(q.Encode())
			if !hasHeader(r.Headers, "Content-Type") {
				r.Headers = append(r.Headers, [2]string{"Content-Type", "application/x-www-form-urlencoded"})
			}
		case "graphql":
			if b.GraphQL != nil {
				payload := map[string]any{"query": b.GraphQL.Query}
				if v := strings.TrimSpace(b.GraphQL.Variables); v != "" {
					payload["variables"] = json.RawMessage(v)
				}
				raw, err := json.Marshal(payload)
				if err == nil {
					r.Body = im.expand(string(raw), where)
				}
				if !hasHeader(r.Headers, "Content-Type") {
					r.Headers = append(r.Headers, [2]string{"Content-Type", "application/json"})
				}
			}
		case "formdata":
			im.notes[where+": multipart form data; add the body by hand"] = true
		case "file":
			im.notes[where+": file body; add the body by hand"] = true
		}
	}
	idx := len(im.reqs)
	im.reqs = append(im.reqs, r)
	for _, e := range it.Event {
		im.script(e, idx, where)
	}
}

func (im *pmImport) auth(r *Request, a *pmAuth, where string) {
	if a == nil || hasHeader(r.Headers, "Authorization") {
		return
	}
	get := func(kvs []pmKV, key string) string {
		for _, kv := range kvs {
			if kv.Key == key {
				return im.expand(kv.text(), where)
			}
		}
		return ""
	}
	switch a.Type {
	case "bearer":
		r.Headers = append(r.Headers, [2]string{"Authorization", "Bearer " + get(a.Bearer, "token")})
	case "basic":
		user, pass := get(a.Basic, "username"), get(a.Basic, "password")
		if strings.ContainsAny(user+pass, "\x00{") {
			im.notes[where+": basic auth uses variables; set the Authorization header by hand"] = true
			return
		}
		r.Headers = append(r.Headers, [2]string{"Authorization", "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))})
	case "apikey":
		key, value := get(a.APIKey, "key"), get(a.APIKey, "value")
		if get(a.APIKey, "in") == "query" {
			sep := "?"
			if strings.Contains(r.URL, "?") {
				sep = "&"
			}
			r.URL += sep + url.QueryEscape(key) + "=" + value
		} else if key != "" {
			r.Headers = append(r.Headers, [2]string{key, value})
		}
	case "noauth", "":
	default:
		im.notes[where+": "+a.Type+" auth"] = true
	}
}

// script maps what it can of a test script: statuses and variables set from
// the response. The rest is noted.
func (im *pmImport) script(e pmEvent, idx int, where string) {
	src := e.source()
	if strings.TrimSpace(src) == "" {
		return
	}
	if e.Listen != "test" {
		im.notes[e.Listen+" script on "+where] = true
		return
	}
	r := &im.reqs[idx]
	mapped := false
	for _, m := range pmStatus.FindAllStringSubmatch(src, -1) {
		r.ExpectStatus = append(r.ExpectStatus, m[1]+m[2])
		mapped = true
	}
	for _, m := range pmSetVar.FindAllStringSubmatch(src, -1) {
		slot := im.slot(m[1])
		r.Captures = append(r.Captures, Capture{Type: "json_pointer", Rule: "/body" + jsPathPointer(strings.NewReplacer(`["`, ".", `"]`, "", `['`, ".", `']`, "").Replace(m[2])), Slot: slot})
		mapped = true
	}
	for _, m := range pmSetHeader.FindAllStringSubmatch(src, -1) {
		r.Captures = append(r.Captures, Capture{Type: "header", Rule: m[2], Slot: im.slot(m[1])})
		mapped = true
	}
	rest := pmStatus.ReplaceAllString(pmSetVar.ReplaceAllString(pmSetHeader.ReplaceAllString(src, ""), ""), "")
	if strings.Contains(rest, "pm.") {
		what := "test script"
		if mapped {
			what = "the rest of the test script (statuses and variables were mapped)"
		}
		im.notes[what+" on "+where+": add asserts or checks by hand"] = true
	}
}

func (im *pmImport) slot(name string) int {
	if s, ok := im.slots[name]; ok {
		return s
	}
	s := len(im.slots)
	im.slots[name] = s
	return s
}

// expand substitutes {{var}}: a captured variable becomes its slot, a
// collection variable its value. Others stay as written and are noted.
func (im *pmImport) expand(s, where string) string {
	for range 8 {
		changed := false
		s = pmVarRef.ReplaceAllStringFunc(s, func(ref string) string {
			name := strings.TrimSpace(ref[2 : len(ref)-2])
			if slot, ok := im.slots[name]; ok {
				changed = true
				return SlotRef(slot)
			}
			if v, ok := im.vars[name]; ok {
				changed = true
				return v
			}
			if strings.HasPrefix(name, "$") {
				im.notes["dynamic variable {{"+name+"}} in "+where] = true
			} else {
				im.notes["variable {{"+name+"}} in "+where+" (an environment variable?): left as written"] = true
			}
			return ref
		})
		if !changed {
			break
		}
	}
	return s
}
