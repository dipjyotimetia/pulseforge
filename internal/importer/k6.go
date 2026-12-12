package importer

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var (
	k6CallOrDecl = regexp.MustCompile(`\bhttp\.(get|post|put|patch|del|head|options|request)\s*\(|\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*`)
	// res.json('a.b') or res.json().a.b, as the right-hand side of a const.
	k6JSONCall   = regexp.MustCompile(`^([A-Za-z_$][\w$]*)\.json\(\s*(?:['"]([^'"]*)['"])?\s*\)((?:\.[A-Za-z_$][\w$]*|\[\d+\])*)`)
	k6HeaderCall = regexp.MustCompile(`^([A-Za-z_$][\w$]*)\.headers\[\s*['"]([^'"]+)['"]\s*\]`)
)

// K6 converts a k6 script: each http.get/post/put/patch/del/head/request
// call becomes a step with its method, URL, headers (from the params
// object) and body. URLs may be template literals or concatenations of
// consts (const BASE = __ENV.BASE || 'https://...'); JSON.stringify bodies
// are rendered. A const read from a response (res.json('token'),
// res.json().data.id, res.headers['X-Token']) becomes a capture, and its
// later uses slot references. Options "vus", "duration" and "stages"
// become closed-loop users and the hard end.
func K6(text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("k6: empty input")
	}
	p := &jsParser{src: text, env: map[string]jsVal{}, unknown: map[string]bool{}}
	var reqs []Request
	resVar := map[string]int{} // const res = http.get(...) -> request index
	slots := 0
	notes := map[string]bool{}
	pos := 0
	for {
		loc := k6CallOrDecl.FindStringSubmatchIndex(text[pos:])
		if loc == nil {
			break
		}
		start, end := pos+loc[0], pos+loc[1]
		if inStringOrComment(text, start) {
			pos = end
			continue
		}
		if loc[2] >= 0 { // http call
			method := text[pos+loc[2] : pos+loc[3]]
			p.pos = end
			args := p.args()
			if r, ok := k6Request(method, args, notes); ok {
				reqs = append(reqs, r)
			}
			pos = p.pos
			continue
		}
		name := text[pos+loc[4] : pos+loc[5]]
		rhs := text[end:]
		if strings.HasPrefix(rhs, "http.") {
			resVar[name] = len(reqs) // the call that follows is reqs[len(reqs)]
			pos = end
			continue
		}
		if m := k6JSONCall.FindStringSubmatch(rhs); m != nil {
			if idx, ok := resVar[m[1]]; ok && idx < len(reqs) {
				ptr := gjsonPointer(m[2]) + jsPathPointer(m[3])
				if ptr == "" {
					ptr = "/"
				}
				reqs[idx].Captures = append(reqs[idx].Captures, Capture{Type: "json_pointer", Rule: ptr, Slot: slots})
				p.env[name] = jsVal{kind: jsStr, s: SlotRef(slots)}
				slots++
				pos = end + len(m[0])
				continue
			}
		}
		if m := k6HeaderCall.FindStringSubmatch(rhs); m != nil {
			if idx, ok := resVar[m[1]]; ok && idx < len(reqs) {
				reqs[idx].Captures = append(reqs[idx].Captures, Capture{Type: "header", Rule: m[2], Slot: slots})
				p.env[name] = jsVal{kind: jsStr, s: SlotRef(slots)}
				slots++
				pos = end + len(m[0])
				continue
			}
		}
		p.pos = end
		v := p.expr()
		if v.known() {
			p.env[name] = v
		}
		pos = max(p.pos, end)
	}
	if p.unterminated {
		return "", fmt.Errorf("k6: unterminated string or template literal")
	}
	if len(reqs) == 0 {
		return "", fmt.Errorf("k6: no requests")
	}
	workload, hard := k6Options(text)
	sc := Scenario{Name: "imported", Workload: workload, Requests: reqs}
	doc := Doc{Name: "imported", HardEnd: hard, Scenarios: []Scenario{sc}}
	doc.Notes = append(doc.Notes, k6Notes(text)...)
	var unknown []string
	for u := range p.unknown {
		unknown = append(unknown, u)
	}
	for n := range notes {
		unknown = append(unknown, n)
	}
	slices.Sort(unknown)
	for _, u := range unknown {
		doc.Notes = append(doc.Notes, "not resolved, left as ${...}: "+u)
	}
	return doc.YAML(), nil
}

func k6Request(method string, args []jsVal, notes map[string]bool) (Request, bool) {
	unknown := func(s string) { notes[s] = true }
	at := func(i int) jsVal {
		if i < len(args) {
			return args[i]
		}
		return jsVal{kind: jsNull}
	}
	var r Request
	body := jsVal{kind: jsNull}
	var params jsVal
	switch method {
	case "request":
		m := at(0)
		if m.kind != jsStr {
			unknown("http.request method " + m.s)
			return Request{}, false
		}
		r.Method = strings.ToUpper(m.s)
		r.URL = at(1).text()
		body, params = at(2), at(3)
	case "get", "head", "options":
		r.Method = strings.ToUpper(method)
		r.URL = at(0).text()
		params = at(1)
	default:
		r.Method = strings.ToUpper(method)
		if method == "del" {
			r.Method = "DELETE"
		}
		r.URL = at(0).text()
		body, params = at(1), at(2)
	}
	if strings.TrimSpace(r.URL) == "" {
		return Request{}, false
	}
	if !at(0).known() && method != "request" {
		unknown("url " + at(0).s)
	}
	r.Headers = headersOf(params, unknown)
	if text, form := bodyOf(body); text != "" {
		r.Body = text
		if form && !hasHeader(r.Headers, "Content-Type") {
			r.Headers = append(r.Headers, [2]string{"Content-Type", "application/x-www-form-urlencoded"})
		}
		if !body.known() {
			unknown("body " + body.s)
		}
	}
	if params.kind == jsObj {
		if tags, ok := params.obj["tags"]; ok && tags.kind == jsObj {
			if n, ok := tags.obj["name"]; ok && n.kind == jsStr {
				r.Name = n.s
			}
		}
	}
	return r, true
}

// gjsonPointer turns k6's res.json("a.b.0") path into a JSON pointer.
func gjsonPointer(path string) string {
	if path == "" {
		return ""
	}
	var b strings.Builder
	for seg := range strings.SplitSeq(path, ".") {
		b.WriteString("/" + strings.ReplaceAll(strings.ReplaceAll(seg, "~", "~0"), "/", "~1"))
	}
	return b.String()
}

// jsPathPointer turns ".a.b[0]" into "/a/b/0".
func jsPathPointer(path string) string {
	path = strings.NewReplacer("[", ".", "]", "").Replace(path)
	return gjsonPointer(strings.TrimPrefix(path, "."))
}

// inStringOrComment reports whether offset i of src is inside a string,
// template or comment, scanning from the start.
func inStringOrComment(src string, i int) bool {
	for k := 0; k < i && k < len(src); k++ {
		switch c := src[k]; {
		case c == '\'' || c == '"' || c == '`':
			for k++; k < len(src) && src[k] != c; k++ {
				if src[k] == '\\' {
					k++
				}
				if k >= i && c != '`' {
					return true
				}
			}
			if k >= i {
				return true
			}
		case strings.HasPrefix(src[k:], "//"):
			for k < len(src) && src[k] != '\n' {
				if k >= i {
					return true
				}
				k++
			}
		case strings.HasPrefix(src[k:], "/*"):
			end := strings.Index(src[k+2:], "*/")
			if end < 0 || k+2+end+2 > i {
				return true
			}
			k += end + 3
		}
	}
	return false
}
