package interp

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// render writes template id into the capture arena. A template index past
// the table yields an empty payload. Crossing the capture limit fails.
func (s *Session) render(id uint32) bool {
	s.capture = s.capture[:0]
	plan := s.plan
	if plan == nil || int(id) >= len(plan.Templates) {
		return true
	}
	tmpl := plan.Templates[id]
	if tmpl == nil {
		return true
	}
	limit := s.limit
	for _, seg := range tmpl.Segments {
		if seg == nil || seg.Part == nil {
			continue
		}
		switch part := seg.Part.(type) {
		case *planv0.TemplateSegment_Literal:
			if !s.appendCapture(part.Literal, limit) {
				return false
			}
		case *planv0.TemplateSegment_Slot:
			if int(part.Slot) >= len(s.slots) {
				return false
			}
			v := s.slots[part.Slot]
			if seg.GetJsonEscape() {
				v = jsonEscape(v)
			}
			if !s.appendCaptureStr(v, limit) {
				return false
			}
		case *planv0.TemplateSegment_Secret:
			v, ok := s.secrets[part.Secret]
			if !ok {
				return false
			}
			if seg.GetJsonEscape() {
				v = jsonEscape(v)
			}
			if !s.appendCaptureStr(v, limit) {
				return false
			}
		}
	}
	return true
}

// SecretRefs lists the secret:// URIs the plan's templates reference, in
// first-use order, for the engine to resolve before the run.
func SecretRefs(plan *planv0.Plan) []string {
	var out []string
	seen := map[string]bool{}
	for _, t := range plan.GetTemplates() {
		for _, seg := range t.GetSegments() {
			if uri := seg.GetSecret(); uri != "" && !seen[uri] {
				seen[uri] = true
				out = append(out, uri)
			}
		}
	}
	return out
}

func (s *Session) appendCapture(b []byte, limit int) bool {
	if len(s.capture)+len(b) > limit {
		return false
	}
	s.capture = append(s.capture, b...)
	return true
}

func (s *Session) appendCaptureStr(v string, limit int) bool {
	if len(s.capture)+len(v) > limit {
		return false
	}
	s.capture = append(s.capture, v...)
	return true
}

func (s *Session) captureRules(ids []uint32) []*adapterv0.CaptureRule {
	if len(ids) == 0 || s.plan == nil {
		return nil
	}
	out := make([]*adapterv0.CaptureRule, 0, len(ids))
	for _, id := range ids {
		if int(id) >= len(s.plan.Captures) {
			continue
		}
		c := s.plan.Captures[id]
		if c == nil {
			continue
		}
		rule := &adapterv0.CaptureRule{RuleType: c.RuleType, Rule: c.Rule}
		if c.RuleType == "json_pointer" || c.RuleType == "jsonpointer" {
			rule.JsonPointer = c.Rule
		}
		out = append(out, rule)
	}
	return out
}

// applyCapture reads one plan capture from the last outcome payload.
func applyCapture(c *planv0.Capture, raw []byte) (string, bool) {
	if c == nil {
		return "", false
	}
	switch c.RuleType {
	case "json_pointer", "jsonpointer":
		return capturePointer(raw, c.Rule)
	case "header":
		return headerValue(raw, c.Rule)
	case "body":
		return bodyValue(raw)
	case "regex":
		return regexValue(raw, c.Rule)
	default:
		return "", false
	}
}

// capturePointer resolves a JSON pointer against an outcome. Adapters wrap
// responses in an envelope ({"status", "headers", "body"}) whose body is a
// string, so "/status" and "/headers/X" address the envelope, "/body/a/b"
// addresses field a.b of a JSON body, and any other pointer that the
// envelope does not hold is tried against the JSON body: "/token" finds the
// token in {"token": "..."}.
func capturePointer(raw []byte, pointer string) (string, bool) {
	if v, ok := jsonPointer(raw, pointer); ok {
		return v, true
	}
	body, ok := bodyValue(raw)
	if !ok {
		return "", false
	}
	if rest, under := strings.CutPrefix(pointer, "/body"); under && (rest == "" || rest[0] == '/') {
		if rest == "" {
			return body, true
		}
		pointer = rest
	}
	return jsonPointer([]byte(body), pointer)
}

// maxRegexCache bounds the compiled capture patterns kept per process.
const maxRegexCache = 1024

var regexCache sync.Map // string -> *regexp.Regexp

// regexValue matches a regular expression against the response body and
// returns its first capture group, or the whole match without one.
func regexValue(raw []byte, rule string) (string, bool) {
	var re *regexp.Regexp
	if v, ok := regexCache.Load(rule); ok {
		re = v.(*regexp.Regexp)
	} else {
		r, err := regexp.Compile(rule)
		if err != nil {
			return "", false
		}
		re = r
		if regexCount.Add(1) <= maxRegexCache {
			regexCache.Store(rule, r)
		}
	}
	body, ok := bodyValue(raw)
	if !ok {
		return "", false
	}
	m := re.FindStringSubmatch(body)
	if m == nil {
		return "", false
	}
	if len(m) > 1 {
		return m[1], true
	}
	return m[0], true
}

var regexCount atomic.Int64

func jsonPointer(doc []byte, pointer string) (string, bool) {
	cur, ok := decodeJSONNumbers(doc)
	if !ok {
		return "", false
	}
	if pointer == "" {
		return stringify(cur)
	}
	if pointer[0] != '/' {
		return "", false
	}
	i := 1
	for {
		j := i
		for j < len(pointer) && pointer[j] != '/' {
			j++
		}
		tok := unescapeToken(pointer[i:j])
		next, ok := stepJSON(cur, tok)
		if !ok {
			return "", false
		}
		cur = next
		if j >= len(pointer) {
			break
		}
		i = j + 1
	}
	return stringify(cur)
}

// decodeJSONNumbers decodes one JSON document, keeping numbers as
// json.Number so that integers past 2^53 keep their exact digits both when
// captured directly and when an enclosing object or array is re-marshalled.
// Like json.Unmarshal it rejects trailing data after the document.
func decodeJSONNumbers(doc []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return v, true
}

func stepJSON(cur any, tok string) (any, bool) {
	switch node := cur.(type) {
	case map[string]any:
		v, ok := node[tok]
		return v, ok
	case []any:
		if len(tok) > 1 && tok[0] == '0' {
			return nil, false
		}
		idx, err := strconv.Atoi(tok)
		if err != nil || idx < 0 || idx >= len(node) {
			return nil, false
		}
		return node[idx], true
	default:
		return nil, false
	}
}

func unescapeToken(tok string) string {
	tilde := false
	for i := 0; i < len(tok); i++ {
		if tok[i] == '~' {
			tilde = true
			break
		}
	}
	if !tilde {
		return tok
	}
	buf := make([]byte, 0, len(tok))
	for i := 0; i < len(tok); i++ {
		if tok[i] == '~' && i+1 < len(tok) {
			switch tok[i+1] {
			case '1':
				buf = append(buf, '/')
				i++
				continue
			case '0':
				buf = append(buf, '~')
				i++
				continue
			}
		}
		buf = append(buf, tok[i])
	}
	return string(buf)
}

type headerEnvelope struct {
	Headers map[string]any  `json:"headers"`
	Body    json.RawMessage `json:"body"`
	Status  json.RawMessage `json:"status"`
}

func headerValue(raw []byte, name string) (string, bool) {
	var env headerEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", false
	}
	for k, v := range env.Headers {
		if asciiFold(k, name) {
			return stringify(v)
		}
	}
	return "", false
}

func bodyValue(raw []byte) (string, bool) {
	var env headerEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return string(raw), true
	}
	if len(env.Body) == 0 {
		return string(raw), true
	}
	if env.Body[0] == '"' {
		var s string
		if err := json.Unmarshal(env.Body, &s); err != nil {
			return "", false
		}
		return s, true
	}
	return string(env.Body), true
}

func stringify(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", true
	case string:
		return x, true
	case bool:
		if x {
			return "true", true
		}
		return "false", true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case json.Number:
		return x.String(), true
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return "", false
		}
		return string(b), true
	}
}

func asciiFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca := a[i]
		cb := b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// jsonEscape returns v escaped for the inside of a JSON string.
func jsonEscape(v string) string {
	if !needsJSONEscape(v) {
		return v
	}
	raw, _ := json.Marshal(v)
	return string(raw[1 : len(raw)-1])
}

func needsJSONEscape(v string) bool {
	for i := 0; i < len(v); i++ {
		c := v[i]
		if c < 0x20 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' || c >= 0x80 {
			return true
		}
	}
	return false
}
