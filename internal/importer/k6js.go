package importer

import (
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// A small evaluator for the JavaScript a k6 script builds requests with:
// string, template and number literals, + concatenation, || and ??
// fallbacks, object and array literals, member access, consts that hold
// any of those, JSON.stringify and encodeURIComponent. Anything else
// evaluates to "unknown" and keeps its source text.

type jsKind int

const (
	jsUnknown jsKind = iota
	jsStr
	jsNum
	jsBool
	jsNull
	jsObj
	jsArr
)

type jsVal struct {
	kind jsKind
	s    string // string value, number text, or the source of an unknown
	b    bool
	keys []string
	obj  map[string]jsVal
	arr  []jsVal
}

func (v jsVal) known() bool { return v.kind != jsUnknown }

// text is the value as it ends up in a URL, header or body: strings as
// they are, unknowns as ${source}.
func (v jsVal) text() string {
	switch v.kind {
	case jsStr, jsNum:
		return v.s
	case jsBool:
		return strconv.FormatBool(v.b)
	case jsNull:
		return "null"
	case jsObj, jsArr:
		return v.json()
	default:
		return "${" + v.s + "}"
	}
}

func (v jsVal) json() string {
	switch v.kind {
	case jsStr:
		return jsonString(v.s)
	case jsNum:
		return v.s
	case jsBool:
		return strconv.FormatBool(v.b)
	case jsNull:
		return "null"
	case jsArr:
		parts := make([]string, len(v.arr))
		for i, e := range v.arr {
			parts[i] = e.json()
		}
		return "[" + strings.Join(parts, ",") + "]"
	case jsObj:
		parts := make([]string, 0, len(v.keys))
		for _, k := range v.keys {
			parts = append(parts, jsonString(k)+":"+v.obj[k].json())
		}
		return "{" + strings.Join(parts, ",") + "}"
	default:
		return jsonString("${" + v.s + "}")
	}
}

type jsParser struct {
	src     string
	pos     int
	env     map[string]jsVal
	unknown map[string]bool
	// unterminated is set when a string or template literal runs to the
	// end of the input.
	unterminated bool
}

func (p *jsParser) ws() {
	p.pos = min(p.pos, len(p.src))
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			p.pos++
		case strings.HasPrefix(p.src[p.pos:], "//"):
			for p.pos < len(p.src) && p.src[p.pos] != '\n' {
				p.pos++
			}
		case strings.HasPrefix(p.src[p.pos:], "/*"):
			end := strings.Index(p.src[p.pos+2:], "*/")
			if end < 0 {
				p.pos = len(p.src)
			} else {
				p.pos += end + 4
			}
		default:
			return
		}
	}
}

func (p *jsParser) peek(tok string) bool {
	p.ws()
	return strings.HasPrefix(p.src[p.pos:], tok)
}

func (p *jsParser) eat(tok string) bool {
	if p.peek(tok) {
		p.pos += len(tok)
		return true
	}
	return false
}

func isIdentByte(c byte, first bool) bool {
	return c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (!first && c >= '0' && c <= '9')
}

func (p *jsParser) ident() string {
	p.ws()
	start := p.pos
	for p.pos < len(p.src) && isIdentByte(p.src[p.pos], p.pos == start) {
		p.pos++
	}
	return p.src[start:p.pos]
}

// expr parses a full expression; it stops before , ) ] } ;
func (p *jsParser) expr() jsVal {
	start := p.pos
	v := p.add()
	for {
		switch {
		case p.peek("||"), p.peek("??"):
			p.pos += 2
			alt := p.add()
			if !v.known() || (v.kind == jsStr && v.s == "") {
				if alt.known() {
					v = alt
				}
			}
		case p.peek("?"):
			// A conditional: give up on the whole expression.
			p.skipExpr()
			return jsVal{kind: jsUnknown, s: strings.TrimSpace(p.src[start:p.pos])}
		default:
			return v
		}
	}
}

func (p *jsParser) add() jsVal {
	start := p.pos
	v := p.unary()
	for p.peek("+") && !p.peek("++") {
		p.pos++
		r := p.unary()
		switch {
		case v.kind == jsNum && r.kind == jsNum:
			a, _ := strconv.ParseFloat(v.s, 64)
			b, _ := strconv.ParseFloat(r.s, 64)
			v = jsVal{kind: jsNum, s: strconv.FormatFloat(a+b, 'f', -1, 64)}
		case v.known() && r.known():
			v = jsVal{kind: jsStr, s: v.text() + r.text()}
		default:
			// Keep the known parts, mark the unknown ones.
			v = jsVal{kind: jsStr, s: v.text() + r.text()}
			p.noteUnknown(strings.TrimSpace(p.src[start:p.pos]))
		}
	}
	return v
}

func (p *jsParser) noteUnknown(src string) {
	if p.unknown != nil && src != "" {
		p.unknown[src] = true
	}
}

func (p *jsParser) unary() jsVal {
	v := p.primary()
	for {
		switch {
		case p.peek("?."), p.peek("."):
			if p.peek("?.") {
				p.pos += 2
			} else {
				p.pos++
			}
			name := p.ident()
			v = member(v, name)
		case p.peek("["):
			p.pos++
			k := p.expr()
			p.eat("]")
			if k.known() {
				v = member(v, k.text())
			} else {
				v = jsVal{kind: jsUnknown, s: v.s + "[...]"}
			}
		case p.peek("("):
			// A call on something that is not a known function.
			p.skipBalanced('(', ')')
			if v.known() {
				v = jsVal{kind: jsUnknown, s: v.text() + "(...)"}
			} else {
				v = jsVal{kind: jsUnknown, s: v.s + "(...)"}
			}
		default:
			return v
		}
	}
}

func member(v jsVal, name string) jsVal {
	switch v.kind {
	case jsObj:
		if m, ok := v.obj[name]; ok {
			return m
		}
	case jsArr:
		if i, err := strconv.Atoi(name); err == nil && i >= 0 && i < len(v.arr) {
			return v.arr[i]
		}
	case jsUnknown:
		return jsVal{kind: jsUnknown, s: v.s + "." + name}
	}
	return jsVal{kind: jsUnknown, s: v.text() + "." + name}
}

func (p *jsParser) primary() jsVal {
	p.ws()
	if p.pos >= len(p.src) {
		return jsVal{}
	}
	c := p.src[p.pos]
	switch {
	case c == '\'' || c == '"':
		return jsVal{kind: jsStr, s: p.quoted(c)}
	case c == '`':
		return p.template()
	case c == '(':
		p.pos++
		v := p.expr()
		p.eat(")")
		return v
	case c == '{':
		return p.object()
	case c == '[':
		p.pos++
		var arr []jsVal
		for !p.peek("]") && p.pos < len(p.src) {
			arr = append(arr, p.expr())
			if !p.eat(",") {
				break
			}
		}
		p.eat("]")
		return jsVal{kind: jsArr, arr: arr}
	case c == '-' || (c >= '0' && c <= '9'):
		start := p.pos
		p.pos++
		for p.pos < len(p.src) && (p.src[p.pos] == '.' || p.src[p.pos] == 'e' || (p.src[p.pos] >= '0' && p.src[p.pos] <= '9')) {
			p.pos++
		}
		return jsVal{kind: jsNum, s: p.src[start:p.pos]}
	case isIdentByte(c, true):
		start := p.pos
		id := p.ident()
		switch id {
		case "true", "false":
			return jsVal{kind: jsBool, b: id == "true"}
		case "null", "undefined":
			return jsVal{kind: jsNull}
		case "JSON":
			if p.eat(".") && p.ident() == "stringify" && p.eat("(") {
				arg := p.expr()
				p.skipTo(')')
				if arg.kind == jsUnknown {
					return jsVal{kind: jsUnknown, s: "JSON.stringify(" + arg.s + ")"}
				}
				return jsVal{kind: jsStr, s: arg.json()}
			}
		case "encodeURIComponent", "encodeURI", "String":
			if p.eat("(") {
				arg := p.expr()
				p.skipTo(')')
				if arg.known() && id == "encodeURIComponent" {
					return jsVal{kind: jsStr, s: url.QueryEscape(arg.text())}
				}
				return arg
			}
		}
		if v, ok := p.env[id]; ok {
			return v
		}
		_ = start
		return jsVal{kind: jsUnknown, s: id}
	}
	// Something this evaluator does not read: skip one expression.
	start := p.pos
	p.skipExpr()
	return jsVal{kind: jsUnknown, s: strings.TrimSpace(p.src[start:p.pos])}
}

func (p *jsParser) quoted(q byte) string {
	p.pos++
	var b strings.Builder
	for p.pos < len(p.src) && p.src[p.pos] != q {
		c := p.src[p.pos]
		if c == '\\' && p.pos+1 < len(p.src) {
			p.pos++
			b.WriteString(jsEscape(p.src[p.pos]))
			p.pos++
			continue
		}
		b.WriteByte(c)
		p.pos++
	}
	p.closeLiteral()
	return b.String()
}

// closeLiteral steps past a literal's closing quote, or notes that the
// literal ran to the end of the input.
func (p *jsParser) closeLiteral() {
	if p.pos >= len(p.src) {
		p.pos = len(p.src)
		p.unterminated = true
		return
	}
	p.pos++
}

func jsEscape(c byte) string {
	switch c {
	case 'n':
		return "\n"
	case 't':
		return "\t"
	case 'r':
		return "\r"
	default:
		return string(c)
	}
}

func (p *jsParser) template() jsVal {
	p.pos++
	var b strings.Builder
	for p.pos < len(p.src) && p.src[p.pos] != '`' {
		c := p.src[p.pos]
		switch {
		case c == '\\' && p.pos+1 < len(p.src):
			p.pos++
			b.WriteString(jsEscape(p.src[p.pos]))
			p.pos++
		case strings.HasPrefix(p.src[p.pos:], "${"):
			p.pos += 2
			start := p.pos
			v := p.expr()
			p.skipTo('}')
			if !v.known() {
				p.noteUnknown(strings.TrimSpace(p.src[start:max(start, p.pos-1)]))
			}
			b.WriteString(v.text())
		default:
			b.WriteByte(c)
			p.pos++
		}
	}
	p.closeLiteral()
	return jsVal{kind: jsStr, s: b.String()}
}

func (p *jsParser) object() jsVal {
	p.pos++ // {
	v := jsVal{kind: jsObj, obj: map[string]jsVal{}}
	for !p.peek("}") && p.pos < len(p.src) {
		p.ws()
		var key string
		switch c := p.src[p.pos]; {
		case c == '\'' || c == '"':
			key = p.quoted(c)
		case c == '[':
			p.pos++
			k := p.expr()
			p.eat("]")
			key = k.text()
		case strings.HasPrefix(p.src[p.pos:], "..."):
			p.pos += 3
			spread := p.expr()
			if spread.kind == jsObj {
				for _, k := range spread.keys {
					if _, dup := v.obj[k]; !dup {
						v.keys = append(v.keys, k)
					}
					v.obj[k] = spread.obj[k]
				}
			}
			p.eat(",")
			continue
		default:
			key = p.ident()
			if key == "" {
				p.skipExpr()
				p.eat(",")
				continue
			}
		}
		var val jsVal
		if p.eat(":") {
			val = p.expr()
		} else if p.peek("(") {
			// A method: not data.
			p.skipBalanced('(', ')')
			p.ws()
			if p.peek("{") {
				p.skipBalanced('{', '}')
			}
			p.eat(",")
			continue
		} else if e, ok := p.env[key]; ok { // shorthand {token}
			val = e
		} else {
			val = jsVal{kind: jsUnknown, s: key}
		}
		if _, dup := v.obj[key]; !dup {
			v.keys = append(v.keys, key)
		}
		v.obj[key] = val
		if !p.eat(",") {
			break
		}
	}
	p.eat("}")
	return v
}

// skipExpr skips to the end of the current expression: the next , ) ] }
// or ; at depth 0.
func (p *jsParser) skipExpr() {
	depth := 0
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch c {
		case '\'', '"':
			p.quoted(c)
			continue
		case '`':
			p.template()
			continue
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth == 0 {
				return
			}
			depth--
		case ',', ';':
			if depth == 0 {
				return
			}
		}
		p.pos++
	}
}

func (p *jsParser) skipTo(close byte) {
	p.skipExpr()
	if p.pos < len(p.src) && p.src[p.pos] == close {
		p.pos++
	}
}

func (p *jsParser) skipBalanced(open, close byte) {
	p.ws()
	if p.pos >= len(p.src) || p.src[p.pos] != open {
		return
	}
	p.pos++
	p.skipExpr()
	for p.pos < len(p.src) && p.src[p.pos] != close {
		p.pos++
		p.skipExpr()
	}
	p.pos = min(p.pos+1, len(p.src))
}

// args parses a call's argument list; the parser is just past "(".
func (p *jsParser) args() []jsVal {
	var out []jsVal
	for !p.peek(")") && p.pos < len(p.src) {
		out = append(out, p.expr())
		if !p.eat(",") {
			break
		}
	}
	p.eat(")")
	return out
}

// headersOf reads params.headers as name/value pairs, sorted by name for a
// stable output.
func headersOf(params jsVal, unknown func(string)) [][2]string {
	if params.kind != jsObj {
		if params.kind == jsUnknown && params.s != "" {
			unknown("params " + params.s)
		}
		return nil
	}
	h, ok := params.obj["headers"]
	if !ok {
		return nil
	}
	if h.kind != jsObj {
		unknown("headers " + h.s)
		return nil
	}
	keys := append([]string(nil), h.keys...)
	slices.Sort(keys)
	var out [][2]string
	for _, k := range keys {
		out = append(out, [2]string{k, h.obj[k].text()})
	}
	return out
}

// bodyOf turns a request body argument into text. An object is sent form
// encoded, as k6 does.
func bodyOf(v jsVal) (string, bool) {
	switch v.kind {
	case jsNull:
		return "", false
	case jsObj:
		q := url.Values{}
		for _, k := range v.keys {
			q.Set(k, v.obj[k].text())
		}
		return q.Encode(), true
	default:
		return v.text(), false
	}
}

func (v jsVal) String() string { return fmt.Sprintf("%v:%s", v.kind, v.text()) }
