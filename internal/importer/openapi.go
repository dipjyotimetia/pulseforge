package importer

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/goccy/go-yaml"
)

// oaNode is a decoded OpenAPI value with mapping order kept.
type oaNode = any

func oaGet(n oaNode, key string) oaNode {
	if m, ok := n.(yaml.MapSlice); ok {
		for _, it := range m {
			if k, _ := it.Key.(string); k == key {
				return it.Value
			}
		}
	}
	return nil
}

func oaStr(n oaNode) string {
	switch v := n.(type) {
	case string:
		return v
	case nil:
		return ""
	case bool:
		return strconv.FormatBool(v)
	case uint64, int64, int, float64, uint, int32, uint32, float32:
		return fmt.Sprint(v)
	default:
		return ""
	}
}

func oaKeys(n oaNode) []string {
	m, _ := n.(yaml.MapSlice)
	out := make([]string, 0, len(m))
	for _, it := range m {
		if k, ok := it.Key.(string); ok {
			out = append(out, k)
		} else {
			out = append(out, fmt.Sprint(it.Key))
		}
	}
	return out
}

// toJSON renders a decoded YAML value as JSON, keys in document order.
func toJSON(n oaNode) string {
	switch v := n.(type) {
	case yaml.MapSlice:
		parts := make([]string, 0, len(v))
		for _, it := range v {
			parts = append(parts, jsonString(fmt.Sprint(it.Key))+":"+toJSON(it.Value))
		}
		return "{" + strings.Join(parts, ",") + "}"
	case []any:
		parts := make([]string, len(v))
		for i, e := range v {
			parts[i] = toJSON(e)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case string:
		return jsonString(v)
	case nil:
		return "null"
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return "null"
		}
		return string(raw)
	}
}

type oaImport struct {
	root  oaNode
	notes map[string]bool
}

// resolve follows a local $ref ("#/components/schemas/X").
func (o *oaImport) resolve(n oaNode) oaNode {
	for range 16 {
		ref := oaStr(oaGet(n, "$ref"))
		if ref == "" {
			return n
		}
		path, ok := strings.CutPrefix(ref, "#/")
		if !ok {
			o.notes["external $ref "+ref] = true
			return nil
		}
		cur := o.root
		for seg := range strings.SplitSeq(path, "/") {
			seg = strings.ReplaceAll(strings.ReplaceAll(seg, "~1", "/"), "~0", "~")
			cur = oaGet(cur, seg)
		}
		n = cur
	}
	return n
}

var oaMethods = []string{"get", "post", "put", "patch", "delete", "head", "options"}

var oaPathParam = regexp.MustCompile(`\{([^{}]+)\}`)

// OpenAPI converts an OpenAPI 3 document (YAML or JSON) into one scenario
// with a step per operation, in document order: the first server's URL
// (with its variables' defaults), path and required query and header
// parameters filled from their examples or defaults, a JSON or form body
// from the request body's example (or one built from its schema), and the
// first 2xx response as expectStatus. Security requirements and anything
// without an example are listed as notes.
func OpenAPI(text string) (string, error) {
	var root yaml.MapSlice
	if err := yaml.UnmarshalWithOptions([]byte(text), &root, yaml.UseOrderedMap()); err != nil {
		return "", fmt.Errorf("openapi: %w", err)
	}
	if v := oaStr(oaGet(root, "openapi")); !strings.HasPrefix(v, "3.") {
		if oaGet(root, "swagger") != nil {
			return "", fmt.Errorf("openapi: Swagger 2.0 is not supported; convert it to OpenAPI 3 first")
		}
		return "", fmt.Errorf("openapi: not an OpenAPI 3 document (openapi: %q)", v)
	}
	o := &oaImport{root: root, notes: map[string]bool{}}
	base := o.server()
	var reqs []Request
	globalSec := oaGet(root, "security")
	paths := oaGet(root, "paths")
	for _, p := range oaKeys(paths) {
		item := o.resolve(oaGet(paths, p))
		shared, _ := oaGet(item, "parameters").([]any)
		for _, m := range oaMethods {
			op := oaGet(item, m)
			if op == nil {
				continue
			}
			reqs = append(reqs, o.operation(base, p, m, op, shared, globalSec))
		}
	}
	if len(reqs) == 0 {
		return "", fmt.Errorf("openapi: no operations under paths")
	}
	title := oaStr(oaGet(oaGet(root, "info"), "title"))
	doc := Doc{Name: sanitizeName(title, "openapi-import"), Scenarios: []Scenario{{Name: "api", Requests: reqs}}}
	var notes []string
	for n := range o.notes {
		notes = append(notes, "not imported: "+n)
	}
	slices.Sort(notes)
	doc.Notes = append([]string{"Imported from OpenAPI: one step per operation. Order the steps into a journey and set the workload."}, notes...)
	return doc.YAML(), nil
}

func (o *oaImport) server() string {
	servers, _ := oaGet(o.root, "servers").([]any)
	if len(servers) == 0 {
		o.notes["no servers: requests go to https://api.example.test; set the real host"] = true
		return "https://api.example.test"
	}
	s := servers[0]
	u := oaStr(oaGet(s, "url"))
	vars := oaGet(s, "variables")
	u = oaPathParam.ReplaceAllStringFunc(u, func(ref string) string {
		name := ref[1 : len(ref)-1]
		if d := oaStr(oaGet(oaGet(vars, name), "default")); d != "" {
			return d
		}
		o.notes["server variable "+name+" has no default"] = true
		return ref
	})
	if !strings.Contains(u, "://") {
		o.notes["server URL "+strconv.Quote(u)+" is relative: requests go to https://api.example.test"+u+"; set the real host"] = true
		u = "https://api.example.test" + u
	}
	if len(servers) > 1 {
		o.notes[fmt.Sprintf("%d servers listed: the first (%s) is used", len(servers), u)] = true
	}
	return strings.TrimRight(u, "/")
}

func (o *oaImport) operation(base, path, method string, op oaNode, shared []any, globalSec oaNode) Request {
	id := oaStr(oaGet(op, "operationId"))
	name := id
	if name == "" {
		name = method + "_" + path
	}
	where := "operation " + strings.ToUpper(method) + " " + path
	r := Request{Name: name, Method: strings.ToUpper(method)}
	if b, _ := oaGet(op, "deprecated").(bool); b {
		r.Comments = append(r.Comments, "deprecated operation")
	}
	params := map[string]oaNode{}
	var order []string
	for _, list := range [][]any{shared, asList(oaGet(op, "parameters"))} {
		for _, raw := range list {
			p := o.resolve(raw)
			key := oaStr(oaGet(p, "in")) + ":" + oaStr(oaGet(p, "name"))
			if _, seen := params[key]; !seen {
				order = append(order, key)
			}
			params[key] = p // the operation's own wins
		}
	}
	filled := path
	q := url.Values{}
	for _, key := range order {
		p := params[key]
		in, pname := oaStr(oaGet(p, "in")), oaStr(oaGet(p, "name"))
		required, _ := oaGet(p, "required").(bool)
		if in != "path" && !required {
			continue
		}
		val, ok := o.example(p)
		if !ok {
			o.notes[where+": "+in+" parameter "+pname+" has no example; used "+strconv.Quote(val)] = true
		}
		switch in {
		case "path":
			filled = strings.ReplaceAll(filled, "{"+pname+"}", url.PathEscape(val))
		case "query":
			q.Add(pname, val)
		case "header":
			r.Headers = append(r.Headers, [2]string{pname, val})
		case "cookie":
			o.notes[where+": cookie parameter "+pname] = true
		}
	}
	r.URL = base + filled
	if enc := q.Encode(); enc != "" {
		r.URL += "?" + enc
	}
	o.body(&r, o.resolve(oaGet(op, "requestBody")), where)
	r.ExpectStatus = o.success(oaGet(op, "responses"))
	sec := oaGet(op, "security")
	if sec == nil {
		sec = globalSec
	}
	if list := asList(sec); len(list) > 0 {
		var schemes []string
		for _, req := range list {
			schemes = append(schemes, oaKeys(req)...)
		}
		if len(schemes) > 0 {
			r.Comments = append(r.Comments, "needs auth ("+strings.Join(schemes, ", ")+"): add the header from a secret, e.g. Authorization: \"Bearer {{secret.API_TOKEN}}\"")
			o.notes["operations need auth ("+strings.Join(schemes, ", ")+"); see the comments on the steps"] = true
		}
	}
	return r
}

func asList(n oaNode) []any {
	l, _ := n.([]any)
	return l
}

// example picks a parameter's value: its example, the first of its
// examples, its schema's example, default or first enum value, or a
// placeholder for its type (ok false).
func (o *oaImport) example(p oaNode) (string, bool) {
	if v := oaGet(p, "example"); v != nil {
		return oaStr(v), true
	}
	for _, k := range oaKeys(oaGet(p, "examples")) {
		if v := oaGet(o.resolve(oaGet(oaGet(p, "examples"), k)), "value"); v != nil {
			return oaStr(v), true
		}
	}
	s := o.resolve(oaGet(p, "schema"))
	for _, k := range []string{"example", "default"} {
		if v := oaGet(s, k); v != nil {
			return oaStr(v), true
		}
	}
	if e := asList(oaGet(s, "enum")); len(e) > 0 {
		return oaStr(e[0]), true
	}
	switch oaStr(oaGet(s, "type")) {
	case "integer", "number":
		return "1", false
	case "boolean":
		return "true", false
	default:
		return "example", false
	}
}

func (o *oaImport) body(r *Request, rb oaNode, where string) {
	content := oaGet(rb, "content")
	if content == nil {
		return
	}
	types := oaKeys(content)
	pick := ""
	for _, t := range types {
		if strings.Contains(t, "json") {
			pick = t
			break
		}
	}
	if pick == "" {
		for _, t := range types {
			if t == "application/x-www-form-urlencoded" {
				pick = t
			}
		}
	}
	if pick == "" {
		o.notes[where+": request body type "+strings.Join(types, ", ")+"; add the body by hand"] = true
		return
	}
	media := oaGet(content, pick)
	var ex oaNode
	if v := oaGet(media, "example"); v != nil {
		ex = v
	} else if ks := oaKeys(oaGet(media, "examples")); len(ks) > 0 {
		ex = oaGet(o.resolve(oaGet(oaGet(media, "examples"), ks[0])), "value")
	} else {
		ex = o.fromSchema(oaGet(media, "schema"), 0)
		o.notes[where+": body built from the schema; check its values"] = true
	}
	r.Headers = append(r.Headers, [2]string{"Content-Type", pick})
	if pick == "application/x-www-form-urlencoded" {
		q := url.Values{}
		for _, k := range oaKeys(ex) {
			q.Add(k, oaStr(oaGet(ex, k)))
		}
		r.Body = q.Encode()
		return
	}
	r.Body = toJSON(ex)
}

// fromSchema builds a minimal example for a schema: every property, with
// examples, defaults or a value of the property's type.
func (o *oaImport) fromSchema(s oaNode, depth int) oaNode {
	s = o.resolve(s)
	if s == nil || depth > 8 {
		return nil
	}
	for _, k := range []string{"example", "default"} {
		if v := oaGet(s, k); v != nil {
			return v
		}
	}
	if e := asList(oaGet(s, "enum")); len(e) > 0 {
		return e[0]
	}
	for _, k := range []string{"allOf", "oneOf", "anyOf"} {
		if l := asList(oaGet(s, k)); len(l) > 0 {
			if k != "allOf" {
				return o.fromSchema(l[0], depth+1)
			}
			var merged yaml.MapSlice
			for _, part := range l {
				if m, ok := o.fromSchema(part, depth+1).(yaml.MapSlice); ok {
					merged = append(merged, m...)
				}
			}
			return merged
		}
	}
	switch oaStr(oaGet(s, "type")) {
	case "object", "":
		props := oaGet(s, "properties")
		if props == nil {
			return yaml.MapSlice{}
		}
		var out yaml.MapSlice
		for _, k := range oaKeys(props) {
			out = append(out, yaml.MapItem{Key: k, Value: o.fromSchema(oaGet(props, k), depth+1)})
		}
		return out
	case "array":
		return []any{o.fromSchema(oaGet(s, "items"), depth+1)}
	case "integer", "number":
		return 1
	case "boolean":
		return true
	default:
		if f := oaStr(oaGet(s, "format")); f == "uuid" {
			return "00000000-0000-4000-8000-000000000000"
		} else if f == "date-time" {
			return "2026-01-01T00:00:00Z"
		} else if f == "email" {
			return "user@example.test"
		}
		return "string"
	}
}

// success is the first 2xx response code, or the 2XX class.
func (o *oaImport) success(responses oaNode) []string {
	for _, code := range oaKeys(responses) {
		c := strings.ToLower(code)
		if len(c) == 3 && c[0] == '2' {
			return []string{c}
		}
	}
	return nil
}
