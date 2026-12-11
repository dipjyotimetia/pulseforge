package importer

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// xnode is a generic XML element.
type xnode struct {
	Name     string
	Attrs    map[string]string
	Children []*xnode
	Text     string
}

func parseXML(text string) (*xnode, error) {
	dec := xml.NewDecoder(strings.NewReader(text))
	root := &xnode{Name: "#root"}
	stack := []*xnode{root}
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			n := &xnode{Name: t.Name.Local, Attrs: map[string]string{}}
			for _, a := range t.Attr {
				n.Attrs[a.Name.Local] = a.Value
			}
			top := stack[len(stack)-1]
			top.Children = append(top.Children, n)
			stack = append(stack, n)
		case xml.EndElement:
			stack = stack[:len(stack)-1]
		case xml.CharData:
			top := stack[len(stack)-1]
			top.Text += string(t)
		}
	}
	return root, nil
}

// prop finds a direct child property (stringProp, boolProp, intProp,
// longProp) by its name attribute.
func (n *xnode) prop(name string) (string, bool) {
	for _, c := range n.Children {
		if strings.HasSuffix(c.Name, "Prop") && c.Attrs["name"] == name {
			return strings.TrimSpace(c.Text), true
		}
	}
	return "", false
}

func (n *xnode) child(kind, name string) *xnode {
	for _, c := range n.Children {
		if c.Name == kind && (name == "" || c.Attrs["name"] == name) {
			return c
		}
	}
	return nil
}

// jmxPair is a test element and the hashTree that holds its children.
type jmxPair struct {
	el   *xnode
	tree *xnode
}

// pairs walks a hashTree: each element is followed by its own hashTree.
func pairs(tree *xnode) []jmxPair {
	var out []jmxPair
	for i := 0; i < len(tree.Children); i++ {
		c := tree.Children[i]
		if c.Name == "hashTree" {
			continue
		}
		p := jmxPair{el: c}
		if i+1 < len(tree.Children) && tree.Children[i+1].Name == "hashTree" {
			p.tree = tree.Children[i+1]
			i++
		}
		out = append(out, p)
	}
	return out
}

func enabled(n *xnode) bool { return n.Attrs["enabled"] != "false" }

// httpDefaults is what "HTTP Request Defaults" and the sampler fill in.
type httpDefaults struct {
	protocol, domain, port, path string
}

type jmxCtx struct {
	defaults httpDefaults
	headers  [][2]string
	notes    map[string]bool
}

// JMeter converts a JMeter .jmx test plan into PulseForge YAML. Each enabled
// thread group becomes a closed-loop scenario (vus:N with the group's
// constant timer as think time); each HTTP sampler becomes a step with its
// method, URL, headers (from header managers in scope) and body. Elements
// that have no PulseForge equivalent are listed as comments at the top.
func JMeter(text string) (string, error) {
	root, err := parseXML(text)
	if err != nil {
		return "", fmt.Errorf("jmeter: %w", err)
	}
	top := root.child("jmeterTestPlan", "")
	if top == nil {
		return "", fmt.Errorf("jmeter: not a JMeter test plan")
	}
	outer := top.child("hashTree", "")
	if outer == nil {
		return "", fmt.Errorf("jmeter: empty test plan")
	}
	doc := Doc{Name: "jmeter-import"}
	ctx := &jmxCtx{notes: map[string]bool{}}
	var hard time.Duration
	for _, tp := range pairs(outer) {
		if tp.el.Name != "TestPlan" {
			continue
		}
		if n, ok := tp.el.Attrs["testname"]; ok && n != "" {
			doc.Name = sanitizeName(n, "jmeter-import")
		}
		if tp.tree == nil {
			continue
		}
		planCtx := ctx.scope(tp.tree)
		for _, p := range pairs(tp.tree) {
			if !enabled(p.el) {
				continue
			}
			switch p.el.Name {
			case "SetupThreadGroup", "PostThreadGroup":
				// They run once around the test (log in, seed or clean up
				// data), not as load; importing them as scenarios would put
				// their requests under load too.
				ctx.notes[p.el.Name+" "+strconv.Quote(p.el.Attrs["testname"])+": setUp/tearDown groups are not load; run them separately or as hooks"] = true
			case "ThreadGroup":
				sc, d := threadGroup(p, planCtx)
				if len(sc.Requests) > 0 {
					doc.Scenarios = append(doc.Scenarios, sc)
				}
				if d > hard {
					hard = d
				}
			case "ConfigTestElement", "HeaderManager", "Arguments", "CookieManager", "CacheManager":
			default:
				ctx.notes["unsupported element "+p.el.Name+" ("+p.el.Attrs["testname"]+")"] = true
			}
		}
	}
	if len(doc.Scenarios) == 0 {
		return "", fmt.Errorf("jmeter: no thread group with HTTP samplers")
	}
	doc.HardEnd = hard
	for n := range ctx.notes {
		doc.Notes = append(doc.Notes, "not imported: "+n)
	}
	sort.Strings(doc.Notes)
	doc.Notes = append([]string{"Imported from JMeter. ${...} variables, extractors and assertions are not translated; see the notes below."}, doc.Notes...)
	return doc.YAML(), nil
}

// scope returns a context with the defaults and headers declared directly
// in tree.
func (c *jmxCtx) scope(tree *xnode) *jmxCtx {
	next := &jmxCtx{defaults: c.defaults, headers: append([][2]string(nil), c.headers...), notes: c.notes}
	for _, p := range pairs(tree) {
		if !enabled(p.el) {
			continue
		}
		switch p.el.Name {
		case "ConfigTestElement":
			d := &next.defaults
			if v, _ := p.el.prop("HTTPSampler.protocol"); v != "" {
				d.protocol = v
			}
			if v, _ := p.el.prop("HTTPSampler.domain"); v != "" {
				d.domain = v
			}
			if v, _ := p.el.prop("HTTPSampler.port"); v != "" {
				d.port = v
			}
			if v, _ := p.el.prop("HTTPSampler.path"); v != "" {
				d.path = v
			}
		case "HeaderManager":
			if coll := p.el.child("collectionProp", "HeaderManager.headers"); coll != nil {
				for _, h := range coll.Children {
					name, _ := h.prop("Header.name")
					value, _ := h.prop("Header.value")
					if name != "" {
						// A header manager closer to the sampler wins over
						// an outer one for the same header, as in JMeter.
						next.headers = setHeader(next.headers, name, value)
					}
				}
			}
		}
	}
	return next
}

// maxUnrolledLoops is the largest loop controller count unrolled into
// repeated steps; a larger one is imported once, with a note.
const maxUnrolledLoops = 10

// setHeader replaces name (case-insensitively) or appends it.
func setHeader(h [][2]string, name, value string) [][2]string {
	for i, kv := range h {
		if strings.EqualFold(kv[0], name) {
			out := append([][2]string(nil), h...)
			out[i] = [2]string{name, value}
			return out
		}
	}
	return append(h, [2]string{name, value})
}

func threadGroup(p jmxPair, parent *jmxCtx) (Scenario, time.Duration) {
	sc := Scenario{Name: p.el.Attrs["testname"]}
	users := 1
	if v, ok := p.el.prop("ThreadGroup.num_threads"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			users = n
		} else {
			parent.notes["thread count "+strconv.Quote(v)+" in "+sc.Name+" (used 1)"] = true
		}
	}
	var hard time.Duration
	if s, _ := p.el.prop("ThreadGroup.scheduler"); s == "true" {
		if v, _ := p.el.prop("ThreadGroup.duration"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				hard = time.Duration(n) * time.Second
			}
		}
	}
	if hard == 0 {
		hard = 60 * time.Second
		parent.notes["loop counts in "+sc.Name+": the run uses a 60s hard end instead"] = true
	}
	var ramp time.Duration
	if v, _ := p.el.prop("ThreadGroup.ramp_time"); v != "" && v != "0" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			ramp = time.Duration(n) * time.Second
		} else {
			parent.notes["ramp-up "+strconv.Quote(v)+" in "+strconv.Quote(sc.Name)+" is not a number of seconds: users all start at once"] = true
		}
	}
	if p.tree == nil {
		return sc, hard
	}
	ctx := parent.scope(p.tree)
	var think time.Duration
	collect(p.tree, ctx, &sc, &think)
	sc.Workload = fmt.Sprintf("vus:%d", users)
	if think > 0 {
		sc.Workload += ",think=" + fmtDuration(think)
	}
	if ramp > 0 {
		sc.Workload += ",rampUp=" + fmtDuration(ramp)
	}
	sc.InFlight = users
	return sc, hard
}

// collect walks controllers in order, appending samplers. A constant timer
// directly under the thread group becomes the users' think time; one under
// a sampler becomes a pause after it.
func collect(tree *xnode, ctx *jmxCtx, sc *Scenario, think *time.Duration) {
	for _, p := range pairs(tree) {
		if !enabled(p.el) {
			continue
		}
		switch p.el.Name {
		case "HTTPSamplerProxy", "HTTPSampler":
			r, ok := sampler(p, ctx)
			if ok {
				sc.Requests = append(sc.Requests, r)
			}
		case "ConstantTimer", "UniformRandomTimer", "GaussianRandomTimer":
			if d := timerDelay(p.el); d > 0 {
				*think += d
				ctx.notes["timer "+strconv.Quote(p.el.Attrs["testname"])+": JMeter waits before every sampler; imported as think time between iterations"] = true
			}
		case "LoopController", "GenericController", "TransactionController", "SimpleController", "OnceOnlyController":
			if p.tree == nil {
				continue
			}
			before := len(sc.Requests)
			collect(p.tree, ctx.scope(p.tree), sc, think)
			if p.el.Name != "LoopController" {
				continue
			}
			v, _ := p.el.prop("LoopController.loops")
			n, err := strconv.Atoi(strings.TrimSpace(v))
			switch {
			case v == "" || v == "1" || v == "-1":
			case err == nil && n > 1 && n <= maxUnrolledLoops:
				// Unroll a small loop so each iteration makes its calls.
				body := append([]Request(nil), sc.Requests[before:]...)
				for i := 1; i < n; i++ {
					sc.Requests = append(sc.Requests, body...)
				}
			default:
				ctx.notes["loop controller "+strconv.Quote(p.el.Attrs["testname"])+" with "+strconv.Quote(v)+" loops (body imported once)"] = true
			}
		case "ConfigTestElement", "HeaderManager", "CookieManager", "CacheManager", "Arguments":
		default:
			ctx.notes[p.el.Name+" "+strconv.Quote(p.el.Attrs["testname"])] = true
		}
	}
}

func sampler(p jmxPair, parent *jmxCtx) (Request, bool) {
	ctx := parent
	if p.tree != nil {
		ctx = parent.scope(p.tree)
	}
	d := ctx.defaults
	get := func(key, def string) string {
		if v, _ := p.el.prop(key); v != "" {
			return v
		}
		return def
	}
	proto := get("HTTPSampler.protocol", d.protocol)
	if proto == "" {
		proto = "http"
	}
	domain := get("HTTPSampler.domain", d.domain)
	port := get("HTTPSampler.port", d.port)
	path := get("HTTPSampler.path", d.path)
	method := strings.ToUpper(get("HTTPSampler.method", "GET"))
	var raw string
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		raw = path
	} else {
		if domain == "" {
			ctx.notes["sampler "+strconv.Quote(p.el.Attrs["testname"])+" has no server name"] = true
			return Request{}, false
		}
		host := domain
		if port != "" && !((proto == "http" && port == "80") || (proto == "https" && port == "443")) {
			host += ":" + port
		}
		if path != "" && !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		raw = proto + "://" + host + path
	}
	r := Request{Name: p.el.Attrs["testname"], Method: method, URL: raw, Headers: ctx.headers}
	rawBody, _ := p.el.prop("HTTPSampler.postBodyRaw")
	args := p.el.child("elementProp", "HTTPsampler.Arguments")
	var coll *xnode
	if args != nil {
		coll = args.child("collectionProp", "Arguments.arguments")
	}
	if coll != nil {
		if rawBody == "true" {
			for _, a := range coll.Children {
				v, _ := a.prop("Argument.value")
				r.Body += v
			}
		} else {
			q := url.Values{}
			for _, a := range coll.Children {
				name, _ := a.prop("Argument.name")
				value, _ := a.prop("Argument.value")
				if name != "" {
					q.Add(name, value)
				}
			}
			if enc := q.Encode(); enc != "" {
				if method == "GET" || method == "DELETE" || method == "HEAD" {
					sep := "?"
					if strings.Contains(r.URL, "?") {
						sep = "&"
					}
					r.URL += sep + enc
				} else {
					r.Body = enc
					r.Headers = append(append([][2]string(nil), r.Headers...), [2]string{"Content-Type", "application/x-www-form-urlencoded"})
				}
			}
		}
	}
	if p.tree != nil {
		for _, c := range pairs(p.tree) {
			if !enabled(c.el) {
				continue
			}
			switch c.el.Name {
			case "ConstantTimer", "UniformRandomTimer", "GaussianRandomTimer":
				r.After += timerDelay(c.el)
			case "HeaderManager", "ConfigTestElement":
			default:
				ctx.notes[c.el.Name+" on "+strconv.Quote(r.Name)] = true
			}
		}
	}
	if strings.Contains(r.URL+r.Body, "${") {
		ctx.notes["JMeter variables in "+strconv.Quote(r.Name)] = true
	}
	return r, true
}

// timerDelay reads a constant timer's delay, or a random timer's constant
// offset plus half its range, in milliseconds.
func timerDelay(n *xnode) time.Duration {
	ms := func(key string) int64 {
		v, _ := n.prop(key)
		x, _ := strconv.ParseFloat(v, 64)
		return int64(x)
	}
	d := ms("ConstantTimer.delay")
	if n.Name != "ConstantTimer" {
		d += ms("RandomTimer.range") / 2
	}
	return time.Duration(d) * time.Millisecond
}
