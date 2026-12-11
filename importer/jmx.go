package importer

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"regexp"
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

// jmxCtx is the scope a sampler sees: defaults, headers, variables and
// timers declared around it.
type jmxCtx struct {
	defaults httpDefaults
	headers  [][2]string
	notes    map[string]bool
	// vars are static user-defined variables, resolved to text.
	vars map[string]string
	// slots maps a run-time variable (a CSV column, an extractor's result)
	// to its session slot.
	slots map[string]int
	// next is the next free slot for extractor captures in this scenario.
	next *int
}

// JMeter converts a JMeter .jmx test plan into PulseForge YAML. Each enabled
// thread group becomes a closed-loop scenario (vus:N with the group's timers
// as think time); each HTTP sampler becomes a step with its method, URL,
// headers (from header managers in scope) and body. Static user-defined
// variables and ${__P(name,default)} are resolved, CSV data sets become data
// sources, regex and JSON extractors become captures, response and duration
// assertions become expectStatus, asserts and thresholds, and loop
// controllers become loop steps. Elements with no PulseForge equivalent are
// listed as comments at the top.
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
	ctx := &jmxCtx{notes: map[string]bool{}, vars: map[string]string{}, slots: map[string]int{}}
	var hard time.Duration
	for _, tp := range pairs(outer) {
		if tp.el.Name != "TestPlan" {
			continue
		}
		if n, ok := tp.el.Attrs["testname"]; ok && n != "" {
			doc.Name = sanitizeName(n, "jmeter-import")
		}
		if udv := tp.el.child("elementProp", "TestPlan.user_defined_variables"); udv != nil {
			ctx.addVars(udv)
		}
		if tp.tree == nil {
			continue
		}
		// Data sets anywhere in the plan feed every journey from slot 0,
		// in document order, so their slots are fixed before any sampler.
		ctx.collectCSV(tp.tree, &doc, true)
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
				sc, th, d := threadGroup(p, planCtx)
				if len(sc.Requests) > 0 {
					doc.Scenarios = append(doc.Scenarios, sc)
					doc.Thresholds = append(doc.Thresholds, th...)
				}
				if d > hard {
					hard = d
				}
			case "ConfigTestElement", "HeaderManager", "Arguments", "CookieManager", "CacheManager", "CSVDataSet":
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
	doc.Notes = append([]string{"Imported from JMeter. Review the notes below: they list what was approximated or left out."}, doc.Notes...)
	return doc.YAML(), nil
}

// addVars reads an Arguments element (User Defined Variables) into vars,
// resolving each value against the variables before it.
func (c *jmxCtx) addVars(args *xnode) {
	coll := args.child("collectionProp", "Arguments.arguments")
	if coll == nil {
		return
	}
	for _, a := range coll.Children {
		name, _ := a.prop("Argument.name")
		value, _ := a.prop("Argument.value")
		if name == "" {
			continue
		}
		c.vars[name] = c.expand(value, "variable "+name)
	}
}

var jmxVarRef = regexp.MustCompile(`\$\{([^${}]*)\}`)

// expand resolves ${name}, ${__P(name,default)} and ${__property(name,,default)}
// in s: static variables become their text, data-set and extracted
// variables become slot references. Anything else is left as written and
// noted under where.
func (c *jmxCtx) expand(s, where string) string {
	for range 8 { // variables may name other variables
		changed := false
		s = jmxVarRef.ReplaceAllStringFunc(s, func(ref string) string {
			inner := ref[2 : len(ref)-1]
			if v, ok := c.vars[inner]; ok {
				changed = true
				return v
			}
			if slot, ok := c.slots[inner]; ok {
				changed = true
				return SlotRef(slot)
			}
			if fn, args, ok := jmxFunc(inner); ok {
				switch fn {
				case "__P", "__property":
					// The default applies when the property is not set on
					// the JMeter command line; there is no command line here.
					def := ""
					if fn == "__P" && len(args) > 1 {
						def = args[1]
					} else if fn == "__property" && len(args) > 2 {
						def = args[2]
					}
					if def == "" {
						c.notes["property "+strconv.Quote(args[0])+" has no default in "+where+": set its value by hand"] = true
						return ref
					}
					changed = true
					return def
				}
				c.notes["function ${"+fn+"(...)} in "+where] = true
				return ref
			}
			c.notes["variable ${"+inner+"} in "+where+" is set at run time (script or unsupported extractor)"] = true
			return ref
		})
		if !changed {
			break
		}
	}
	return s
}

// jmxFunc splits "__P(name,default)" into its function name and arguments.
func jmxFunc(s string) (string, []string, bool) {
	if !strings.HasPrefix(s, "__") || !strings.HasSuffix(s, ")") {
		return "", nil, false
	}
	open := strings.IndexByte(s, '(')
	if open < 0 {
		return "", nil, false
	}
	args := strings.Split(s[open+1:len(s)-1], ",")
	for i := range args {
		args[i] = strings.TrimSpace(args[i])
	}
	return s[:open], args, true
}

// collectCSV turns every enabled CSV Data Set into a data source and binds
// its variables to slots, in document order.
func (c *jmxCtx) collectCSV(tree *xnode, doc *Doc, planLevel bool) {
	for _, p := range pairs(tree) {
		if !enabled(p.el) {
			continue
		}
		if p.el.Name == "CSVDataSet" {
			c.csv(p.el, doc, planLevel)
			continue
		}
		if p.tree != nil {
			c.collectCSV(p.tree, doc, false)
		}
	}
}

func (c *jmxCtx) csv(el *xnode, doc *Doc, planLevel bool) {
	name := strconv.Quote(el.Attrs["testname"])
	file, _ := el.prop("filename")
	file = c.expand(file, "CSV data set "+name)
	if file == "" {
		c.notes["CSV data set "+name+" has no file name"] = true
		return
	}
	varNames, _ := el.prop("variableNames")
	ignoreFirst, _ := el.prop("ignoreFirstLine")
	recycle, _ := el.prop("recycle")
	stop, _ := el.prop("stopThread")
	selection := "cycle"
	if recycle == "false" {
		selection = "sequential"
		if stop != "true" {
			c.notes["CSV data set "+name+" does not recycle: a journey that finds it empty fails (data_exhausted) instead of reading <EOF>"] = true
		}
	}
	doc.DataSources = append(doc.DataSources, DataSource{Location: file, Format: "csv", Selection: selection})
	if !planLevel {
		c.notes["CSV data set "+name+" is inside a thread group: pulseforge data sources feed every scenario"] = true
	}
	if strings.TrimSpace(varNames) == "" {
		c.notes["CSV data set "+name+" takes its column names from the file's first line: its variables are not bound; reference them as {{N}} slots in column order"] = true
		return
	}
	if ignoreFirst != "true" {
		c.notes["CSV data set "+name+": pulseforge reads the first line as a header; add the line \""+varNames+"\" to "+file] = true
	}
	if d, _ := el.prop("delimiter"); d != "" && d != "," {
		c.notes["CSV data set "+name+" uses delimiter "+strconv.Quote(d)+": pulseforge reads commas"] = true
	}
	for _, v := range strings.Split(varNames, ",") {
		if v = strings.TrimSpace(v); v != "" {
			c.slots[v] = len(c.slots)
		}
	}
}

// scope returns a context with the defaults, headers and variables
// declared directly in tree.
func (c *jmxCtx) scope(tree *xnode) *jmxCtx {
	next := &jmxCtx{defaults: c.defaults, headers: append([][2]string(nil), c.headers...), notes: c.notes,
		vars: c.vars, slots: c.slots, next: c.next}
	for _, p := range pairs(tree) {
		if !enabled(p.el) {
			continue
		}
		switch p.el.Name {
		case "Arguments":
			vars := make(map[string]string, len(next.vars))
			for k, v := range next.vars {
				vars[k] = v
			}
			next.vars = vars
			next.addVars(p.el)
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

// thinkRange accumulates timers as a [lo, hi] wait.
type thinkRange struct{ lo, hi time.Duration }

func (t *thinkRange) add(lo, hi time.Duration) { t.lo += lo; t.hi += hi }

func (t thinkRange) token() string {
	if t.hi > t.lo {
		return fmtDuration(t.lo) + "-" + fmtDuration(t.hi)
	}
	return fmtDuration(t.lo)
}

func threadGroup(p jmxPair, parent *jmxCtx) (Scenario, []Threshold, time.Duration) {
	sc := Scenario{Name: p.el.Attrs["testname"]}
	prop := func(key string) string {
		v, _ := p.el.prop(key)
		return parent.expand(v, "thread group "+strconv.Quote(sc.Name))
	}
	users := 1
	if v := prop("ThreadGroup.num_threads"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			users = n
		} else {
			parent.notes["thread count "+strconv.Quote(v)+" in "+sc.Name+" (used 1)"] = true
		}
	}
	var hard time.Duration
	if s, _ := p.el.prop("ThreadGroup.scheduler"); s == "true" {
		if v := prop("ThreadGroup.duration"); v != "" {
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
	if v := prop("ThreadGroup.ramp_time"); v != "" && v != "0" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			ramp = time.Duration(n) * time.Second
		} else {
			parent.notes["ramp-up "+strconv.Quote(v)+" in "+strconv.Quote(sc.Name)+" is not a number of seconds: users all start at once"] = true
		}
	}
	if p.tree == nil {
		return sc, nil, hard
	}
	next := len(parent.slots)
	parent = &jmxCtx{defaults: parent.defaults, headers: parent.headers, notes: parent.notes, vars: parent.vars,
		slots: cloneSlots(parent.slots), next: &next}
	ctx := parent.scope(p.tree)
	var think thinkRange
	var ths []Threshold
	sc.Requests = collect(p.tree, ctx, &think, &ths, sc.Name)
	sc.Workload = fmt.Sprintf("vus:%d", users)
	if think.hi > 0 {
		sc.Workload += ",think=" + think.token()
	}
	if ramp > 0 {
		sc.Workload += ",rampUp=" + fmtDuration(ramp)
	}
	sc.InFlight = users
	return sc, ths, hard
}

func cloneSlots(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// collect walks controllers in order and returns their samplers as steps.
// Timers directly under the thread group become the users' think time;
// timers under a sampler become a pause after it.
func collect(tree *xnode, ctx *jmxCtx, think *thinkRange, ths *[]Threshold, scenario string) []Request {
	var out []Request
	for _, p := range pairs(tree) {
		if !enabled(p.el) {
			continue
		}
		name := strconv.Quote(p.el.Attrs["testname"])
		switch p.el.Name {
		case "HTTPSamplerProxy", "HTTPSampler":
			if r, ok := sampler(p, ctx, ths, scenario); ok {
				out = append(out, r)
			}
		case "ConstantTimer", "UniformRandomTimer", "GaussianRandomTimer":
			lo, hi := timerRange(p.el, ctx)
			if hi > 0 {
				think.add(lo, hi)
				ctx.notes["timer "+name+": JMeter waits before every sampler; imported as think time between iterations"] = true
			}
		case "LoopController", "GenericController", "TransactionController", "SimpleController", "OnceOnlyController",
			"IfController", "ThroughputController", "WhileController", "ForeachController", "RandomController",
			"InterleaveControl", "RandomOrderController", "RunTime", "SwitchController", "CriticalSectionController":
			if p.tree == nil {
				continue
			}
			body := collect(p.tree, ctx.scope(p.tree), think, ths, scenario)
			if len(body) == 0 {
				continue
			}
			out = append(out, controller(p, body, ctx)...)
		case "CSVDataSet":
			// Bound to slots before the walk (collectCSV).
		case "ConfigTestElement", "HeaderManager", "CookieManager", "CacheManager", "Arguments":
		case "ResponseAssertion", "DurationAssertion", "RegexExtractor", "JSONPostProcessor":
			ctx.notes[p.el.Name+" "+name+" applies to every sampler in its scope; only those placed under a sampler are imported"] = true
		default:
			ctx.notes[p.el.Name+" "+name] = true
		}
	}
	return out
}

// controller maps a logic controller around body: a loop controller
// becomes a loop step, the rest keep their samplers inline with a note.
func controller(p jmxPair, body []Request, ctx *jmxCtx) []Request {
	name := strconv.Quote(p.el.Attrs["testname"])
	prop := func(key string) string {
		v, _ := p.el.prop(key)
		return ctx.expand(v, "controller "+name)
	}
	note := func(n string) []Request {
		ctx.notes[n] = true
		body[0].Comments = append([]string{n}, body[0].Comments...)
		return body
	}
	switch p.el.Name {
	case "LoopController":
		v := strings.TrimSpace(prop("LoopController.loops"))
		n, err := strconv.Atoi(v)
		switch {
		case v == "" || n == 1:
			return body
		case err == nil && n > 1:
			return []Request{{Name: p.el.Attrs["testname"], Loop: &Loop{Count: n, Body: body}}}
		default:
			return note("loop controller " + name + " with " + strconv.Quote(v) + " loops: body imported once")
		}
	case "GenericController", "SimpleController":
		return body
	case "TransactionController":
		return note("transaction controller " + name + ": its samplers are kept; add a metric per step for their timing")
	case "OnceOnlyController":
		return note("once-only controller " + name + ": its samplers run on every iteration")
	case "IfController":
		return note("if controller " + name + " (condition " + strconv.Quote(prop("IfController.condition")) + "): its samplers always run; add a jumpIf step for the condition")
	case "ThroughputController":
		pct := prop("ThroughputController.percentThroughput")
		if pct == "" {
			pct = prop("ThroughputController.maxThroughput")
		}
		return note("throughput controller " + name + " (" + pct + "): its samplers always run; split them into a scenario with its own rate")
	default:
		return note(p.el.Name + " " + name + ": its samplers are imported in order")
	}
}

func sampler(p jmxPair, parent *jmxCtx, ths *[]Threshold, scenario string) (Request, bool) {
	ctx := parent
	if p.tree != nil {
		ctx = parent.scope(p.tree)
	}
	title := p.el.Attrs["testname"]
	where := "sampler " + strconv.Quote(title)
	d := ctx.defaults
	get := func(key, def string) string {
		v, _ := p.el.prop(key)
		if v == "" {
			v = def
		}
		return ctx.expand(v, where)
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
			ctx.notes[where+" has no server name"] = true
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
	if u, err := url.Parse(raw); err == nil && strings.Contains(u.Path, "//") {
		ctx.notes[where+" has a double slash in its path ("+u.Path+"): check the defaults' path and the sampler's path"] = true
	}
	headers := make([][2]string, len(ctx.headers))
	for i, h := range ctx.headers {
		headers[i] = [2]string{h[0], ctx.expand(h[1], where)}
	}
	r := Request{Name: title, Method: method, URL: raw, Headers: headers}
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
				r.Body += ctx.expand(v, where)
			}
		} else {
			q := url.Values{}
			for _, a := range coll.Children {
				name, _ := a.prop("Argument.name")
				value, _ := a.prop("Argument.value")
				if name != "" {
					q.Add(ctx.expand(name, where), ctx.expand(value, where))
				}
			}
			// url.Values escapes the slot markers' NUL bytes; put them back.
			if enc := unescapeSlotRefs(q.Encode()); enc != "" {
				if method == "GET" || method == "DELETE" || method == "HEAD" {
					sep := "?"
					if strings.Contains(r.URL, "?") {
						sep = "&"
					}
					r.URL += sep + enc
				} else {
					r.Body = enc
					r.Headers = append(r.Headers, [2]string{"Content-Type", "application/x-www-form-urlencoded"})
				}
			}
		}
	}
	if p.tree != nil {
		for _, c := range pairs(p.tree) {
			if !enabled(c.el) {
				continue
			}
			cname := strconv.Quote(c.el.Attrs["testname"])
			switch c.el.Name {
			case "ConstantTimer", "UniformRandomTimer", "GaussianRandomTimer":
				lo, hi := timerRange(c.el, ctx)
				r.After += lo
				r.AfterMax = max(r.AfterMax, r.After-lo) + hi
			case "ResponseAssertion":
				responseAssertion(c.el, &r, ctx)
			case "DurationAssertion":
				v, _ := c.el.prop("DurationAssertion.duration")
				if ms, err := strconv.Atoi(ctx.expand(v, where)); err == nil && ms > 0 {
					*ths = append(*ths, Threshold{Scenario: scenario, Step: title, Statistic: "max", Comparison: "lte", Limit: fmtDuration(time.Duration(ms) * time.Millisecond)})
					ctx.notes["duration assertion "+cname+" on "+strconv.Quote(title)+" became a threshold on the step's max latency, judged over the run rather than per sample"] = true
				}
			case "RegexExtractor":
				regexExtractor(c.el, &r, ctx)
			case "JSONPostProcessor":
				jsonExtractor(c.el, &r, ctx)
			case "HeaderManager", "ConfigTestElement", "Arguments":
			default:
				ctx.notes[c.el.Name+" "+cname+" on "+strconv.Quote(title)] = true
			}
		}
	}
	if r.AfterMax <= r.After {
		r.AfterMax = 0
	}
	return r, true
}

// unescapeSlotRefs restores slot markers that url.Values.Encode escaped.
func unescapeSlotRefs(s string) string {
	return strings.ReplaceAll(s, "%00", "\x00")
}

// newSlot binds an extracted variable to the scenario's next free slot.
func (c *jmxCtx) newSlot(name string) int {
	if s, ok := c.slots[name]; ok {
		return s
	}
	n := 0
	if c.next != nil {
		n = *c.next
		*c.next++
	}
	c.slots[name] = n
	return n
}

func regexExtractor(el *xnode, r *Request, ctx *jmxCtx) {
	name := strconv.Quote(el.Attrs["testname"])
	ref, _ := el.prop("RegexExtractor.refname")
	re, _ := el.prop("RegexExtractor.regex")
	tmpl, _ := el.prop("RegexExtractor.template")
	field, _ := el.prop("RegexExtractor.useHeaders")
	if ref == "" || re == "" {
		ctx.notes["regex extractor "+name+" has no variable or expression"] = true
		return
	}
	if tmpl != "" && tmpl != "$1$" {
		ctx.notes["regex extractor "+name+" uses template "+strconv.Quote(tmpl)+": imported as group 1"] = true
	}
	if field != "" && field != "false" {
		ctx.notes["regex extractor "+name+" reads "+field+": imported as a regex over the body"] = true
	}
	r.Captures = append(r.Captures, Capture{Type: "regex", Rule: re, Slot: ctx.newSlot(ref)})
}

func jsonExtractor(el *xnode, r *Request, ctx *jmxCtx) {
	name := strconv.Quote(el.Attrs["testname"])
	refs, _ := el.prop("JSONPostProcessor.referenceNames")
	exprs, _ := el.prop("JSONPostProcessor.jsonPathExprs")
	rs, es := strings.Split(refs, ";"), strings.Split(exprs, ";")
	for i, ref := range rs {
		ref = strings.TrimSpace(ref)
		if ref == "" || i >= len(es) {
			continue
		}
		ptr, ok := jsonPathPointer(strings.TrimSpace(es[i]))
		if !ok {
			ctx.notes["JSON extractor "+name+": path "+strconv.Quote(es[i])+" is not a plain path; capture it with a regex"] = true
			continue
		}
		r.Captures = append(r.Captures, Capture{Type: "json_pointer", Rule: ptr, Slot: ctx.newSlot(ref)})
	}
}

var jsonPathPart = regexp.MustCompile(`^(?:\.([A-Za-z_$][\w$-]*)|\[(\d+)\]|\['([^']*)'\])`)

// jsonPathPointer converts a plain JSONPath ($.a.b[0]) to a JSON pointer.
func jsonPathPointer(p string) (string, bool) {
	rest, ok := strings.CutPrefix(p, "$")
	if !ok || rest == "" {
		return "", false
	}
	var b strings.Builder
	for rest != "" {
		m := jsonPathPart.FindStringSubmatch(rest)
		if m == nil {
			return "", false
		}
		seg := m[1] + m[2] + m[3]
		seg = strings.ReplaceAll(strings.ReplaceAll(seg, "~", "~0"), "/", "~1")
		b.WriteString("/" + seg)
		rest = rest[len(m[0]):]
	}
	return b.String(), true
}

// Response assertion test types (bit flags), as JMeter stores them.
const (
	jmxMatch     = 1
	jmxContains  = 2
	jmxNot       = 4
	jmxEquals    = 8
	jmxSubstring = 16
	jmxOr        = 32
)

func responseAssertion(el *xnode, r *Request, ctx *jmxCtx) {
	name := strconv.Quote(el.Attrs["testname"])
	field, _ := el.prop("Assertion.test_field")
	typ := jmxSubstring
	if v, _ := el.prop("Assertion.test_type"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			typ = n
		}
	}
	var patterns []string
	for _, c := range el.Children {
		if c.Name == "collectionProp" && (c.Attrs["name"] == "Asserion.test_strings" || c.Attrs["name"] == "Assertion.test_strings") {
			for _, s := range c.Children {
				patterns = append(patterns, ctx.expand(strings.TrimSpace(s.Text), "assertion "+name))
			}
		}
	}
	if len(patterns) == 0 {
		ctx.notes["response assertion "+name+" has no patterns"] = true
		return
	}
	switch field {
	case "Assertion.response_code":
		if typ&jmxNot != 0 {
			ctx.notes["response assertion "+name+" rejects status codes: not imported (statuses of 400 and above fail by default)"] = true
			return
		}
		for _, p := range patterns {
			if len(p) == 3 && p[0] >= '1' && p[0] <= '5' {
				if _, err := strconv.Atoi(p); err == nil {
					r.ExpectStatus = append(r.ExpectStatus, p)
					continue
				}
			}
			ctx.notes["response assertion "+name+": status pattern "+strconv.Quote(p)+" is not a status code"] = true
		}
	case "Assertion.response_data", "Assertion.response_data_as_document", "":
		slot := ctx.newSlot("\x00body:" + r.Name)
		r.Captures = append(r.Captures, Capture{Type: "body", Rule: "", Slot: slot})
		var terms []string
		for _, p := range patterns {
			lit, _ := json.Marshal(p)
			var t string
			switch {
			case typ&jmxEquals != 0:
				t = fmt.Sprintf("slot%d == %s", slot, lit)
			case typ&jmxSubstring != 0:
				t = fmt.Sprintf("slot%d.contains(%s)", slot, lit)
			case typ&jmxMatch != 0:
				anchored, _ := json.Marshal("^(?:" + p + ")$")
				t = fmt.Sprintf("slot%d.matches(%s)", slot, anchored)
			default: // contains (regex find)
				t = fmt.Sprintf("slot%d.matches(%s)", slot, lit)
			}
			if typ&jmxNot != 0 {
				t = "!(" + t + ")"
			}
			terms = append(terms, t)
		}
		join := " && "
		if typ&jmxOr != 0 {
			join = " || "
		}
		r.Asserts = append(r.Asserts, Assert{Name: el.Attrs["testname"], Expr: strings.Join(terms, join)})
	default:
		ctx.notes["response assertion "+name+" tests "+field+": not imported"] = true
	}
}

// timerRange reads a timer as the range of delays it waits, in JMeter's
// milliseconds: a constant timer its delay; a uniform random timer its
// offset plus up to its range; a Gaussian timer its offset plus or minus
// its deviation, approximated as a uniform range.
func timerRange(n *xnode, ctx *jmxCtx) (time.Duration, time.Duration) {
	ms := func(key string) time.Duration {
		v, _ := n.prop(key)
		x, _ := strconv.ParseFloat(ctx.expand(v, "timer "+strconv.Quote(n.Attrs["testname"])), 64)
		if x < 0 {
			x = 0
		}
		return time.Duration(x * float64(time.Millisecond))
	}
	delay := ms("ConstantTimer.delay")
	switch n.Name {
	case "UniformRandomTimer":
		return delay, delay + ms("RandomTimer.range")
	case "GaussianRandomTimer":
		dev := ms("RandomTimer.range")
		ctx.notes["Gaussian timer "+strconv.Quote(n.Attrs["testname"])+": approximated as a uniform range of one deviation either side"] = true
		return max(delay-dev, 0), delay + dev
	}
	return delay, delay
}
