package importer

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Request is one HTTP call to emit as a step, or, when Loop is set, a loop
// of requests.
type Request struct {
	Name    string
	Method  string
	URL     string
	Headers [][2]string
	Body    string
	// After is a pause to insert after the request (a JMeter timer, the gap
	// between HAR entries). With AfterMax above it, the pause is drawn
	// from the range After-AfterMax.
	After    time.Duration
	AfterMax time.Duration
	// ExpectStatus lists the statuses (200, "2xx") the request may answer.
	ExpectStatus []string
	// Captures fill slots from the response.
	Captures []Capture
	// Asserts run right after the request and fail the journey when false.
	Asserts []Assert
	// Comments are written above the step.
	Comments []string
	// Loop makes this item a loop step around Loop.Body.
	Loop *Loop
}

// Loop repeats Body Count times.
type Loop struct {
	Count int
	Body  []Request
}

// Capture fills a slot from a response: Type is json_pointer, header, body
// or regex.
type Capture struct {
	Type string
	Rule string
	Slot int
}

// Assert is a CEL check over slots, as in an assert step.
type Assert struct {
	Name string
	Expr string
}

// DataSource is a dataSources entry.
type DataSource struct {
	Location  string
	Format    string
	Selection string
}

// Threshold is an objective on one step's metric.
type Threshold struct {
	Scenario, Step        string
	Statistic, Comparison string
	Limit                 string
}

// SlotRef is how importers mark a slot substitution inside URLs, headers
// and bodies: it is written as {{N}}, while recorded "{{" stays literal.
func SlotRef(n int) string { return fmt.Sprintf("\x00%d\x00", n) }

// Scenario is one emitted scenario.
type Scenario struct {
	Name string
	// Workload is a PulseForge workload token, e.g. "vus:10,think=1s".
	Workload string
	InFlight int
	// Slots is the session slot count; 0 sizes it from the captures and
	// slot references.
	Slots    int
	Requests []Request
}

// Doc is a whole scenario file.
type Doc struct {
	Name        string
	HardEnd     time.Duration
	Scenarios   []Scenario
	DataSources []DataSource
	Thresholds  []Threshold
	// Notes become comments at the top: things the importer could not map.
	Notes []string
}

var simpleKinds = map[string]bool{"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true}

// YAML renders the document. allowHosts lists every host the requests use.
func (d Doc) YAML() string {
	var b strings.Builder
	for _, n := range d.Notes {
		fmt.Fprintf(&b, "# %s\n", commentText(n))
	}
	name := d.Name
	if name == "" {
		name = "imported"
	}
	hard := d.HardEnd
	if hard <= 0 {
		hard = 30 * time.Second
	}
	fmt.Fprintf(&b, "name: %s\n", yamlScalar(name))
	b.WriteString("seed: 1\n")
	fmt.Fprintf(&b, "hardEnd: %s\n", fmtDuration(hard))
	fmt.Fprintf(&b, "allowHosts: [%s]\n", strings.Join(d.hosts(), ", "))
	if len(d.DataSources) > 0 {
		b.WriteString("dataSources:\n")
		for _, ds := range d.DataSources {
			fmt.Fprintf(&b, "  - {location: %s, format: %s", yamlScalar(ds.Location), yamlScalar(ds.Format))
			if ds.Selection != "" {
				fmt.Fprintf(&b, ", selection: %s", yamlScalar(ds.Selection))
			}
			b.WriteString("}\n")
		}
	}
	b.WriteString("scenarios:\n")
	usedNames := map[string]int{}
	stepNames := map[[2]string]string{}
	for _, sc := range d.Scenarios {
		scName := uniqueName(usedNames, sanitizeName(sc.Name, "scenario"))
		fmt.Fprintf(&b, "  - name: %s\n", yamlScalar(scName))
		wl := sc.Workload
		if wl == "" {
			wl = "constant:1/s"
		}
		fmt.Fprintf(&b, "    workload: %s\n", yamlScalar(wl))
		if !strings.HasPrefix(wl, "vus:") && !strings.HasPrefix(wl, "vustages:") {
			b.WriteString("    overload: Drop\n")
		}
		slots := sc.Slots
		if slots <= 0 {
			slots = slotsUsed(sc.Requests) + 1
		}
		fmt.Fprintf(&b, "    slots: %d\n", max(slots, 1))
		inFlight := sc.InFlight
		if inFlight <= 0 {
			inFlight = 4
		}
		fmt.Fprintf(&b, "    inFlight: %d\n", inFlight)
		b.WriteString("    steps:\n")
		steps := map[string]int{}
		w := stepWriter{b: &b, names: steps, scenario: sc.Name, scName: scName, stepNames: stepNames}
		w.write(sc.Requests, "      ", 0)
		b.WriteString("      - end: true\n")
	}
	var metrics []string
	var ths []string
	for _, th := range d.Thresholds {
		step, ok := stepNames[[2]string{th.Scenario, th.Step}]
		if !ok {
			continue
		}
		scName := stepNames[[2]string{th.Scenario, ""}]
		metrics = append(metrics, fmt.Sprintf("  - {scenario: %s, step: %s, measure: latency_nano}\n", yamlScalar(scName), yamlScalar(step)))
		ths = append(ths, fmt.Sprintf("  - {metric: %d, statistic: %s, comparison: %s, limit: %s}\n", len(metrics)-1, th.Statistic, th.Comparison, yamlScalar(th.Limit)))
	}
	if len(metrics) > 0 {
		b.WriteString("metrics:\n" + strings.Join(metrics, "") + "thresholds:\n" + strings.Join(ths, ""))
	}
	return b.String()
}

type stepWriter struct {
	b         *strings.Builder
	names     map[string]int
	scenario  string
	scName    string
	stepNames map[[2]string]string
}

func (w *stepWriter) write(reqs []Request, ind string, start int) int {
	b := w.b
	n := start
	for _, r := range reqs {
		n++
		for _, c := range r.Comments {
			fmt.Fprintf(b, "%s# %s\n", ind, commentText(c))
		}
		if r.Loop != nil {
			name := uniqueName(w.names, sanitizeName(r.Name, fmt.Sprintf("loop%d", n)))
			fmt.Fprintf(b, "%s- name: %s\n", ind, yamlScalar(name))
			fmt.Fprintf(b, "%s  loop:\n", ind)
			fmt.Fprintf(b, "%s    count: %d\n", ind, max(r.Loop.Count, 1))
			fmt.Fprintf(b, "%s    steps:\n", ind)
			n = w.write(r.Loop.Body, ind+"      ", n)
			continue
		}
		stepName := uniqueName(w.names, sanitizeName(r.Name, fmt.Sprintf("step%d", n)))
		w.stepNames[[2]string{w.scenario, r.Name}] = stepName
		w.stepNames[[2]string{w.scenario, ""}] = w.scName
		fmt.Fprintf(b, "%s- name: %s\n", ind, yamlScalar(stepName))
		in := ind + "  "
		fmt.Fprintf(b, "%sop: http\n", in)
		method := strings.ToUpper(r.Method)
		if method == "" {
			method = "GET"
		}
		if simpleKinds[method] {
			fmt.Fprintf(b, "%skind: %s\n", in, strings.ToLower(method))
		} else {
			fmt.Fprintf(b, "%skind: request\n", in)
			fmt.Fprintf(b, "%smethod: %s\n", in, yamlScalar(method))
		}
		fmt.Fprintf(b, "%surl: %s\n", in, yamlScalar(templateText(r.URL)))
		if len(r.Headers) > 0 {
			fmt.Fprintf(b, "%sheaders:\n", in)
			seen := map[string]bool{}
			for _, h := range r.Headers {
				k := strings.ToLower(h[0])
				if seen[k] {
					continue
				}
				seen[k] = true
				fmt.Fprintf(b, "%s  %s: %s\n", in, yamlScalar(h[0]), yamlScalar(templateText(h[1])))
			}
		}
		if r.Body != "" {
			fmt.Fprintf(b, "%sbody: %s\n", in, yamlScalar(templateText(r.Body)))
		}
		if len(r.ExpectStatus) > 0 {
			parts := make([]string, len(r.ExpectStatus))
			for i, s := range r.ExpectStatus {
				parts[i] = yamlStatus(s)
			}
			fmt.Fprintf(b, "%sexpectStatus: [%s]\n", in, strings.Join(parts, ", "))
		}
		if len(r.Captures) > 0 {
			fmt.Fprintf(b, "%scaptures:\n", in)
			for _, c := range r.Captures {
				fmt.Fprintf(b, "%s  - {type: %s, rule: %s, slot: %d}\n", in, c.Type, yamlScalar(c.Rule), c.Slot)
			}
		}
		fmt.Fprintf(b, "%stimeout: 10s\n", in)
		for _, a := range r.Asserts {
			an := uniqueName(w.names, sanitizeName(a.Name, stepName+"_assert"))
			fmt.Fprintf(b, "%s- name: %s\n", ind, yamlScalar(an))
			fmt.Fprintf(b, "%s  assert: %s\n", ind, yamlScalar(a.Expr))
		}
		switch {
		case r.AfterMax > r.After:
			fmt.Fprintf(b, "%s- pause: %s-%s\n", ind, fmtDuration(r.After), fmtDuration(r.AfterMax))
		case r.After > 0:
			fmt.Fprintf(b, "%s- pause: %s\n", ind, fmtDuration(r.After))
		}
	}
	return n
}

// yamlStatus writes a status code bare and a class ("2xx") quoted.
func yamlStatus(s string) string {
	if _, err := strconv.Atoi(s); err == nil {
		return s
	}
	return yamlScalar(s)
}

// slotsUsed is the highest slot a request list captures or references.
func slotsUsed(reqs []Request) int {
	hi := -1
	for _, r := range reqs {
		if r.Loop != nil {
			hi = max(hi, slotsUsed(r.Loop.Body))
			continue
		}
		for _, c := range r.Captures {
			hi = max(hi, c.Slot)
		}
		var text strings.Builder
		text.WriteString(r.URL + r.Body)
		for _, h := range r.Headers {
			text.WriteString(h[1])
		}
		for _, m := range slotRefRe.FindAllStringSubmatch(text.String(), -1) {
			if v, err := strconv.Atoi(m[1]); err == nil {
				hi = max(hi, v)
			}
		}
		for _, a := range r.Asserts {
			for _, m := range slotIdentRe.FindAllStringSubmatch(a.Expr, -1) {
				if v, err := strconv.Atoi(m[1]); err == nil {
					hi = max(hi, v)
				}
			}
		}
	}
	return hi
}

var (
	slotRefRe   = regexp.MustCompile("\x00(\\d+)\x00")
	slotIdentRe = regexp.MustCompile(`\bslot(\d+)\b`)
)

// templateText escapes recorded "{{" and turns SlotRef markers into {{N}}.
// A recorded "{" right before a marker would merge with the substitution's
// own braces ("{{{N}}" reads as the substitution "{N"), so it is written as
// the literal {{"{"}}. After literalTemplate no "{{" is left, so at most one
// "{" can precede a marker.
func templateText(s string) string {
	s = strings.ReplaceAll(literalTemplate(s), "{\x00", `{{"{"}}`+"\x00")
	return slotRefRe.ReplaceAllString(s, "{{$1}}")
}

func (d Doc) hosts() []string {
	set := map[string]bool{}
	var walk func([]Request)
	walk = func(reqs []Request) {
		for _, r := range reqs {
			if r.Loop != nil {
				walk(r.Loop.Body)
				continue
			}
			if u, err := url.Parse(r.URL); err == nil && u.Hostname() != "" && !strings.ContainsAny(u.Hostname(), "\x00${}") {
				set[u.Hostname()] = true
			}
		}
	}
	for _, sc := range d.Scenarios {
		walk(sc.Requests)
	}
	out := make([]string, 0, len(set))
	for h := range set {
		out = append(out, yamlScalar(h))
	}
	slices.Sort(out)
	if len(out) == 0 {
		out = []string{"127.0.0.1"}
	}
	return out
}

func fmtDuration(d time.Duration) string {
	switch {
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	case d%time.Millisecond == 0:
		return fmt.Sprintf("%dms", d/time.Millisecond)
	default:
		return d.String()
	}
}

// maxNameLen caps an imported scenario or step name, so that the evidence
// series "<scenario>.<step>.<measure>" fits the compiler's limit even with
// a uniqueness or "_assert" suffix.
const maxNameLen = 96

// sanitizeName keeps [A-Za-z0-9_-], maps the rest to "_" and caps the
// length at maxNameLen.
func sanitizeName(s, fallback string) string {
	s = strings.TrimSpace(s)
	out := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, s)
	out = strings.Trim(out, "_")
	if len(out) > maxNameLen {
		out = strings.TrimRight(out[:maxNameLen], "_")
	}
	if out == "" {
		return fallback
	}
	return out
}

// uniqueName returns name, or for a repeat the first free name_N (N >= 2),
// and marks the returned name used so a later literal name_N cannot clash.
func uniqueName(used map[string]int, name string) string {
	used[name]++
	n := used[name]
	if n == 1 {
		return name
	}
	for ; ; n++ {
		cand := fmt.Sprintf("%s_%d", name, n)
		if used[cand] == 0 {
			used[name] = n
			used[cand] = 1
			return cand
		}
	}
}

// commentText makes n safe inside a one-line YAML comment: every line
// break YAML knows (\n, \r, NEL, LS, PS) and other control characters
// become spaces, so recorded text cannot start a live key.
func commentText(n string) string {
	return strings.Map(func(r rune) rune {
		if r == '\u2028' || r == '\u2029' || unicode.IsControl(r) {
			return ' '
		}
		return r
	}, n)
}

// literalTemplate keeps recorded text literal: pulseforge reads {{...}} in
// URLs, headers and bodies as substitutions, so a recorded "{{" (GraphQL,
// mustache) is written as the template escape {{"{{"}}.
func literalTemplate(s string) string {
	return strings.ReplaceAll(s, "{{", `{{"{{"}}`)
}
