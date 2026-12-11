package importer

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"
	"unicode"
)

// Request is one HTTP call to emit as a step.
type Request struct {
	Name    string
	Method  string
	URL     string
	Headers [][2]string
	Body    string
	// After is a pause to insert after the request (a JMeter timer, the gap
	// between HAR entries).
	After time.Duration
}

// Scenario is one emitted scenario.
type Scenario struct {
	Name string
	// Workload is a PulseForge workload token, e.g. "vus:10,think=1s".
	Workload string
	InFlight int
	Requests []Request
}

// Doc is a whole scenario file.
type Doc struct {
	Name      string
	HardEnd   time.Duration
	Scenarios []Scenario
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
	b.WriteString("scenarios:\n")
	usedNames := map[string]int{}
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
		b.WriteString("    slots: 1\n")
		inFlight := sc.InFlight
		if inFlight <= 0 {
			inFlight = 4
		}
		fmt.Fprintf(&b, "    inFlight: %d\n", inFlight)
		b.WriteString("    steps:\n")
		steps := map[string]int{}
		for i, r := range sc.Requests {
			stepName := uniqueName(steps, sanitizeName(r.Name, fmt.Sprintf("step%d", i+1)))
			fmt.Fprintf(&b, "      - name: %s\n", yamlScalar(stepName))
			b.WriteString("        op: http\n")
			method := strings.ToUpper(r.Method)
			if method == "" {
				method = "GET"
			}
			if simpleKinds[method] {
				fmt.Fprintf(&b, "        kind: %s\n", strings.ToLower(method))
			} else {
				b.WriteString("        kind: request\n")
				fmt.Fprintf(&b, "        method: %s\n", yamlScalar(method))
			}
			fmt.Fprintf(&b, "        url: %s\n", yamlScalar(literalTemplate(r.URL)))
			if len(r.Headers) > 0 {
				b.WriteString("        headers:\n")
				seen := map[string]bool{}
				for _, h := range r.Headers {
					k := strings.ToLower(h[0])
					if seen[k] {
						continue
					}
					seen[k] = true
					fmt.Fprintf(&b, "          %s: %s\n", yamlScalar(h[0]), yamlScalar(literalTemplate(h[1])))
				}
			}
			if r.Body != "" {
				fmt.Fprintf(&b, "        body: %s\n", yamlScalar(literalTemplate(r.Body)))
			}
			b.WriteString("        timeout: 10s\n")
			if r.After > 0 {
				fmt.Fprintf(&b, "      - pause: %s\n", fmtDuration(r.After))
			}
		}
		b.WriteString("      - end: true\n")
	}
	return b.String()
}

func (d Doc) hosts() []string {
	set := map[string]bool{}
	for _, sc := range d.Scenarios {
		for _, r := range sc.Requests {
			if u, err := url.Parse(r.URL); err == nil && u.Hostname() != "" {
				set[u.Hostname()] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for h := range set {
		out = append(out, yamlScalar(h))
	}
	sort.Strings(out)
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

// sanitizeName keeps [A-Za-z0-9_-] and maps the rest to "_".
func sanitizeName(s, fallback string) string {
	s = strings.TrimSpace(s)
	out := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, s)
	out = strings.Trim(out, "_")
	if out == "" {
		return fallback
	}
	return out
}

func uniqueName(used map[string]int, name string) string {
	used[name]++
	if n := used[name]; n > 1 {
		return fmt.Sprintf("%s_%d", name, n)
	}
	return name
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
