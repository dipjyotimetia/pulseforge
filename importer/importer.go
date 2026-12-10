// Package importer turns a small subset of Vegeta targets and k6 scripts into
// PulseForge scenario YAML.
package importer

import (
	"fmt"
	"regexp"
	"strings"
)

var k6Call = regexp.MustCompile(`http\.(get|post)\("([^"]*)"`)

type httpReq struct {
	kind string
	url  string
}

// Vegeta parses lines of "METHOD url". Blank lines and # comments are skipped.
// A line that is not a method plus a URL returns an error naming that 1-based line.
func Vegeta(text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("vegeta: empty input")
	}
	var reqs []httpReq
	for i, raw := range strings.Split(text, "\n") {
		lineNo := i + 1
		line := strings.TrimSpace(strings.TrimRight(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 || !methodToken(fields[0]) {
			return "", fmt.Errorf("vegeta line %d: expected METHOD url", lineNo)
		}
		method := strings.ToUpper(fields[0])
		url := strings.TrimSpace(fields[1])
		if url == "" {
			return "", fmt.Errorf("vegeta line %d: expected METHOD url", lineNo)
		}
		reqs = append(reqs, httpReq{kind: strings.ToLower(method), url: url})
	}
	if len(reqs) == 0 {
		return "", fmt.Errorf("vegeta: no requests")
	}
	return scenarioYAML(reqs), nil
}

// K6 finds http.get("url") and http.post("url" calls and emits one step each.
func K6(text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("k6: empty input")
	}
	matches := k6Call.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return "", fmt.Errorf("k6: no requests")
	}
	reqs := make([]httpReq, 0, len(matches))
	for _, m := range matches {
		url := strings.TrimSpace(m[2])
		if url == "" {
			return "", fmt.Errorf("k6: empty url")
		}
		reqs = append(reqs, httpReq{kind: strings.ToLower(m[1]), url: url})
	}
	return scenarioYAML(reqs), nil
}

func methodToken(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < 'A' || (r > 'Z' && r < 'a') || r > 'z' {
			return false
		}
	}
	return true
}

func scenarioYAML(reqs []httpReq) string {
	var b strings.Builder
	b.WriteString("name: imported\n")
	b.WriteString("seed: 1\n")
	b.WriteString("hardEnd: 30s\n")
	b.WriteString("allowHosts: [127.0.0.1]\n")
	b.WriteString("scenarios:\n")
	b.WriteString("  - name: imported\n")
	b.WriteString("    workload: constant:1/s\n")
	b.WriteString("    overload: Drop\n")
	b.WriteString("    slots: 1\n")
	b.WriteString("    inFlight: 4\n")
	b.WriteString("    steps:\n")
	for i, r := range reqs {
		fmt.Fprintf(&b, "      - name: step%d\n", i+1)
		b.WriteString("        op: http\n")
		fmt.Fprintf(&b, "        kind: %s\n", r.kind)
		fmt.Fprintf(&b, "        url: %s\n", yamlScalar(r.url))
		b.WriteString("        timeout: 2s\n")
	}
	b.WriteString("      - end: true\n")
	return b.String()
}

func yamlScalar(s string) string {
	if s == "" || strings.ContainsAny(s, " \t#\"'{}[]|>!&*?") || strings.Contains(s, ": ") {
		return strconvQuote(s)
	}
	return s
}

func strconvQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteRune(r)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}
