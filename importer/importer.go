// Package importer turns Vegeta targets, simple k6 scripts, HAR captures and
// JMeter test plans into PulseForge scenario YAML.
package importer

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var k6Call = regexp.MustCompile("http\\.(get|post|put|patch|del)\\(\\s*[\"'`]([^\"'`]*)[\"'`]")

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

// K6 finds http.get/post/put/patch/del("url" ...) calls and emits one step
// each. Options "vus: N" and "duration: '30s'" become closed-loop users and
// the hard end; anything else in the script is not translated.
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
		kind := strings.ToLower(m[1])
		if kind == "del" {
			kind = "delete"
		}
		reqs = append(reqs, httpReq{kind: kind, url: url})
	}
	workload, hard := k6Options(text)
	return simpleDoc(reqs, workload, hard).YAML(), nil
}

var (
	k6VUs      = regexp.MustCompile(`\bvus\s*:\s*(\d+)`)
	k6Duration = regexp.MustCompile("\\bduration\\s*:\\s*['\"`](\\d+(?:ms|s|m|h))['\"`]")
)

// k6Options maps "vus: N" and "duration: '30s'" from a k6 options block onto
// closed-loop users and the hard end.
func k6Options(text string) (string, time.Duration) {
	workload := ""
	if m := k6VUs.FindStringSubmatch(text); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			workload = fmt.Sprintf("vus:%d", n)
		}
	}
	var hard time.Duration
	if m := k6Duration.FindStringSubmatch(text); m != nil {
		hard, _ = time.ParseDuration(m[1])
	}
	return workload, hard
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
	return simpleDoc(reqs, "", 0).YAML()
}

func simpleDoc(reqs []httpReq, workload string, hard time.Duration) Doc {
	sc := Scenario{Name: "imported", Workload: workload}
	for _, r := range reqs {
		sc.Requests = append(sc.Requests, Request{Method: r.kind, URL: r.url})
	}
	return Doc{Name: "imported", HardEnd: hard, Scenarios: []Scenario{sc}}
}

var plainScalar = regexp.MustCompile(`^[A-Za-z0-9_./][A-Za-z0-9_./:?=&%+~@-]*$`)

// yamlScalar leaves plain-safe text bare and double-quotes the rest (a JSON
// string is a valid YAML double-quoted scalar).
func yamlScalar(s string) string {
	plain := plainScalar.MatchString(s) && !strings.HasSuffix(s, ":")
	switch strings.ToLower(s) {
	case "true", "false", "yes", "no", "on", "off", "null", "y", "n", "~":
		plain = false
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		plain = false
	}
	if plain {
		return s
	}
	raw, _ := json.Marshal(s)
	return string(raw)
}
