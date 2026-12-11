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
	doc := simpleDoc(reqs, workload, hard)
	doc.Notes = append(doc.Notes, k6Notes(text)...)
	return doc.YAML(), nil
}

// k6Untranslated names script features the k6 import does not carry over,
// so the output says what to port by hand.
var k6Untranslated = []struct {
	re   *regexp.Regexp
	note string
}{
	{regexp.MustCompile(`\bcheck\s*\(`), "check() calls: add expectStatus or assert steps"},
	{regexp.MustCompile(`\bthresholds\s*:`), "thresholds: add metrics and thresholds"},
	{regexp.MustCompile(`\bsleep\s*\(`), "sleep() calls: add pause steps or think time"},
	{regexp.MustCompile(`\bhttp\.(?:batch|request|asyncRequest)\s*\(`), "http.batch/http.request calls: only http.get/post/put/patch/del are imported"},
	{regexp.MustCompile(`\bscenarios\s*:`), "scenarios/executors: set workload by hand"},
	{regexp.MustCompile(`\bhttp\.(?:post|put|patch)\s*\([^,)]*,`), "request bodies and params (headers, tags): add body and headers to the steps"},
	{regexp.MustCompile(`\b__ENV\b`), "__ENV variables"},
	{regexp.MustCompile(`\bopen\s*\(|SharedArray`), "data files (open/SharedArray): add a dataSources entry"},
}

func k6Notes(text string) []string {
	var out []string
	for _, u := range k6Untranslated {
		if u.re.MatchString(text) {
			out = append(out, "not imported: "+u.note)
		}
	}
	if len(out) > 0 {
		out = append([]string{"Imported from k6: only the request URLs, methods and the vus/duration/stages options are translated."}, out...)
	}
	return out
}

var (
	k6OptionsStart = regexp.MustCompile(`export\s+(?:const|let|var)\s+options\s*=\s*\{`)
	k6VUs          = regexp.MustCompile(`\bvus\s*:\s*(\d+)`)
	k6DurationText = "['\"`]((?:\\d+(?:\\.\\d+)?(?:ms|s|m|h))+)['\"`]"
	k6Duration     = regexp.MustCompile(`\bduration\s*:\s*` + k6DurationText)
	k6Stages       = regexp.MustCompile(`\bstages\s*:\s*\[([^\]]*)\]`)
	k6Stage        = regexp.MustCompile(`\{[^}]*\}`)
	k6Target       = regexp.MustCompile(`\btarget\s*:\s*(\d+)`)
)

// k6Options maps a k6 options block onto pulseforge: "vus: N" becomes N
// closed-loop users, "stages: [...]" a user target that follows the
// stages (k6's ramping-vus shortcut, starting from vus or 1), and
// "duration" (or the stages' total) the hard end. Text outside the
// exported options object is ignored, so a duration elsewhere in the
// script is not taken for the test length.
func k6Options(text string) (string, time.Duration) {
	opts := k6OptionsBlock(text)
	if opts == "" {
		return "", 0
	}
	startVUs := 0
	if m := k6VUs.FindStringSubmatch(k6Stages.ReplaceAllString(opts, "")); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			startVUs = n
		}
	}
	if sm := k6Stages.FindStringSubmatch(opts); sm != nil {
		start := startVUs
		if start == 0 {
			start = 1
		}
		parts := []string{fmt.Sprintf("vustages:%d", start)}
		var total time.Duration
		for _, st := range k6Stage.FindAllString(sm[1], -1) {
			dm := k6Duration.FindStringSubmatch(st)
			tm := k6Target.FindStringSubmatch(st)
			if dm == nil || tm == nil {
				continue
			}
			d, err := time.ParseDuration(dm[1])
			if err != nil || d <= 0 {
				continue
			}
			total += d
			parts = append(parts, fmtDuration(d)+":"+tm[1])
		}
		if len(parts) > 1 {
			return strings.Join(parts, ","), total
		}
	}
	workload := ""
	if startVUs > 0 {
		workload = fmt.Sprintf("vus:%d", startVUs)
	}
	var hard time.Duration
	if m := k6Duration.FindStringSubmatch(k6Stages.ReplaceAllString(opts, "")); m != nil {
		hard, _ = time.ParseDuration(m[1])
	}
	return workload, hard
}

// k6OptionsBlock returns the body of `export const options = {...}`, with
// braces matched, or "" when the script has none.
func k6OptionsBlock(text string) string {
	loc := k6OptionsStart.FindStringIndex(text)
	if loc == nil {
		return ""
	}
	depth := 0
	for k := loc[1] - 1; k < len(text); k++ {
		switch text[k] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return text[loc[1]:k]
			}
		}
	}
	return ""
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
// string is a valid YAML double-quoted scalar). Text must start with a
// letter, '/' or '_' to stay bare: YAML reads 0x1F, 0o17, .inf and .nan as
// numbers, which ParseFloat does not all recognise.
func yamlScalar(s string) string {
	plain := plainScalar.MatchString(s) && !strings.HasSuffix(s, ":")
	if plain {
		c := s[0]
		plain = c == '/' || c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
	}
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
