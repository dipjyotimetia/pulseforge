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

// Vegeta parses Vegeta's HTTP target format: "METHOD url" lines, each
// followed by optional "Name: value" header lines and an "@path" body line.
// Blank lines and # comments are skipped. Bodies are not read; use
// VegetaWith to load them.
func Vegeta(text string) (string, error) {
	return VegetaWith(text, VegetaOptions{})
}

// VegetaOptions tunes Vegeta import.
type VegetaOptions struct {
	// ReadBody loads an "@path" body. Nil leaves bodies out, with a note.
	ReadBody func(path string) ([]byte, error)
}

// VegetaWith is Vegeta with bodies loaded through opts.ReadBody.
func VegetaWith(text string, opts VegetaOptions) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("vegeta: empty input")
	}
	var reqs []Request
	var notes []string
	for i, raw := range strings.Split(text, "\n") {
		lineNo := i + 1
		line := strings.TrimSpace(strings.TrimRight(raw, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if path, ok := strings.CutPrefix(line, "@"); ok {
			if len(reqs) == 0 {
				return "", fmt.Errorf("vegeta line %d: body before any target", lineNo)
			}
			r := &reqs[len(reqs)-1]
			if opts.ReadBody == nil {
				notes = append(notes, fmt.Sprintf("body file %s of step %d not read", path, len(reqs)))
				continue
			}
			body, err := opts.ReadBody(path)
			if err != nil {
				return "", fmt.Errorf("vegeta line %d: %w", lineNo, err)
			}
			r.Body = string(body)
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 2 && methodToken(fields[0]) && strings.Contains(fields[1], "://") {
			reqs = append(reqs, Request{Method: strings.ToUpper(fields[0]), URL: fields[1]})
			continue
		}
		if name, value, ok := strings.Cut(line, ":"); ok && len(reqs) > 0 && headerName(name) {
			r := &reqs[len(reqs)-1]
			r.Headers = append(r.Headers, [2]string{strings.TrimSpace(name), strings.TrimSpace(value)})
			continue
		}
		return "", fmt.Errorf("vegeta line %d: expected METHOD url, a Header: value line or @body", lineNo)
	}
	if len(reqs) == 0 {
		return "", fmt.Errorf("vegeta: no requests")
	}
	doc := simpleDoc("", 0)
	doc.Scenarios[0].Requests = reqs
	for _, n := range notes {
		doc.Notes = append(doc.Notes, "not imported: "+n)
	}
	return doc.YAML(), nil
}

// headerName reports whether s is an HTTP header name (an RFC 9110 token).
func headerName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r <= ' ' || r >= 0x7f || strings.ContainsRune("\"(),/:;<=>?@[\\]{}", r) {
			return false
		}
	}
	return true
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
	{regexp.MustCompile(`\bhttp\.(?:batch|asyncRequest)\s*\(`), "http.batch/http.asyncRequest calls: only single requests are imported"},
	{regexp.MustCompile(`\bscenarios\s*:`), "scenarios/executors: set workload by hand"},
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
		out = append([]string{"Imported from k6: requests (URL, method, headers, body), res.json() captures and the vus/duration/stages options are translated."}, out...)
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

func simpleDoc(workload string, hard time.Duration) Doc {
	return Doc{Name: "imported", HardEnd: hard, Scenarios: []Scenario{{Name: "imported", Workload: workload}}}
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
	return jsonString(s)
}

// jsonString quotes s as JSON (a valid YAML double-quoted scalar), leaving
// <, > and & as they are.
func jsonString(s string) string {
	var buf strings.Builder
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}
