package compiler

import (
	"encoding/json"
	"fmt"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// workloadRe matches constant:N/s, poisson:N/s, ramp:A-B/s, closed:N,
// with an optional ,weight=N suffix. The whole token is preserved on the plan.
var workloadRe = regexp.MustCompile(`^(constant:\d+/s|poisson:\d+/s|ramp:\d+-\d+/s|closed:\d+)(,weight=\d+)?$`)

// validWorkload also accepts the staged ("stages:...") and closed-loop
// ("vus:N[,think=DUR][,rampUp=DUR]", "vustages:...") forms. Every form must
// also parse in the scheduler, which refuses zero rates, zero weights and
// counts that overflow.
func validWorkload(s string) bool {
	if !workloadRe.MatchString(s) && !strings.HasPrefix(s, "stages:") && !strings.HasPrefix(s, "vus:") && !strings.HasPrefix(s, "vustages:") {
		return false
	}
	return scheduler.ValidateWorkload(s) == nil
}

func validOverload(s string) bool {
	switch s {
	case "Drop", "Queue", "Abort":
		return true
	default:
		return false
	}
}

// durationNanos parses a duration string (3s, 10ms) or an integer nanosecond count.
func durationNanos(n *yNode) (int64, bool) {
	if n == nil {
		return 0, false
	}
	switch n.kind {
	case yInt:
		if n.neg || n.huge || n.uintV > uint64(math.MaxInt64) {
			return 0, false
		}
		return int64(n.uintV), true
	case yString:
		s := strings.TrimSpace(n.strV)
		if s == "" {
			return 0, false
		}
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			if i < 0 {
				return 0, false
			}
			return i, true
		}
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			return 0, false
		}
		return d.Nanoseconds(), true
	default:
		return 0, false
	}
}

type slotRef struct {
	index    uint32
	overflow bool
}

// rewriteSlots rewrites authoring identifiers slot0, slot1, ... into slots[0], slots[1], ...
// Identifiers inside strings and comments, and selectors after '.', are left alone.
func rewriteSlots(src string, vars *varTable) (string, []slotRef) {
	var b strings.Builder
	b.Grow(len(src) + 8)
	var refs []slotRef
	i := 0
	for i < len(src) {
		r, w := utf8.DecodeRuneInString(src[i:])
		if r == '"' || r == '\'' {
			j := skipCELString(src, i)
			b.WriteString(src[i:j])
			i = j
			continue
		}
		if r == '/' && i+1 < len(src) && src[i+1] == '/' {
			j := i
			for j < len(src) && src[j] != '\n' {
				j++
			}
			b.WriteString(src[i:j])
			i = j
			continue
		}
		if isIdentStart(r) {
			j := i + w
			for j < len(src) {
				rr, ww := utf8.DecodeRuneInString(src[j:])
				if !isIdentPart(rr) {
					break
				}
				j += ww
			}
			ident := src[i:j]
			// A raw string prefix (r, R, or after b) ends with no escapes.
			if j < len(src) && (src[j] == '"' || src[j] == '\'') && isRawPrefix(ident) {
				k := skipCELRawString(src, j)
				b.WriteString(src[i:k])
				i = k
				continue
			}
			prevDot := i > 0 && src[i-1] == '.'
			if !prevDot && !callFollows(src, j) {
				if idx, ok := vars.lookup(ident); ok {
					refs = append(refs, slotRef{index: idx})
					fmt.Fprintf(&b, "slots[%d]", idx)
					i = j
					continue
				}
			}
			if !prevDot {
				if ref, ok := parseSlotIdent(ident); ok {
					refs = append(refs, ref)
					if !ref.overflow {
						fmt.Fprintf(&b, "slots[%d]", ref.index)
					} else {
						b.WriteString(ident)
					}
					i = j
					continue
				}
			}
			b.WriteString(ident)
			i = j
			continue
		}
		b.WriteString(src[i : i+w])
		i += w
	}
	return b.String(), refs
}

func parseSlotIdent(id string) (slotRef, bool) {
	if !strings.HasPrefix(id, "slot") {
		return slotRef{}, false
	}
	rest := id[len("slot"):]
	if rest == "" {
		return slotRef{}, false
	}
	for _, c := range rest {
		if c < '0' || c > '9' {
			return slotRef{}, false
		}
	}
	n, err := strconv.ParseUint(rest, 10, 32)
	if err != nil {
		return slotRef{overflow: true}, true
	}
	return slotRef{index: uint32(n)}, true
}

func skipCELString(src string, i int) int {
	q := src[i]
	if i+2 < len(src) && src[i+1] == q && src[i+2] == q {
		end := strings.Index(src[i+3:], strings.Repeat(string(q), 3))
		if end < 0 {
			return len(src)
		}
		return i + 3 + end + 3
	}
	i++
	for i < len(src) {
		if src[i] == '\\' {
			i += 2
			continue
		}
		if src[i] == q {
			return i + 1
		}
		i++
	}
	return len(src)
}

func isRawPrefix(id string) bool {
	switch id {
	case "r", "R", "br", "bR", "Br", "BR":
		return true
	}
	return false
}

// skipCELRawString returns the index after the raw string literal whose
// opening quote is at i. A backslash is literal text in a raw string.
func skipCELRawString(src string, i int) int {
	q := src[i]
	if i+2 < len(src) && src[i+1] == q && src[i+2] == q {
		end := strings.Index(src[i+3:], strings.Repeat(string(q), 3))
		if end < 0 {
			return len(src)
		}
		return i + 3 + end + 3
	}
	end := strings.IndexByte(src[i+1:], q)
	if end < 0 {
		return len(src)
	}
	return i + 1 + end + 1
}

func isIdentStart(r rune) bool {
	return r == '_' || unicode.IsLetter(r)
}

func isIdentPart(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func isPlainIdent(s string) bool {
	if s == "" {
		return false
	}
	r, w := utf8.DecodeRuneInString(s)
	if !isIdentStart(r) {
		return false
	}
	for _, rr := range s[w:] {
		if !isIdentPart(rr) {
			return false
		}
	}
	return true
}

func (b *builder) compileExpr(src string, slots uint32, n *yNode, field string) (uint32, bool) {
	rewritten, refs := rewriteSlots(src, b.vars)
	bad := false
	for _, ref := range refs {
		if ref.overflow || ref.index >= slots {
			shown := uint64(ref.index)
			if ref.overflow {
				shown = uint64(slots) + 1
			}
			b.diagf(n, "PF018", field, "slot index %d >= slots %d", shown, slots)
			bad = true
		}
	}
	ast, err := b.env.Compile(rewritten)
	if err != nil {
		if !bad {
			msg := firstLine(err.Error())
			if strings.Contains(err.Error(), "undeclared reference") {
				b.diagf(n, "PF001", field, "%s", msg)
			} else {
				b.diagf(n, "PF010", field, "%s", msg)
			}
		}
		return 0, false
	}
	if bad {
		return 0, false
	}
	rt := "dyn"
	if ast != nil && ast.OutputType() != nil {
		rt = ast.OutputType().String()
	}
	// Ids are 1-based. Zero is unset so a SET can use a template instead of an expression.
	id := uint32(len(b.plan.Expressions)) + 1
	b.plan.Expressions = append(b.plan.Expressions, &planv0.Expression{Cel: rewritten, ResultType: rt})
	return id, true
}

func firstLine(s string) string {
	if before, _, ok := strings.Cut(s, "\n"); ok {
		return strings.TrimSpace(before)
	}
	return strings.TrimSpace(s)
}

func (b *builder) addLiteralTemplate(text string) uint32 {
	id := uint32(len(b.plan.Templates))
	b.plan.Templates = append(b.plan.Templates, &planv0.Template{
		Segments: []*planv0.TemplateSegment{literalSegment(text)},
	})
	return id
}

func literalSegment(text string) *planv0.TemplateSegment {
	return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Literal{Literal: []byte(text)}}
}

func slotSegment(slot uint32) *planv0.TemplateSegment {
	return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Slot{Slot: slot}}
}

// splitTemplate splits url on {{N}} / {{slotN}} spans. Non-slot substitutions are diagnostics.
// An empty url still yields a template so template_id can be set.
func (b *builder) splitTemplate(raw string, slots uint32, n *yNode, field string) uint32 {
	segs := b.templateSegments(raw, slots, n, field, false)
	id := uint32(len(b.plan.Templates))
	b.plan.Templates = append(b.plan.Templates, &planv0.Template{Segments: segs})
	return id
}

// templateSegments splits raw on {{N}} / {{slotN}} spans; {{"text"}} is
// literal text, so {{"{{"}} writes a literal "{{". With jsonEscape,
// literals are escaped for the inside of a JSON string and slot segments
// are marked so the interpreter escapes their values too.
func (b *builder) templateSegments(raw string, slots uint32, n *yNode, field string, jsonEscape bool) []*planv0.TemplateSegment {
	var segs []*planv0.TemplateSegment
	lit := func(s string) *planv0.TemplateSegment {
		if jsonEscape {
			s = jsonInner(s)
		}
		return literalSegment(s)
	}
	rest := raw
	for {
		i := strings.Index(rest, "{{")
		if i < 0 {
			if rest != "" {
				segs = append(segs, lit(rest))
			}
			break
		}
		if i > 0 {
			segs = append(segs, lit(rest[:i]))
		}
		jrel := strings.Index(rest[i+2:], "}}")
		if jrel < 0 {
			b.diagf(n, "PF009", field, "unclosed template substitution")
			break
		}
		inner := strings.TrimSpace(rest[i+2 : i+2+jrel])
		rest = rest[i+2+jrel+2:]
		// {{"text"}} is literal text: the way to write a literal "{{",
		// as {{"{{"}}, in a URL, header or body.
		if strings.HasPrefix(inner, `"`) {
			text, err := strconv.Unquote(inner)
			if err != nil {
				b.diagf(n, "PF009", field, "bad quoted literal %s in template", inner)
				continue
			}
			if text != "" {
				segs = append(segs, lit(text))
			}
			continue
		}
		b.appendTemplateSlot(inner, slots, n, field, &segs)
	}
	if jsonEscape {
		for _, sg := range segs {
			switch sg.GetPart().(type) {
			case *planv0.TemplateSegment_Slot, *planv0.TemplateSegment_Secret:
				sg.JsonEscape = true
			}
		}
	}
	return segs
}

// jsonInner is s encoded as a JSON string, without the surrounding quotes.
func jsonInner(s string) string {
	raw, _ := json.Marshal(s)
	return string(raw[1 : len(raw)-1])
}

func (b *builder) appendTemplateSlot(inner string, slots uint32, n *yNode, field string, segs *[]*planv0.TemplateSegment) {
	if inner == "" {
		b.diagf(n, "PF009", field, "empty template substitution")
		return
	}
	if name, ok := strings.CutPrefix(inner, "secret."); ok {
		uri, declared := b.secrets[name]
		if !declared {
			b.diagf(n, "PF011", field, "secret %q is not declared under secrets: (add secret://env/%s or secret://file/%s)", name, name, name)
			return
		}
		*segs = append(*segs, &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Secret{Secret: uri}})
		return
	}
	if idx, ok := b.vars.lookup(inner); ok {
		if idx >= slots {
			b.diagf(n, "PF018", field, "slot index %d >= slots %d", idx, slots)
			return
		}
		*segs = append(*segs, slotSegment(idx))
		return
	}
	if idx, overflow, ok := numericSlot(inner); ok {
		if overflow || idx >= slots {
			shown := uint64(idx)
			if overflow {
				shown = uint64(math.MaxUint32) + 1
			}
			b.diagf(n, "PF018", field, "slot index %d >= slots %d", shown, slots)
			return
		}
		*segs = append(*segs, slotSegment(idx))
		return
	}
	if ref, ok := parseSlotIdent(inner); ok {
		if ref.overflow || ref.index >= slots {
			shown := uint64(ref.index)
			if ref.overflow {
				shown = uint64(math.MaxUint32) + 1
			}
			b.diagf(n, "PF018", field, "slot index %d >= slots %d", shown, slots)
			return
		}
		*segs = append(*segs, slotSegment(ref.index))
		return
	}
	switch inner {
	case "seed", "shard", "arrival_index", "slots":
		b.diagf(n, "PF009", field, "template substitution %q is not a slot index", inner)
	default:
		if isPlainIdent(inner) {
			b.diagf(n, "PF001", field, "undefined variable %q (declare it under the scenario's vars:, capture it with as:, or name a data column)", inner)
		} else {
			b.diagf(n, "PF009", field, "invalid template substitution %q", inner)
		}
	}
}

func numericSlot(inner string) (uint32, bool, bool) {
	if inner == "" {
		return 0, false, false
	}
	for _, c := range inner {
		if c < '0' || c > '9' {
			return 0, false, false
		}
	}
	n, err := strconv.ParseUint(inner, 10, 32)
	if err != nil {
		return 0, true, true
	}
	return uint32(n), false, true
}

// callFollows reports whether the identifier ending at j is called, as in
// name(...): a function, never a variable.
func callFollows(src string, j int) bool {
	for j < len(src) && (src[j] == ' ' || src[j] == '\t') {
		j++
	}
	return j < len(src) && src[j] == '('
}
