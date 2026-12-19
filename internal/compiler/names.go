package compiler

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Named variables are an authoring layer over slots. A scenario can refer
// to a value by name instead of by slot number:
//
//   - data source columns by their header (csv), first-line keys (jsonl)
//     or "n" (generator), in the slots the runtime fills them into;
//   - names listed under the scenario's vars:;
//   - names introduced by a capture's `as:` or a set's `var:`.
//
// Names resolve to slot indexes at compile time, in templates ({{token}})
// and CEL expressions (token != ""), so the plan, its digest and the wire
// are exactly what the equivalent slot-numbered YAML produces.

// varTable maps a variable name to its slot, for the scenario being built.
type varTable struct {
	slot map[string]uint32
	// ambiguous holds data column names that more than one source uses.
	ambiguous map[string]bool
}

func (v *varTable) lookup(name string) (uint32, bool) {
	if v == nil || v.ambiguous[name] {
		return 0, false
	}
	s, ok := v.slot[name]
	return s, ok
}

// reservedNames cannot be variable names: CEL keywords and literals, the
// built-in expression variables, and the template prefixes.
var reservedNames = map[string]bool{
	"true": true, "false": true, "null": true, "in": true,
	"as": true, "break": true, "const": true, "continue": true, "else": true,
	"for": true, "function": true, "if": true, "import": true, "let": true,
	"loop": true, "package": true, "namespace": true, "return": true,
	"var": true, "void": true, "while": true,
	"seed": true, "shard": true, "arrival_index": true, "slots": true,
	"secret": true,
}

func validVarName(s string) bool {
	if !isPlainIdent(s) || reservedNames[s] {
		return false
	}
	if _, ok := parseSlotIdent(s); ok {
		return false
	}
	return true
}

// dataColumns lists every data source's column names in slot order. It
// reads the files' headers relative to the root scenario's directory.
func (b *builder) dataColumns(doc *yNode) []string {
	n := doc.get("dataSources")
	if n == nil || n.kind != ySeq {
		return nil
	}
	base := filepath.Dir(b.rootFile)
	var root *os.Root
	var relBase string
	if b.dataRoot != "" {
		r, err := os.OpenRoot(b.dataRoot)
		rel, rerr := filepath.Rel(b.dataRoot, base)
		if err != nil || rerr != nil || !filepath.IsLocal(rel) && rel != "." {
			b.diagf(n, "PF009", "dataSources", "data files cannot be read: the scenario is outside the plan's directory")
			if r != nil {
				r.Close()
			}
			return nil
		}
		defer r.Close()
		root, relBase = r, rel
	}
	var cols []string
	for _, item := range n.items {
		if item == nil || item.kind != yMap {
			continue
		}
		loc, _ := item.get("location").str()
		format, _ := item.get("format").str()
		if format == "allow" {
			continue
		}
		ds := &planv0.DataSource{Location: loc, Format: format}
		if root == nil {
			cols = append(cols, data.ColumnNames(ds, base)...)
			continue
		}
		if f := strings.TrimSpace(format); f == "csv" || f == "jsonl" {
			if rel := filepath.Join(relBase, loc); filepath.IsAbs(loc) || !filepath.IsLocal(rel) {
				b.diagf(item.get("location"), "PF009", "dataSources.location", "%q must be a relative path inside the plan's files", loc)
				continue
			}
		}
		cols = append(cols, data.ColumnNamesIn(ds, root, relBase)...)
	}
	return cols
}

// scenarioVars builds the variable table for one scenario and returns the
// slot count the scenario needs: at least explicit, and enough for every
// declared name and every data column a step refers to by name.
func (b *builder) scenarioVars(item *yNode, field string, explicit uint32) (*varTable, uint32) {
	vt := &varTable{slot: map[string]uint32{}, ambiguous: map[string]bool{}}
	for i, c := range b.dataCols {
		if !validVarName(c) {
			continue
		}
		if _, dup := vt.slot[c]; dup {
			vt.ambiguous[c] = true
			continue
		}
		vt.slot[c] = uint32(i)
	}
	next := uint32(len(b.dataCols))
	declared := false
	declare := func(name string, n *yNode, f string) {
		if !validVarName(name) {
			b.diagf(n, "PF009", f, "%q is not a valid variable name (letters, digits and _, not a CEL keyword, slotN, seed, shard, arrival_index or secret)", name)
			return
		}
		if _, ok := vt.slot[name]; ok && !vt.ambiguous[name] && vt.slot[name] >= uint32(len(b.dataCols)) {
			return // declared twice in this scenario: same slot
		}
		if int(next) < len(b.dataCols) {
			next = uint32(len(b.dataCols))
		}
		delete(vt.ambiguous, name)
		vt.slot[name] = next
		next++
		declared = true
	}
	if vn := item.get("vars"); vn != nil {
		if vn.kind != ySeq {
			b.diagf(vn, "PF009", field+".vars", "vars must be a list of names")
		} else {
			for j, v := range vn.items {
				s, ok := v.str()
				if !ok {
					b.diagf(v, "PF009", fmt.Sprintf("%s.vars[%d]", field, j), "variable name must be a string")
					continue
				}
				declare(s, v, fmt.Sprintf("%s.vars[%d]", field, j))
			}
		}
	}
	walkStepNodes(item.get("steps"), func(st *yNode) {
		if set := st.get("set"); set != nil {
			if v := set.get("var"); v != nil {
				if s, ok := v.str(); ok {
					declare(s, v, field+".set.var")
				}
			}
		}
		if c := st.get("captures"); c != nil && c.kind == ySeq {
			for _, cp := range c.items {
				if a := cp.get("as"); a != nil {
					if s, ok := a.str(); ok {
						declare(s, a, field+".captures.as")
					}
				}
			}
		}
	})
	slots := explicit
	if declared && next > slots {
		slots = next
	}
	// Data columns referred to by name need their slots to exist.
	if len(b.dataCols) > 0 {
		used := map[string]bool{}
		walkStrings(item.get("steps"), func(s string) { collectNames(s, used) })
		for name := range used {
			if idx, ok := vt.lookup(name); ok && idx+1 > slots {
				slots = idx + 1
			}
		}
	}
	return vt, slots
}

// walkStepNodes calls fn for every step mapping under steps, including the
// steps nested in loop, if/then/else.
func walkStepNodes(steps *yNode, fn func(*yNode)) {
	if steps == nil || steps.kind != ySeq {
		return
	}
	for _, st := range steps.items {
		if st == nil || st.kind != yMap {
			continue
		}
		fn(st)
		if l := st.get("loop"); l != nil {
			walkStepNodes(l.get("steps"), fn)
		}
		if st.get("if") != nil {
			walkStepNodes(st.get("then"), fn)
			walkStepNodes(st.get("else"), fn)
		}
	}
}

// walkStrings calls fn for every string scalar under n.
func walkStrings(n *yNode, fn func(string)) {
	if n == nil {
		return
	}
	switch n.kind {
	case yString:
		fn(n.strV)
	case ySeq:
		for _, it := range n.items {
			walkStrings(it, fn)
		}
	case yMap:
		for _, k := range n.keys {
			walkStrings(n.vals[k], fn)
		}
	}
}

// collectNames adds to used every plain identifier in s outside quoted
// strings, plus every {{name}} template substitution. It over-approximates
// (a URL path segment counts), which only affects the slot count.
func collectNames(s string, used map[string]bool) {
	rest := s
	for {
		i := strings.Index(rest, "{{")
		if i < 0 {
			break
		}
		j := strings.Index(rest[i+2:], "}}")
		if j < 0 {
			break
		}
		used[strings.TrimSpace(rest[i+2:i+2+j])] = true
		rest = rest[i+2+j+2:]
	}
	i := 0
	for i < len(s) {
		r, w := utf8.DecodeRuneInString(s[i:])
		if r == '"' || r == '\'' {
			i = skipCELString(s, i)
			continue
		}
		if isIdentStart(r) {
			j := i + w
			for j < len(s) {
				rr, ww := utf8.DecodeRuneInString(s[j:])
				if !isIdentPart(rr) {
					break
				}
				j += ww
			}
			used[s[i:j]] = true
			i = j
			continue
		}
		i += w
	}
}

// implicitEnd reports whether a scenario's top-level steps need an END
// appended: they do unless the last one already ends or jumps away.
func implicitEnd(steps *yNode) bool {
	if steps == nil || steps.kind != ySeq || len(steps.items) == 0 {
		return false
	}
	last := steps.items[len(steps.items)-1]
	if last == nil || last.kind != yMap {
		return false
	}
	for _, k := range []string{"end", "jump"} {
		if last.get(k) != nil {
			return false
		}
	}
	return true
}

// emitIf lowers {if: EXPR, then: [...], else: [...]} to
//
//	JUMP_IF !(EXPR) -> else      (or -> after, with no else)
//	then steps
//	JUMP -> after                (only with else)
//	else steps
//
// with jump targets set by index, so no step names are invented.
func (b *builder) emitIf(n *yNode, field, name string, slots uint32) {
	cond := n.get("if")
	es, ok := cond.str()
	if !ok {
		b.diagf(cond, "PF009", field+".if", "if must be a CEL expression string")
		return
	}
	thenN, elseN := n.get("then"), n.get("else")
	if thenN == nil || thenN.kind != ySeq || len(thenN.items) == 0 {
		b.diagf(n, "PF009", field+".then", "if requires a non-empty then: list of steps")
		return
	}
	if elseN != nil && (elseN.kind != ySeq || len(elseN.items) == 0) {
		b.diagf(elseN, "PF009", field+".else", "else must be a non-empty list of steps")
		return
	}
	st := &planv0.Step{Opcode: planv0.Opcode_JUMP_IF}
	if id, ok := b.compileExpr("!("+es+")", slots, cond, field+".if"); ok {
		st.ExprId = id
	}
	jumpIdx := b.addStep(st, n, field, name)
	for i, s := range thenN.items {
		b.emitStep(s, fmt.Sprintf("%s.then[%d]", field, i), slots)
	}
	if elseN == nil {
		b.emitted[jumpIdx].step.TargetStep = uint32(len(b.emitted))
		return
	}
	skip := b.addStep(&planv0.Step{Opcode: planv0.Opcode_JUMP}, n, field, "")
	b.emitted[jumpIdx].step.TargetStep = uint32(len(b.emitted))
	for i, s := range elseN.items {
		b.emitStep(s, fmt.Sprintf("%s.else[%d]", field, i), slots)
	}
	b.emitted[skip].step.TargetStep = uint32(len(b.emitted))
}

// thresholdStepMetric resolves a threshold's scenario: and step: (and
// optional measure:) to a metric index, adding the metric when no entry
// under metrics: matches.
func (b *builder) thresholdStepMetric(item *yNode, field string) (uint32, bool) {
	scen, _ := item.get("scenario").str()
	step, ok := item.get("step").str()
	if !ok || step == "" {
		b.diagf(item.get("step"), "PF009", field+".step", "step must be a step name (scenario/step, or with scenario:)")
		return 0, false
	}
	if scen == "" {
		if s, st, found := strings.Cut(step, "/"); found {
			scen, step = s, st
		} else if len(b.scenarioNames) == 1 {
			scen = b.scenarioNames[0]
		} else {
			b.diagf(item.get("step"), "PF009", field+".step", "step %q needs its scenario: write scenario/step or add scenario:", step)
			return 0, false
		}
	}
	measure := "latency_nano"
	if mn := item.get("measure"); mn != nil {
		m, ok := mn.str()
		if !ok || !knownMeasure(m) {
			b.diagf(mn, "PF009", field+".measure", "unknown measure")
			return 0, false
		}
		measure = m
	}
	if !slices.Contains(b.scenarioNames, scen) {
		b.diagf(item, "PF009", field+".scenario", "unknown scenario %q", scen)
		return 0, false
	}
	if _, ok := b.stepByName[[2]string{scen, step}]; !ok {
		b.diagf(item.get("step"), "PF009", field+".step", "scenario %q has no step named %q", scen, step)
		return 0, false
	}
	for i, m := range b.plan.Metrics {
		if m.GetScenario() == scen && m.GetStep() == step && m.GetMeasure() == measure {
			return uint32(i), true
		}
	}
	b.plan.Metrics = append(b.plan.Metrics, &planv0.MetricDef{Scenario: scen, Step: step, Measure: measure})
	if idx := b.stepByName[[2]string{scen, step}]; idx < len(b.emitted) {
		if st := b.emitted[idx].step; st != nil && st.MetricId == 0 {
			st.MetricId = uint32(len(b.plan.Metrics))
		}
	}
	return uint32(len(b.plan.Metrics) - 1), true
}

// expandThresholdShorthand rewrites {step: s, p99: "<250ms"} into
// {step: s, statistic: p99, comparison: lt, limit: 250ms}. It returns item
// unchanged when no statistic key is used, and nil after reporting a
// malformed shorthand.
func (b *builder) expandThresholdShorthand(item *yNode, field string) *yNode {
	var stat string
	for _, k := range item.keys {
		if slices.Contains(verdict.Statistics, k) {
			if stat != "" {
				b.diagf(item.vals[k], "PF009", field+"."+k, "one statistic per threshold: %s and %s are both set", stat, k)
				return nil
			}
			stat = k
		}
	}
	if stat == "" {
		return item
	}
	for _, k := range []string{"statistic", "comparison", "limit"} {
		if item.get(k) != nil {
			b.diagf(item.vals[k], "PF009", field+"."+k, "%s: \"<limit\" already sets %s; drop %s", stat, k, k)
			return nil
		}
	}
	vn := item.vals[stat]
	raw, ok := literalText(vn)
	if !ok {
		b.diagf(vn, "PF009", field+"."+stat, "%s needs a comparison and limit such as \"<250ms\" or \">=99%%\"", stat)
		return nil
	}
	raw = strings.TrimSpace(raw)
	var cmp string
	for _, op := range []struct{ sym, name string }{{"<=", "lte"}, {">=", "gte"}, {"<", "lt"}, {">", "gt"}} {
		if rest, found := strings.CutPrefix(raw, op.sym); found {
			cmp, raw = op.name, strings.TrimSpace(rest)
			break
		}
	}
	if cmp == "" || raw == "" {
		b.diagf(vn, "PF009", field+"."+stat, "%s needs a comparison and limit such as \"<250ms\" or \">=99%%\"", stat)
		return nil
	}
	out := &yNode{kind: yMap, file: item.file, line: item.line, col: item.col, vals: map[string]*yNode{}}
	for _, k := range item.keys {
		if k == stat {
			continue
		}
		out.keys = append(out.keys, k)
		out.vals[k] = item.vals[k]
	}
	str := func(v string) *yNode {
		return &yNode{kind: yString, strV: v, file: vn.file, line: vn.line, col: vn.col}
	}
	for k, v := range map[string]string{"statistic": stat, "comparison": cmp, "limit": raw} {
		out.keys = append(out.keys, k)
		out.vals[k] = str(v)
	}
	return out
}
