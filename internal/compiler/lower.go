package compiler

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/dipjyotimetia/typhon/contracts"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	pfcel "github.com/dipjyotimetia/typhon/internal/cel"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

type builder struct {
	// unboundMetric holds metrics that name no step, by index.
	unboundMetric map[int]*yNode
	plan          *planv0.Plan
	env           *pfcel.Env
	diags         []Diagnostic
	rootFile      string
	// dataRoot confines data files (Options.DataRoot); empty reads them
	// from anywhere.
	dataRoot string
	// secrets maps a declared secret's name to its secret:// URI, for
	// {{secret.NAME}} in templates.
	secrets map[string]string
	emitted []emitted
	names   map[string]int
	ranges  []scenRange
	// curScenario is the name of the scenario whose steps are being emitted.
	curScenario string
	// stepByName maps a (scenario, step) name pair to its emitted index, so
	// metrics can be bound to the step they measure.
	stepByName  map[[2]string]int
	cardinality uint32
	// checkNames are the soft checks declared so far (checks.go).
	checkNames map[string]bool
	// scenarioNames are the scenarios' names, in plan order.
	scenarioNames []string
	// sidecars are the adapters the plan declares (adapters.<name>.sidecar),
	// by name, with the kinds it declared for each (nil: any kind).
	sidecars map[string][]string
	// dataCols are the data sources' column names in slot order, and vars
	// the scenario being built's variable table (names.go).
	dataCols []string
	vars     *varTable
}

type emitted struct {
	step        *planv0.Step
	scenario    string
	name        string
	file        string
	line, col   int
	field       string
	targetName  string
	targetField string
	targetNode  *yNode
	unresolved  bool
	// implicit marks the END the compiler appends to a scenario whose
	// steps do not end themselves; it is never reported as unreachable.
	implicit bool
}

type scenRange struct {
	begin, end int
	entry      int
	slots      uint32
}

func (b *builder) diagf(n *yNode, code, field, format string, args ...any) {
	file := b.rootFile
	line, col := 1, 1
	if n != nil {
		if n.file != "" {
			file = n.file
		}
		if n.line > 0 {
			line = n.line
		}
		if n.col > 0 {
			col = n.col
		}
	}
	if field == "" {
		field = "document"
	}
	b.diags = append(b.diags, Diagnostic{
		Code:    code,
		Message: fmt.Sprintf(format, args...),
		File:    file,
		Field:   field,
		Line:    line,
		Column:  col,
	})
}

func build(doc *yNode, env *pfcel.Env, dataRoot string) (*planv0.Plan, []Diagnostic) {
	b := &builder{
		plan:        &planv0.Plan{Header: &planv0.Header{ContractVersion: contracts.Version}},
		env:         env,
		cardinality: 32,
		dataRoot:    dataRoot,
	}
	if doc != nil {
		b.rootFile = doc.file
	}
	if doc == nil || doc.kind == yNull {
		b.diagf(doc, "PF015", "scenarios", "no scenarios")
		return nil, b.diags
	}
	if doc.kind != yMap {
		b.diagf(doc, "PF009", "document", "scenario document must be a mapping")
		return nil, b.diags
	}
	b.unknownKeys(doc, "document", topLevelKeys)
	b.buildHeader(doc)
	b.buildCapabilities(doc)
	// Declared adapters become capabilities before any step resolves its
	// op, so `op: <name>` finds them.
	b.declareSidecars(doc)
	// Secrets are declared before the steps that reference them.
	b.buildSecrets(doc)
	b.dataCols = b.dataColumns(doc)
	b.buildScenarios(doc)
	b.buildMetrics(doc)
	b.buildThresholds(doc)
	b.buildDataSources(doc)
	b.buildHooks(doc)
	b.buildAllowHosts(doc)
	b.buildAdapters(doc)
	if n := labelCombinations(b.plan.Metrics); uint32(n) > b.cardinality {
		b.diagf(doc.get("metrics"), "PF007", "metrics", "%d label combinations exceed label cardinality %d", n, b.cardinality)
	}
	b.measureEveryOp()
	b.buildSLOs(doc)
	b.checkSeriesNames(doc.get("metrics"))
	b.finishSteps()
	b.checkFlow()
	if len(b.diags) > 0 {
		return nil, b.diags
	}
	return b.plan, nil
}

// scenarioKeys are the keys a scenario mapping may hold.
var scenarioKeys = map[string]bool{
	"name": true, "workload": true, "overload": true, "slots": true,
	"inFlight": true, "phases": true, "entry": true, "steps": true,
	"stages": true, "startRate": true, "users": true,
	"gracefulStop": true, "vars": true,
}

var topLevelKeys = map[string]bool{
	"name": true, "seed": true, "hardEnd": true, "includes": true,
	"allowHosts": true, "labelCardinality": true, "capabilities": true,
	"scenarios": true, "metrics": true, "thresholds": true,
	"dataSources": true, "secrets": true, "hooks": true,
	"adapters": true, "slos": true,
}

func (b *builder) unknownKeys(n *yNode, field string, allowed map[string]bool) {
	if n == nil || n.kind != yMap {
		return
	}
	for _, k := range n.keys {
		if allowed[k] {
			continue
		}
		path := k
		if field != "" && field != "document" {
			path = field + "." + k
		}
		b.diagf(n.vals[k], "PF009", path, "unknown field %q", k)
	}
}

// checkPlanName refuses plan names that cannot be used where the name
// goes: it is the fleet run id, a path component of run output, and a field
// of fleet tokens (role:<nonce>|<run>|<exp>:<mac>). So it may not contain
// '/', '\\', '|', ':' or control characters, and may not be "." or "..".
// Spaces are allowed.
func checkPlanName(name string) error {
	if name == "." || name == ".." {
		return fmt.Errorf("plan name %q is not allowed (it is used as a directory name)", name)
	}
	for _, r := range name {
		switch {
		case r == '/' || r == '\\' || r == '|' || r == ':':
			return fmt.Errorf("plan name %q may not contain %q (the name is used as the run id, in file paths and in fleet tokens)", name, r)
		case unicode.IsControl(r):
			return fmt.Errorf("plan name %q may not contain control character %U", name, r)
		}
	}
	return nil
}

func (b *builder) buildHeader(doc *yNode) {
	if n := doc.get("name"); n != nil {
		s, ok := n.str()
		if !ok {
			b.diagf(n, "PF009", "name", "name must be a string")
		} else if err := checkPlanName(s); err != nil {
			b.diagf(n, "PF009", "name", "%v", err)
		} else {
			b.plan.Header.Name = s
		}
	}
	if n := doc.get("seed"); n != nil {
		// Header.Seed is a uint64 and takes the whole range. The CEL
		// "seed" variable is an int64 holding the same 64 bits
		// (int64(seed)), so a seed >= 2^63 reads as negative there.
		v, ok := n.fullUint64()
		if !ok {
			b.diagf(n, "PF009", "seed", "seed must be a non-negative integer")
		} else {
			b.plan.Header.Seed = v
		}
	}
	if n := doc.get("hardEnd"); n != nil {
		d, ok := durationNanos(n)
		if !ok {
			b.diagf(n, "PF009", "hardEnd", "hardEnd must be a duration")
		} else {
			b.plan.Header.HardEndUnixNano = d
		}
	}
	if n := doc.get("labelCardinality"); n != nil {
		v, ok := n.uint32()
		if !ok {
			b.diagf(n, "PF009", "labelCardinality", "labelCardinality must be a non-negative integer")
		} else if v > 0 {
			b.cardinality = v
		}
	}
}

func (b *builder) buildCapabilities(doc *yNode) {
	n := doc.get("capabilities")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "capabilities", "capabilities must be a sequence")
		return
	}
	allowed := map[string]bool{
		"adapter": true, "minContractVersion": true, "operationKinds": true, "imageDigest": true,
	}
	for i, item := range n.items {
		field := fmt.Sprintf("capabilities[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "capability must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		b.plan.Capabilities = append(b.plan.Capabilities, b.lowerCapability(item, field))
	}
}

// lowerCapability lowers one capabilities entry. A field of the wrong type
// is reported and left unset.
func (b *builder) lowerCapability(item *yNode, field string) *planv0.Capability {
	c := &planv0.Capability{}
	if a := item.get("adapter"); a != nil {
		s, ok := a.str()
		if !ok {
			b.diagf(a, "PF009", field+".adapter", "adapter must be a string")
		} else {
			c.Adapter = s
		}
	}
	if a := item.get("minContractVersion"); a != nil {
		s, ok := a.str()
		if !ok {
			b.diagf(a, "PF009", field+".minContractVersion", "minContractVersion must be a string")
		} else {
			c.MinContractVersion = s
		}
	}
	if a := item.get("imageDigest"); a != nil {
		s, ok := a.str()
		if !ok {
			b.diagf(a, "PF009", field+".imageDigest", "imageDigest must be a string")
		} else {
			c.ImageDigest = s
		}
	}
	if a := item.get("operationKinds"); a != nil {
		if a.kind != ySeq {
			b.diagf(a, "PF009", field+".operationKinds", "operationKinds must be a sequence")
		} else {
			for j, k := range a.items {
				s, ok := k.str()
				if !ok {
					b.diagf(k, "PF009", fmt.Sprintf("%s.operationKinds[%d]", field, j), "operation kind must be a string")
					continue
				}
				c.OperationKinds = append(c.OperationKinds, s)
			}
		}
	}
	return c
}

func (b *builder) buildScenarios(doc *yNode) {
	n := doc.get("scenarios")
	if n == nil || n.kind == yNull || (n.kind == ySeq && len(n.items) == 0) {
		node := n
		if node == nil {
			node = doc
		}
		b.diagf(node, "PF015", "scenarios", "no scenarios")
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "scenarios", "scenarios must be a sequence")
		return
	}
	allowed := scenarioKeys
	seen := map[string]bool{}
	for i, item := range n.items {
		field := fmt.Sprintf("scenarios[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "scenario must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		name := ""
		if nn := item.get("name"); nn != nil {
			s, ok := nn.str()
			if !ok {
				b.diagf(nn, "PF009", field+".name", "scenario name must be a string")
			} else {
				name = s
				b.checkScenarioName(nn, field+".name", name)
				if seen[name] {
					b.diagf(nn, "PF014", field+".name", "duplicate scenario name %q", name)
				}
				seen[name] = true
			}
		} else {
			if seen[name] {
				b.diagf(item, "PF014", field+".name", "duplicate scenario name %q", name)
			}
			seen[name] = true
		}
		b.curScenario = name
		b.scenarioNames = append(b.scenarioNames, name)
		b.buildScenario(item, field)
	}
}

func (b *builder) buildScenario(item *yNode, field string) {
	scen := &planv0.Scenario{}
	b.scenarioWorkload(scen, item, field)
	b.scenarioOverload(scen, item, field)
	slots := b.scenarioLimits(scen, item, field)
	b.vars, slots = b.scenarioVars(item, field, slots)
	scen.VariableSlotCount = slots

	begin := len(b.emitted)
	b.names = map[string]int{}
	b.emitScenarioSteps(item, field, slots)
	if implicitEnd(item.get("steps")) && len(b.emitted) > begin {
		idx := b.addStep(&planv0.Step{Opcode: planv0.Opcode_END}, item.get("steps").items[len(item.get("steps").items)-1], field+".steps", "")
		b.emitted[idx].implicit = true
	}
	b.vars = nil
	end := len(b.emitted)
	b.resolveJumpTargets(begin, end)
	entry := b.scenarioEntry(item, field, begin)
	if end > begin {
		if entry < begin || entry >= end {
			entry = begin
		}
		scen.EntryStep = uint32(entry)
		b.ranges = append(b.ranges, scenRange{begin: begin, end: end, entry: entry, slots: slots})
	}
	b.plan.Scenarios = append(b.plan.Scenarios, scen)
}

// scenarioWorkload sets scen's workload model from stages, users or
// workload, then appends the gracefulStop option.
func (b *builder) scenarioWorkload(scen *planv0.Scenario, item *yNode, field string) {
	if n := item.get("stages"); n != nil {
		if item.get("workload") != nil {
			b.diagf(n, "PF016", field+".stages", "set either workload or stages, not both")
		}
		if s, ok := b.stagesWorkload(item, n, field); ok {
			scen.WorkloadModel = s
		}
	} else if n := item.get("startRate"); n != nil {
		b.diagf(n, "PF016", field+".startRate", "startRate needs stages")
	}
	if n := item.get("users"); n != nil {
		if item.get("workload") != nil || item.get("stages") != nil {
			b.diagf(n, "PF016", field+".users", "set one of workload, stages or users")
		}
		if s, ok := b.usersWorkload(n, field+".users"); ok {
			scen.WorkloadModel = s
		}
	}
	if n := item.get("workload"); n != nil {
		s, ok := n.str()
		if !ok || !validWorkload(s) {
			shown := ""
			if ok {
				shown = s
			}
			msg := "unknown workload %q"
			if ok && workloadRe.MatchString(s) {
				msg = "invalid workload %q: rates and weights must be > 0 and counts in range"
			}
			b.diagf(n, "PF016", field+".workload", msg, shown)
		} else {
			scen.WorkloadModel = s
		}
	}
	if item.get("workload") == nil && item.get("stages") == nil && item.get("users") == nil {
		b.diagf(item, "PF016", field+".workload", "scenario needs workload, stages or users")
	}
	if n := item.get("gracefulStop"); n != nil {
		// How long journeys still running when the scenario's schedule
		// ends may finish before they are cancelled (k6's gracefulStop).
		// Carried on the workload, which every engine parses.
		d, ok := durationNanos(n)
		if _, isInt := n.uint64(); isInt && d != 0 {
			ok = false // a bare number would be nanoseconds
		}
		switch {
		case !ok:
			b.diagf(n, "PF009", field+".gracefulStop", "gracefulStop must be a duration such as 30s")
		case scen.WorkloadModel != "":
			scen.WorkloadModel = scheduler.WithGracefulStop(scen.WorkloadModel, time.Duration(d))
		}
	}
}

// scenarioOverload sets scen's overload policy, Drop when none is given.
func (b *builder) scenarioOverload(scen *planv0.Scenario, item *yNode, field string) {
	n := item.get("overload")
	if n == nil {
		// Without a policy the scheduler would refuse the plan at run
		// time. Drop is the open-loop default: an arrival that cannot be
		// admitted is counted as missed, never queued behind the target.
		scen.OverloadPolicy = "Drop"
		return
	}
	s, ok := n.str()
	if !ok || !validOverload(s) {
		shown := ""
		if ok {
			shown = s
		}
		b.diagf(n, "PF016", field+".overload", "unknown overload %q", shown)
		return
	}
	scen.OverloadPolicy = s
}

// scenarioLimits sets scen's slot count, in-flight ceiling and phases, and
// returns the slot count.
func (b *builder) scenarioLimits(scen *planv0.Scenario, item *yNode, field string) uint32 {
	var slots uint32
	if n := item.get("slots"); n != nil {
		v, ok := n.uint32()
		if !ok {
			b.diagf(n, "PF009", field+".slots", "slots must be a non-negative integer")
		} else {
			slots = v
		}
	}
	scen.VariableSlotCount = slots
	if n := item.get("inFlight"); n != nil {
		v, ok := n.uint32()
		if !ok {
			b.diagf(n, "PF009", field+".inFlight", "inFlight must be a non-negative integer")
		} else {
			scen.InFlightCeiling = v
		}
	}
	if n := item.get("phases"); n != nil {
		if n.kind != ySeq {
			b.diagf(n, "PF009", field+".phases", "phases must be a sequence")
		} else {
			for j, p := range n.items {
				s, ok := p.str()
				if !ok {
					b.diagf(p, "PF009", fmt.Sprintf("%s.phases[%d]", field, j), "phase must be a string")
					continue
				}
				scen.Phases = append(scen.Phases, s)
			}
		}
	}
	return slots
}

// emitScenarioSteps emits a scenario's steps, reporting a scenario that
// yields none.
func (b *builder) emitScenarioSteps(item *yNode, field string, slots uint32) {
	begin := len(b.emitted)
	before := len(b.diags)
	steps := item.get("steps")
	switch {
	case steps == nil || steps.kind == yNull:
		b.diagf(item, "PF009", field+".steps", "scenario has no steps")
	case steps.kind != ySeq:
		b.diagf(steps, "PF009", field+".steps", "steps must be a sequence")
	case len(steps.items) == 0:
		b.diagf(steps, "PF009", field+".steps", "scenario has no steps")
	default:
		for j, st := range steps.items {
			b.emitStep(st, fmt.Sprintf("%s.steps[%d]", field, j), slots)
		}
		if len(b.emitted) == begin && len(b.diags) == before {
			b.diagf(steps, "PF009", field+".steps", "scenario has no steps")
		}
	}
}

// resolveJumpTargets points the jumps emitted in [begin, end) at the steps
// they name.
func (b *builder) resolveJumpTargets(begin, end int) {
	for i := begin; i < end; i++ {
		e := &b.emitted[i]
		if e.targetName == "" {
			continue
		}
		if idx, ok := b.names[e.targetName]; ok {
			e.step.TargetStep = uint32(idx)
		} else {
			b.diagf(e.targetNode, "PF009", e.targetField, "unknown jump target %q", e.targetName)
			e.unresolved = true
		}
	}
}

// scenarioEntry is the emitted index of the scenario's entry step: the step
// its entry field names, or begin.
func (b *builder) scenarioEntry(item *yNode, field string, begin int) int {
	n := item.get("entry")
	if n == nil {
		return begin
	}
	s, ok := n.str()
	if !ok {
		b.diagf(n, "PF009", field+".entry", "entry must be a step name")
		return begin
	}
	if idx, ok := b.names[s]; ok {
		return idx
	}
	b.diagf(n, "PF009", field+".entry", "unknown entry %q", s)
	return begin
}

func (b *builder) finishSteps() {
	for i, e := range b.emitted {
		b.plan.Steps = append(b.plan.Steps, e.step)
		line, col := e.line, e.col
		if line <= 0 {
			line = 1
		}
		if col <= 0 {
			col = 1
		}
		file := e.file
		if file == "" {
			file = b.rootFile
		}
		// Source map paths are relative to the first scenario's directory,
		// so the plan, and its digest, are the same wherever it is compiled
		// from: a remote worker in another directory, or a pod's mount.
		file = relToRoot(file, b.rootFile)
		b.plan.SourceMap = append(b.plan.SourceMap, &planv0.SourceMapEntry{
			StepId: uint32(i),
			File:   file,
			Line:   uint32(line),
			Column: uint32(col),
		})
	}
}

func (b *builder) addStep(st *planv0.Step, n *yNode, field, name string) int {
	e := emitted{
		step:     st,
		scenario: b.curScenario,
		name:     name,
		file:     b.rootFile,
		line:     1,
		col:      1,
		field:    field,
	}
	if n != nil {
		if n.file != "" {
			e.file = n.file
		}
		if n.line > 0 {
			e.line = n.line
		}
		if n.col > 0 {
			e.col = n.col
		}
	}
	if name != "" {
		if _, exists := b.names[name]; exists {
			b.diagf(n, "PF009", field+".name", "duplicate step name %q", name)
		} else {
			b.names[name] = len(b.emitted)
			if b.stepByName == nil {
				b.stepByName = map[[2]string]int{}
			}
			b.stepByName[[2]string{b.curScenario, name}] = len(b.emitted)
		}
	}
	b.emitted = append(b.emitted, e)
	return len(b.emitted) - 1
}

// checkCapture validates a capture's type and rule.
func (b *builder) checkCapture(ruleType, rule string, at *yNode, field string) bool {
	switch ruleType {
	case "json_pointer", "jsonpointer":
		if rule != "" && rule[0] != '/' {
			b.diagf(at, "PF009", field+".rule", "json_pointer rule must start with / (such as /token or /body/data/id)")
			return false
		}
	case "header", "body":
	case "regex":
		if _, err := regexp.Compile(rule); err != nil {
			b.diagf(at, "PF009", field+".rule", "invalid regex: %v", err)
			return false
		}
	default:
		b.diagf(at, "PF009", field+".type", "unknown capture type %q (want json_pointer, header, body or regex)", ruleType)
		return false
	}
	return true
}

func (b *builder) addCapture(ruleType, rule string, slot uint32) uint32 {
	id := uint32(len(b.plan.Captures))
	b.plan.Captures = append(b.plan.Captures, &planv0.Capture{
		RuleType:   ruleType,
		Rule:       rule,
		TargetSlot: slot,
	})
	return id
}

// measureEveryOp gives every op step of a scenario a latency metric, so
// reports, summaries and Prometheus cover each request without a metrics:
// entry per step. A step the metrics: block already measures keeps that
// metric. The added metrics come after the declared ones, so threshold
// metric indexes do not move. An unnamed step is called L<line>_<kind>.
func (b *builder) measureEveryOp() {
	taken := map[[2]string]bool{}
	for _, m := range b.plan.Metrics {
		taken[[2]string{m.GetScenario(), m.GetStep()}] = true
	}
	for i := range b.emitted {
		e := &b.emitted[i]
		st := e.step
		if st == nil || st.GetOpcode() != planv0.Opcode_OP || st.GetMetricId() != 0 || e.scenario == "" {
			continue
		}
		name := e.name
		if name == "" {
			base := generatedStepName(e.line, st.GetKind())
			name = base
			for n := 2; ; n++ {
				key := [2]string{e.scenario, name}
				if _, named := b.stepByName[key]; !named && !taken[key] {
					break
				}
				name = base + "_" + strconv.Itoa(n)
			}
		}
		taken[[2]string{e.scenario, name}] = true
		b.plan.Metrics = append(b.plan.Metrics, &planv0.MetricDef{Scenario: e.scenario, Step: name, Measure: "latency_nano"})
		st.MetricId = uint32(len(b.plan.Metrics))
	}
}

// generatedStepName names an unnamed op step from its source line and kind,
// using only characters that are safe in metric keys and labels.
func generatedStepName(line int, kind string) string {
	var sb strings.Builder
	sb.WriteString("L" + strconv.Itoa(line))
	if kind != "" {
		sb.WriteByte('_')
		for _, r := range strings.ToLower(kind) {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				sb.WriteRune(r)
			} else {
				sb.WriteByte('_')
			}
		}
	}
	return sb.String()
}

func labelCombinations(metrics []*planv0.MetricDef) int {
	seen := map[string]struct{}{}
	for _, m := range metrics {
		if m == nil {
			continue
		}
		key := m.GetScenario() + "\x00" + m.GetStep() + "\x00" + m.GetMeasure()
		seen[key] = struct{}{}
	}
	return len(seen)
}

// implicitAdapters are the in-process adapters an op may name without a
// capabilities entry: the first op on one adds its capability.
var implicitAdapters = map[string]bool{"http": true, "grpc": true, "grpcstream": true, "websocket": true, "kafka": true}

func (b *builder) adapterID(name string, at *yNode, field string) (uint32, bool) {
	if len(b.plan.Capabilities) == 0 && name == "http" {
		return 0, true
	}
	for i, c := range b.plan.Capabilities {
		if c.GetAdapter() == name {
			return uint32(i), true
		}
	}
	if implicitAdapters[name] {
		if len(b.plan.Capabilities) == 0 {
			// With no capabilities, op: http resolves to adapter 0; keep
			// that true once capabilities exist.
			b.plan.Capabilities = append(b.plan.Capabilities, &planv0.Capability{Adapter: "http"})
		}
		b.plan.Capabilities = append(b.plan.Capabilities, &planv0.Capability{Adapter: name})
		return uint32(len(b.plan.Capabilities) - 1), true
	}
	b.diagf(at, "PF009", field, "unknown adapter %q%s", name, movedHint(name))
	return 0, false
}

// movedHint points a plan written for the adapters that left the engine at
// their sidecars.
func movedHint(name string) string {
	switch name {
	case "pubsub", "temporal":
		return fmt.Sprintf(" (%s is now a sidecar: declare adapters.%s.sidecar with the typhon-%s command from extensions/%s)", name, name, name, name)
	}
	return ""
}

var stepVerbs = map[string]bool{
	"op": true, "set": true, "assert": true, "pause": true, "jump": true,
	"jumpIf": true, "loop": true, "awaitReg": true, "await": true, "bind": true,
	"fork": true, "join": true, "txnBegin": true, "txnEnd": true,
	"streamOpen": true, "streamSend": true, "streamRecv": true, "streamClose": true,
	"end": true, "check": true, "if": true,
}

var opExtra = map[string]bool{
	"kind": true, "url": true, "timeout": true, "captures": true,
	"method": true, "headers": true, "body": true, "expectStatus": true,
	"onError": true, "checks": true, "payload": true,
	"query": true, "form": true, "json": true, "multipart": true,
}

// failClassOp is the failure class an op step records when its operation
// fails. A step with onError: continue keeps class 0, which lets the journey
// carry on past a failed operation.
const failClassOp = 1

func (b *builder) emitStep(n *yNode, field string, slots uint32) {
	verb, name, ok := b.stepShape(n, field)
	if !ok {
		return
	}
	val := n.get(verb)
	vfield := field + "." + verb
	switch verb {
	case "op":
		b.emitOp(n, field, name, slots)
		b.emitOpChecks(n, field, slots)
	case "check":
		b.emitCheck(val, vfield, name, slots)
	case "set":
		b.emitSet(val, vfield, name, slots)
	case "assert":
		b.emitAssert(val, vfield, name, slots)
	case "pause":
		b.emitPause(val, vfield, name)
	case "jump":
		b.emitJump(val, vfield, name)
	case "jumpIf":
		b.emitJumpIf(val, vfield, name, slots)
	case "loop":
		b.emitLoop(val, vfield, name, slots)
	case "awaitReg":
		b.emitAwaitReg(val, vfield, name, slots)
	case "await":
		b.emitAwait(val, vfield, name, slots)
	case "bind":
		b.emitBind(val, vfield, name, slots)
	case "fork":
		b.emitFork(val, vfield, name)
	case "join":
		b.emitFlag(val, vfield, name, planv0.Opcode_JOIN, "join")
	case "txnBegin":
		b.emitFlag(val, vfield, name, planv0.Opcode_TXN_BEGIN, "txnBegin")
	case "txnEnd":
		b.emitFlag(val, vfield, name, planv0.Opcode_TXN_END, "txnEnd")
	case "streamOpen":
		b.emitStream(val, vfield, name, planv0.Opcode_STREAM_OPEN, false)
	case "streamSend":
		b.emitStream(val, vfield, name, planv0.Opcode_STREAM_SEND, false)
	case "streamRecv":
		b.emitStream(val, vfield, name, planv0.Opcode_STREAM_RECV, true)
	case "streamClose":
		b.emitStream(val, vfield, name, planv0.Opcode_STREAM_CLOSE, false)
	case "end":
		b.emitFlag(val, vfield, name, planv0.Opcode_END, "end")
	case "if":
		b.emitIf(n, field, name, slots)
	default:
		b.diagf(n, "PF009", field, "unknown step shape")
	}
}

// stepShape finds a step's one verb and its optional name, reporting a
// step with no verb or several, an unknown field, or a non-string name.
func (b *builder) stepShape(n *yNode, field string) (verb, name string, ok bool) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "unknown step shape")
		return "", "", false
	}
	var verbs []string
	var unknown []string
	for _, k := range n.keys {
		if k == "name" {
			continue
		}
		if stepVerbs[k] {
			verbs = append(verbs, k)
			continue
		}
		unknown = append(unknown, k)
	}
	if len(verbs) != 1 {
		b.diagf(n, "PF009", field, "unknown step shape")
		return "", "", false
	}
	verb = verbs[0]
	for _, k := range unknown {
		if verb == "op" && opExtra[k] {
			continue
		}
		if verb == "if" && (k == "then" || k == "else") {
			continue
		}
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return "", "", false
	}
	if nn := n.get("name"); nn != nil {
		s, isStr := nn.str()
		if !isStr {
			b.diagf(nn, "PF009", field+".name", "step name must be a string")
			return "", "", false
		}
		name = s
	}
	return verb, name, true
}

func (b *builder) emitOp(n *yNode, field, name string, slots uint32) {
	opNode := n.get("op")
	var opName string
	ok := false
	if opNode != nil {
		opName, ok = opNode.str()
	}
	if !ok {
		target := opNode
		if target == nil {
			target = n
		}
		b.diagf(target, "PF009", field+".op", "op must be a string")
		return
	}
	adapterAt := opNode
	if adapterAt == nil {
		adapterAt = n
	}
	adapter, okID := b.adapterID(opName, adapterAt, field+".op")
	if !okID {
		return
	}
	st := &planv0.Step{Opcode: planv0.Opcode_OP, AdapterId: adapter, FailureClass: b.opFailureClass(n.get("onError"), field)}
	b.checkSidecarOp(opName, n.get("kind"), n, field)
	if k := n.get("kind"); k != nil {
		s, ok := k.str()
		if !ok {
			b.diagf(k, "PF009", field+".kind", "kind must be a string")
			return
		}
		st.Kind = s
		b.checkAdapterKind(opName, s, k, field)
	}
	url := ""
	urlNode := n.get("url")
	if urlNode != nil {
		s, ok := urlNode.str()
		if !ok {
			b.diagf(urlNode, "PF009", field+".url", "url must be a string")
			return
		}
		url = s
	}
	if urlNode == nil {
		urlNode = n
	}
	if opName == "http" {
		b.checkHTTPMethod(n.get("method"), st.Kind, field)
	}
	b.checkParamFields(n, opName, field)
	if n.get("method") != nil || n.get("headers") != nil || n.get("body") != nil || n.get("expectStatus") != nil || n.get("payload") != nil ||
		n.get("query") != nil || n.get("form") != nil || n.get("json") != nil || n.get("multipart") != nil {
		st.TemplateId = b.requestTemplate(n, url, slots, urlNode, field)
	} else {
		// A bare URL keeps its original one-template form, so plans that
		// set no headers or body keep their digest.
		st.TemplateId = b.splitTemplate(url, slots, urlNode, field+".url")
	}
	if t := n.get("timeout"); t != nil && t.kind != yNull {
		d, ok := durationNanos(t)
		if !ok {
			b.diagf(t, "PF009", field+".timeout", "invalid timeout")
		} else {
			st.TimeoutNano = d
		}
	}
	if c := n.get("captures"); c != nil {
		st.CaptureIds = append(st.CaptureIds, b.opCaptures(c, field, slots)...)
	}
	b.addStep(st, n, field+".op", name)
}

// opFailureClass is the failure class for an op step's onError setting:
// failClassOp unless it is continue.
func (b *builder) opFailureClass(oe *yNode, field string) uint32 {
	if oe == nil {
		return failClassOp
	}
	v, _ := oe.str()
	switch v {
	case "fail":
	case "continue":
		return 0
	default:
		b.diagf(oe, "PF009", field+".onError", "onError must be fail or continue")
	}
	return failClassOp
}

// checkParamFields checks an op's query and form mappings: http only,
// each value a string or a list of strings, form not alongside body, and
// neither repeated under payload. Numbers and booleans are refused rather
// than stringified so a YAML 010 or yes is never sent as something else.
func (b *builder) checkParamFields(n *yNode, opName, field string) {
	for _, key := range []string{"query", "form"} {
		pn := n.get(key)
		if pn == nil {
			continue
		}
		f := field + "." + key
		if opName != "http" {
			b.diagf(pn, "PF009", f, "%s is for http ops; use payload for other adapters", key)
			continue
		}
		if pn.kind != yMap {
			b.diagf(pn, "PF009", f, "%s must be a mapping of name to value", key)
			continue
		}
		for _, k := range pn.keys {
			v := pn.vals[k]
			ok := v != nil && v.kind == yString
			if v != nil && v.kind == ySeq {
				ok = true
				for _, it := range v.items {
					if it == nil || it.kind != yString {
						ok = false
					}
				}
			}
			if !ok {
				b.diagf(v, "PF009", f+"."+k, "%s values are strings or lists of strings (quote numbers)", key)
			}
		}
		if pl := n.get("payload"); pl != nil && pl.kind == yMap && pl.get(key) != nil {
			b.diagf(pl.get(key), "PF009", field+".payload."+key, "payload.%s repeats the step's own %s field", key, key)
		}
	}
	if fn, bn := n.get("form"), n.get("body"); fn != nil && bn != nil {
		b.diagf(fn, "PF009", field+".form", "form and body are exclusive: form builds the body")
	}
	if mn := n.get("multipart"); mn != nil {
		f := field + ".multipart"
		switch {
		case opName != "http":
			b.diagf(mn, "PF009", f, "multipart is for http ops")
		case mn.kind != yMap || len(mn.keys) == 0:
			b.diagf(mn, "PF009", f, "multipart must be a mapping of field name to a string or {file: PATH}")
		case n.get("body") != nil || n.get("form") != nil || n.get("json") != nil:
			b.diagf(mn, "PF009", f, "multipart, json, form and body are exclusive: each builds the body")
		}
	}
	if jn := n.get("json"); jn != nil {
		f := field + ".json"
		switch {
		case opName != "http":
			b.diagf(jn, "PF009", f, "json is for http ops; use payload for other adapters")
		case jn.kind != yMap && jn.kind != ySeq:
			b.diagf(jn, "PF009", f, "json must be a mapping or a sequence (use body for other bodies)")
		case n.get("body") != nil || n.get("form") != nil:
			b.diagf(jn, "PF009", f, "json, form and body are exclusive: each builds the body")
		}
		if pl := n.get("payload"); pl != nil && pl.kind == yMap && pl.get("json") != nil && opName == "http" {
			b.diagf(pl.get("json"), "PF009", field+".payload.json", "payload.json repeats the step's own json field")
		}
	}
}

// checkHTTPMethod reports an http op whose method disagrees with its kind.
// The http adapter takes the method from kind unless kind is "request"; a
// method that disagrees would be ignored silently.
func (b *builder) checkHTTPMethod(mn *yNode, kind, field string) {
	if mn == nil {
		return
	}
	m, ok := mn.str()
	if !ok || m == "" {
		return
	}
	k := strings.ToLower(kind)
	if k != "" && k != "request" && !strings.EqualFold(m, k) {
		b.diagf(mn, "PF009", field+".method", "method %s conflicts with kind %s; use kind: request to set the method, or drop method", strings.ToUpper(m), kind)
	}
}

// opCaptures validates an op's captures sequence and returns the ids of
// the captures it adds to the plan.
func (b *builder) opCaptures(c *yNode, field string, slots uint32) []uint32 {
	if c.kind != ySeq {
		b.diagf(c, "PF009", field+".captures", "captures must be a sequence")
		return nil
	}
	var ids []uint32
	for i, item := range c.items {
		cf := fmt.Sprintf("%s.captures[%d]", field, i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", cf, "capture must be a mapping")
			continue
		}
		if k := firstUnknown(item, "type", "rule", "slot", "as"); k != "" {
			b.diagf(item.vals[k], "PF009", cf+"."+k, "unknown field %q", k)
			continue
		}
		tn, rn, sn := item.get("type"), item.get("rule"), item.get("slot")
		an := item.get("as")
		if tn == nil || rn == nil || (sn == nil) == (an == nil) {
			b.diagf(item, "PF009", cf, "capture requires type, rule, and one of as (a variable name) or slot")
			continue
		}
		ts, ok1 := tn.str()
		rs, ok2 := rn.str()
		var slot uint32
		ok3 := false
		if an != nil {
			if name, isStr := an.str(); isStr {
				slot, ok3 = b.vars.lookup(name)
			}
			sn = an
		} else {
			slot, ok3 = sn.uint32()
		}
		if !ok1 || !ok2 || !ok3 {
			b.diagf(item, "PF009", cf, "capture type and rule must be strings, as a variable name and slot an integer")
			continue
		}
		b.checkSlot(slot, slots, sn, cf+".slot")
		if !b.checkCapture(ts, rs, item, cf) {
			continue
		}
		ids = append(ids, b.addCapture(ts, rs, slot))
	}
	return ids
}

func (b *builder) checkSlot(slot, slots uint32, n *yNode, field string) {
	if slot >= slots {
		b.diagf(n, "PF018", field, "slot index %d >= slots %d", slot, slots)
	}
}

func (b *builder) emitSet(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "set must be a mapping")
		return
	}
	if k := firstUnknown(n, "slot", "var", "value", "expr"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	vn, en := n.get("value"), n.get("expr")
	if (vn == nil) == (en == nil) {
		b.diagf(n, "PF009", field, "set requires exactly one of value or expr")
		return
	}
	sn := n.get("slot")
	var slot uint32
	if vr := n.get("var"); vr != nil {
		if sn != nil {
			b.diagf(vr, "PF009", field+".var", "set takes var or slot, not both")
			return
		}
		name, _ := vr.str()
		s, ok := b.vars.lookup(name)
		if !ok {
			b.diagf(vr, "PF009", field+".var", "var must be a variable name")
			return
		}
		slot, sn = s, vr
	} else {
		if sn == nil {
			b.diagf(n, "PF009", field+".var", "set requires var (a variable name) or slot")
			return
		}
		s, ok := sn.uint32()
		if !ok {
			b.diagf(sn, "PF009", field+".slot", "slot must be an integer")
			return
		}
		slot = s
	}
	b.checkSlot(slot, slots, sn, field+".slot")
	st := &planv0.Step{Opcode: planv0.Opcode_SET, HandleSlot: slot}
	if vn != nil {
		text, ok := literalText(vn)
		if !ok {
			b.diagf(vn, "PF009", field+".value", "set value must be a scalar")
			return
		}
		st.TemplateId = b.addLiteralTemplate(text)
	} else {
		s, ok := en.str()
		if !ok {
			b.diagf(en, "PF009", field+".expr", "set expr must be a string")
			return
		}
		if id, ok := b.compileExpr(s, slots, en, field+".expr"); ok {
			st.ExprId = id
		}
	}
	b.addStep(st, n, field, name)
}

func (b *builder) emitAssert(n *yNode, field, name string, slots uint32) {
	s, ok := n.str()
	if n == nil || !ok {
		b.diagf(n, "PF009", field, "assert must be a string expression")
		return
	}
	st := &planv0.Step{Opcode: planv0.Opcode_ASSERT}
	if name != "" {
		// Names the step in the run's failure breakdown.
		st.Kind = "assert:" + name
	}
	if id, ok := b.compileExpr(s, slots, n, field); ok {
		st.ExprId = id
	}
	b.addStep(st, n, field, name)
}

// pauseRangeKind is the PAUSE step kind for a ranged pause with upper bound
// hi: interp.PauseRangePrefix plus the bound in nanoseconds. Spelled out
// here because interp's tests import the compiler.
func pauseRangeKind(hi time.Duration) string {
	return "uniform:" + strconv.FormatInt(int64(hi), 10)
}

func (b *builder) emitPause(n *yNode, field, name string) {
	// "pause: 1s-3s" waits a uniformly drawn time in the range, like
	// Locust's between(1, 3); the draw is deterministic for the run seed.
	if s, isStr := n.str(); isStr {
		if lo, hi, isRange := strings.Cut(strings.TrimSpace(s), "-"); isRange && lo != "" {
			a, err1 := time.ParseDuration(strings.TrimSpace(lo))
			z, err2 := time.ParseDuration(strings.TrimSpace(hi))
			if err1 != nil || err2 != nil || a < 0 || z < a {
				b.diagf(n, "PF009", field, "pause range %q must be MIN-MAX durations with MIN <= MAX, such as 1s-3s", s)
				return
			}
			st := &planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: a.Nanoseconds()}
			if z > a {
				st.Kind = pauseRangeKind(z)
			}
			b.addStep(st, n, field, name)
			return
		}
	}
	d, ok := durationNanos(n)
	if !ok {
		b.diagf(n, "PF009", field, "pause must be a duration such as 1s, or a range such as 1s-3s")
		return
	}
	b.addStep(&planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: d}, n, field, name)
}

func (b *builder) emitJump(n *yNode, field, name string) {
	s, ok := n.str()
	if !ok {
		b.diagf(n, "PF009", field, "jump target must be a string")
		return
	}
	idx := b.addStep(&planv0.Step{Opcode: planv0.Opcode_JUMP}, n, field, name)
	b.emitted[idx].targetName = s
	b.emitted[idx].targetField = field
	b.emitted[idx].targetNode = n
}

func (b *builder) emitJumpIf(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "jumpIf must be a mapping")
		return
	}
	if k := firstUnknown(n, "expr", "target"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	en, tn := n.get("expr"), n.get("target")
	if en == nil || tn == nil {
		missing := "expr"
		node := n
		if en != nil {
			missing = "target"
			node = n
		}
		b.diagf(node, "PF009", field+"."+missing, "jumpIf requires %s", missing)
		return
	}
	es, ok := en.str()
	if !ok {
		b.diagf(en, "PF009", field+".expr", "jumpIf expr must be a string")
		return
	}
	ts, ok := tn.str()
	if !ok {
		b.diagf(tn, "PF009", field+".target", "jumpIf target must be a string")
		return
	}
	st := &planv0.Step{Opcode: planv0.Opcode_JUMP_IF}
	if id, ok := b.compileExpr(es, slots, en, field+".expr"); ok {
		st.ExprId = id
	}
	idx := b.addStep(st, n, field, name)
	b.emitted[idx].targetName = ts
	b.emitted[idx].targetField = field + ".target"
	b.emitted[idx].targetNode = tn
}

func (b *builder) emitLoop(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "loop must be a mapping")
		return
	}
	if k := firstUnknown(n, "count", "steps"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	var bound uint32
	if cn := n.get("count"); cn == nil {
		b.diagf(n, "PF003", field+".count", "loop is missing a positive count")
	} else if v, ok := cn.positiveUint32(); ok {
		bound = v
	} else {
		b.diagf(cn, "PF003", field+".count", "loop count must be a positive integer")
	}
	st := &planv0.Step{Opcode: planv0.Opcode_LOOP, LoopBound: bound}
	loopIdx := b.addStep(st, n, field, name)
	bodyStart := len(b.emitted)
	if sn := n.get("steps"); sn != nil && sn.kind != yNull {
		if sn.kind != ySeq {
			b.diagf(sn, "PF009", field+".steps", "loop steps must be a sequence")
		} else {
			for i, step := range sn.items {
				b.emitStep(step, fmt.Sprintf("%s.steps[%d]", field, i), slots)
			}
		}
	}
	jump := &planv0.Step{Opcode: planv0.Opcode_JUMP, TargetStep: uint32(loopIdx)}
	jumpIdx := b.addStep(jump, n, field, "")
	b.emitted[loopIdx].step.BodyStart = uint32(bodyStart)
	b.emitted[loopIdx].step.BodyEnd = uint32(jumpIdx)
}

func (b *builder) emitAwaitReg(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "awaitReg must be a mapping")
		return
	}
	if k := firstUnknown(n, "key", "expr", "slot"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	kn, en := n.get("key"), n.get("expr")
	if (kn == nil) == (en == nil) {
		b.diagf(n, "PF009", field, "awaitReg requires exactly one of key or expr")
		return
	}
	sn := n.get("slot")
	if sn == nil {
		b.diagf(n, "PF009", field+".slot", "awaitReg requires slot")
		return
	}
	slot, ok := sn.uint32()
	if !ok {
		b.diagf(sn, "PF009", field+".slot", "slot must be an integer")
		return
	}
	b.checkSlot(slot, slots, sn, field+".slot")
	st := &planv0.Step{Opcode: planv0.Opcode_AWAIT_REG, HandleSlot: slot}
	if kn != nil {
		s, ok := kn.str()
		if !ok {
			b.diagf(kn, "PF009", field+".key", "awaitReg key must be a string")
			return
		}
		st.Kind = s
	} else {
		s, ok := en.str()
		if !ok {
			b.diagf(en, "PF009", field+".expr", "awaitReg expr must be a string")
			return
		}
		if id, ok := b.compileExpr(s, slots, en, field+".expr"); ok {
			st.KeyExprId = id
		}
	}
	b.addStep(st, n, field, name)
}

func (b *builder) emitAwait(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "await must be a mapping")
		return
	}
	if k := firstUnknown(n, "slot", "timeout"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	sn := n.get("slot")
	if sn == nil {
		b.diagf(n, "PF009", field+".slot", "await requires slot")
		return
	}
	slot, ok := sn.uint32()
	if !ok {
		b.diagf(sn, "PF009", field+".slot", "slot must be an integer")
		return
	}
	b.checkSlot(slot, slots, sn, field+".slot")
	st := &planv0.Step{Opcode: planv0.Opcode_AWAIT, HandleSlot: slot}
	tn := n.get("timeout")
	if tn == nil || tn.kind == yNull {
		b.diagf(n, "PF004", field+".timeout", "await requires a timeout")
	} else if d, ok := durationNanos(tn); ok {
		st.TimeoutNano = d
	} else {
		b.diagf(tn, "PF009", field+".timeout", "invalid timeout")
	}
	b.addStep(st, n, field, name)
}

func (b *builder) emitBind(n *yNode, field, name string, slots uint32) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "bind must be a mapping")
		return
	}
	if k := firstUnknown(n, "slot", "type", "rule"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	sn, tn, rn := n.get("slot"), n.get("type"), n.get("rule")
	if sn == nil || tn == nil || rn == nil {
		b.diagf(n, "PF009", field, "bind requires slot, type, and rule")
		return
	}
	slot, ok := sn.uint32()
	if !ok {
		b.diagf(sn, "PF009", field+".slot", "slot must be an integer")
		return
	}
	ts, ok1 := tn.str()
	rs, ok2 := rn.str()
	if !ok1 || !ok2 {
		b.diagf(n, "PF009", field, "bind type and rule must be strings")
		return
	}
	b.checkSlot(slot, slots, sn, field+".slot")
	if !b.checkCapture(ts, rs, n, field) {
		return
	}
	id := b.addCapture(ts, rs, slot)
	b.addStep(&planv0.Step{Opcode: planv0.Opcode_BIND, CaptureIds: []uint32{id}}, n, field, name)
}

func (b *builder) emitFork(n *yNode, field, name string) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "fork must be a mapping")
		return
	}
	if k := firstUnknown(n, "entry", "policy"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	en := n.get("entry")
	if en == nil {
		b.diagf(n, "PF009", field+".entry", "fork requires entry")
		return
	}
	es, ok := en.str()
	if !ok {
		b.diagf(en, "PF009", field+".entry", "fork entry must be a string")
		return
	}
	st := &planv0.Step{Opcode: planv0.Opcode_FORK}
	if pn := n.get("policy"); pn != nil {
		ps, ok := pn.str()
		if !ok {
			b.diagf(pn, "PF009", field+".policy", "fork policy must be a string")
		} else {
			switch ps {
			case "wait":
				st.JoinPolicy = 0
			case "abort":
				st.JoinPolicy = 1
			default:
				b.diagf(pn, "PF009", field+".policy", "unknown fork policy %q", ps)
			}
		}
	}
	idx := b.addStep(st, n, field, name)
	b.emitted[idx].targetName = es
	b.emitted[idx].targetField = field + ".entry"
	b.emitted[idx].targetNode = en
}

func (b *builder) emitFlag(n *yNode, field, name string, op planv0.Opcode, what string) {
	if n == nil || n.kind != yBool || !n.boolV {
		b.diagf(n, "PF009", field, "%s must be true", what)
		return
	}
	b.addStep(&planv0.Step{Opcode: op}, n, field, name)
}

func (b *builder) emitStream(n *yNode, field, name string, op planv0.Opcode, needTimeout bool) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "stream step must be a mapping")
		return
	}
	allowed := []string{"kind"}
	if needTimeout {
		allowed = append(allowed, "timeout")
	}
	if k := firstUnknown(n, allowed...); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown field %q", k)
		return
	}
	st := &planv0.Step{Opcode: op}
	if kn := n.get("kind"); kn != nil {
		s, ok := kn.str()
		if !ok {
			b.diagf(kn, "PF009", field+".kind", "kind must be a string")
			return
		}
		st.Kind = s
	}
	if needTimeout {
		tn := n.get("timeout")
		if tn == nil || tn.kind == yNull {
			b.diagf(n, "PF004", field+".timeout", "streamRecv requires a timeout")
		} else if d, ok := durationNanos(tn); ok {
			st.TimeoutNano = d
		} else {
			b.diagf(tn, "PF009", field+".timeout", "invalid timeout")
		}
	}
	b.addStep(st, n, field, name)
}

func firstUnknown(n *yNode, allowed ...string) string {
	set := make(map[string]bool, len(allowed))
	for _, a := range allowed {
		set[a] = true
	}
	for _, k := range n.keys {
		if !set[k] {
			return k
		}
	}
	return ""
}

func literalText(n *yNode) (string, bool) {
	if n == nil {
		return "", false
	}
	switch n.kind {
	case yString:
		return n.strV, true
	case yBool:
		if n.boolV {
			return "true", true
		}
		return "false", true
	case yInt:
		if n.neg {
			return strconv.FormatInt(n.intV, 10), true
		}
		if n.huge {
			return "", false
		}
		return strconv.FormatUint(n.uintV, 10), true
	case yFloat:
		return strconv.FormatFloat(n.float, 'f', -1, 64), true
	case yNull:
		return "null", true
	default:
		return "", false
	}
}

func (b *builder) buildMetrics(doc *yNode) {
	n := doc.get("metrics")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "metrics", "metrics must be a sequence")
		return
	}
	allowed := map[string]bool{"scenario": true, "step": true, "measure": true}
	for i, item := range n.items {
		field := fmt.Sprintf("metrics[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "metric must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		m := &planv0.MetricDef{}
		if !b.takeString(item, "scenario", field, &m.Scenario) ||
			!b.takeString(item, "step", field, &m.Step) ||
			!b.takeString(item, "measure", field, &m.Measure) {
			continue
		}
		if m.Measure == "" {
			m.Measure = "latency_nano"
		}
		if !knownMeasure(m.Measure) {
			b.diagf(item.get("measure"), "PF009", field+".measure", "unknown measure %q (want %s)", m.Measure, strings.Join(Measures, ", "))
			continue
		}
		if _, ok := b.stepByName[[2]string{m.Scenario, m.Step}]; !ok {
			// Kept, so metric indexes stay put; a threshold on it is refused.
			if b.unboundMetric == nil {
				b.unboundMetric = map[int]*yNode{}
			}
			b.unboundMetric[len(b.plan.Metrics)] = item
		}
		b.plan.Metrics = append(b.plan.Metrics, m)
		// Bind the metric to the step it names. Step.metric_id is 1-based so
		// that 0 keeps meaning "no metric". The first metric naming a step
		// wins; the runtime records into every metric with the same
		// scenario and step.
		if idx, ok := b.stepByName[[2]string{m.Scenario, m.Step}]; ok && idx < len(b.emitted) {
			if st := b.emitted[idx].step; st != nil && st.MetricId == 0 {
				st.MetricId = uint32(len(b.plan.Metrics))
			}
		}
	}
}

func (b *builder) takeString(n *yNode, key, field string, dst *string) bool {
	v := n.get(key)
	if v == nil {
		return true
	}
	s, ok := v.str()
	if !ok {
		b.diagf(v, "PF009", field+"."+key, "%s must be a string", key)
		return false
	}
	*dst = s
	return true
}

func (b *builder) buildThresholds(doc *yNode) {
	n := doc.get("thresholds")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "thresholds", "thresholds must be a sequence")
		return
	}
	allowed := map[string]bool{
		"metric": true, "statistic": true, "comparison": true, "limit": true, "window": true,
		"scenario": true, "step": true, "measure": true,
		"abortOnFail": true, "abortGrace": true,
	}
	for _, st := range verdict.Statistics {
		allowed[st] = true
	}
	// Check metrics a threshold adds are appended after the declared
	// ones; an integer metric must name a declared one.
	nMetrics := uint64(len(b.plan.Metrics))
	for i, item := range n.items {
		field := fmt.Sprintf("thresholds[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "threshold must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		item = b.expandThresholdShorthand(item, field)
		if item == nil {
			continue
		}
		if th, ok := b.lowerThreshold(item, field, nMetrics); ok {
			b.plan.Thresholds = append(b.plan.Thresholds, th)
		}
	}
}

// lowerThreshold lowers one thresholds entry. ok is false when the entry
// was reported and should be skipped.
func (b *builder) lowerThreshold(item *yNode, field string, nMetrics uint64) (*planv0.Threshold, bool) {
	th := &planv0.Threshold{}
	id, ok := b.thresholdMetric(item, field, nMetrics)
	if !ok {
		return nil, false
	}
	th.MetricId = id
	if !b.takeString(item, "statistic", field, &th.Statistic) ||
		!b.takeString(item, "comparison", field, &th.Comparison) ||
		!b.takeString(item, "window", field, &th.Window) {
		return nil, false
	}
	if !verdict.KnownStatistic(th.Statistic) {
		b.diagf(item.get("statistic"), "PF009", field+".statistic", "unknown statistic %q (want %s)", th.Statistic, strings.Join(verdict.Statistics, ", "))
		return nil, false
	}
	if !b.checkThresholdStatistic(item, field, th.MetricId, th.Statistic) {
		return nil, false
	}
	if !verdict.KnownComparison(th.Comparison) {
		b.diagf(item.get("comparison"), "PF009", field+".comparison", "unknown comparison %q (want lte, lt, gte or gt)", th.Comparison)
		return nil, false
	}
	if _, err := verdict.ParseWindow(th.Window); err != nil {
		b.diagf(item.get("window"), "PF009", field+".window", "%v", err)
		return nil, false
	}
	limit, ok := b.thresholdLimit(item, field, th.Statistic)
	if !ok {
		return nil, false
	}
	th.Limit = limit
	if an := item.get("abortOnFail"); an != nil {
		if an.kind != yBool {
			b.diagf(an, "PF009", field+".abortOnFail", "abortOnFail must be true or false")
			return nil, false
		}
		th.AbortOnFail = an.boolV
	}
	if gn := item.get("abortGrace"); gn != nil {
		if !th.AbortOnFail {
			b.diagf(gn, "PF009", field+".abortGrace", "abortGrace needs abortOnFail: true")
			return nil, false
		}
		gs, _ := literalText(gn)
		d, err := time.ParseDuration(gs)
		if err != nil || d < 0 {
			b.diagf(gn, "PF009", field+".abortGrace", "abortGrace must be a duration such as 30s")
			return nil, false
		}
		th.AbortGraceNano = d.Nanoseconds()
	}
	return th, true
}

// thresholdMetric resolves a threshold's metric: an index into the plan's
// first nMetrics metrics, "checks" or "checks.<name>".
func (b *builder) thresholdMetric(item *yNode, field string, nMetrics uint64) (uint32, bool) {
	mn := item.get("metric")
	if item.get("step") != nil {
		if mn != nil {
			b.diagf(mn, "PF009", field+".metric", "a threshold takes metric or step, not both")
			return 0, false
		}
		return b.thresholdStepMetric(item, field)
	}
	if mn == nil {
		b.diagf(item, "PF009", field+".metric", "threshold requires step (scenario/step) or metric")
		return 0, false
	}
	if mn.kind == yInt {
		if mn.neg || mn.huge || mn.uintV > uint64(^uint32(0)) || mn.uintV >= nMetrics {
			b.diagf(mn, "PF006", field+".metric", "metric %s out of range", metricShown(mn))
			return 0, false
		}
		if _, unbound := b.unboundMetric[int(mn.uintV)]; unbound {
			m := b.plan.Metrics[mn.uintV]
			b.diagf(mn, "PF006", field+".metric", "metric %d names no step %q in scenario %q, so it records nothing and the threshold could not be judged", mn.uintV, m.GetStep(), m.GetScenario())
			return 0, false
		}
		return uint32(mn.uintV), true
	}
	if s, isStr := mn.str(); isStr && (s == checkMeasure || strings.HasPrefix(s, checkMeasure+".")) {
		return b.checkThresholdMetric(mn, field+".metric")
	}
	b.diagf(mn, "PF009", field+".metric", "metric must be an integer, \"checks\" or \"checks.<name>\"")
	return 0, false
}

// thresholdLimit reads a threshold's limit: a number, a duration or a
// percentage, in the unit the statistic is measured in. A time statistic
// takes only a duration (a bare number would be nanoseconds, a percentage
// nonsense); error_rate and rate are ratios and take a percentage or a
// number in [0,1]; count and errors take only a plain number.
func (b *builder) thresholdLimit(item *yNode, field, stat string) (float64, bool) {
	ln := item.get("limit")
	if ln == nil || ln.kind == yNull {
		// A threshold without a limit would compare against 0 and
		// fail (or pass) for a reason nobody wrote down.
		b.diagf(item, "PF009", field+".limit", "threshold requires limit")
		return 0, false
	}
	kind := limitNumber
	f, ok := ln.float64()
	if !ok {
		if s, isStr := ln.str(); isStr {
			f, kind, ok = parseLimit(s)
		}
	}
	if !ok {
		b.diagf(ln, "PF009", field+".limit", "limit must be a number, a duration such as 250ms, or a percentage such as 1%%")
		return 0, false
	}
	switch {
	case timeStatistic(stat):
		switch kind {
		case limitNumber:
			// "limit: 250" on a latency would be 250 nanoseconds.
			b.diagf(ln, "PF009", field+".limit", "%s limit %s needs a unit: write a duration such as 250ms or 2s (a bare number would be read as nanoseconds)", stat, strconv.FormatFloat(f, 'f', -1, 64))
			return 0, false
		case limitPercent:
			b.diagf(ln, "PF009", field+".limit", "%s limit %s is a percentage, but %s is a time: write a duration such as 250ms or 2s", stat, limitShown(ln), stat)
			return 0, false
		}
	case ratioStatistic(stat):
		if kind == limitDuration {
			b.diagf(ln, "PF009", field+".limit", "%s limit %s is a duration, but %s is a ratio: write a percentage such as 1%% or a number between 0 and 1", stat, limitShown(ln), stat)
			return 0, false
		}
		if !(f >= 0 && f <= 1) { // also refuses NaN
			b.diagf(ln, "PF009", field+".limit", "%s limit %s is out of range: a ratio is a percentage from 0%% to 100%% or a number between 0 and 1", stat, limitShown(ln))
			return 0, false
		}
	default: // count, errors
		if kind != limitNumber {
			b.diagf(ln, "PF009", field+".limit", "%s limit %s must be a plain number (a count has no unit)", stat, limitShown(ln))
			return 0, false
		}
	}
	return f, true
}

// limitShown is a limit as written, for diagnostics.
func limitShown(n *yNode) string {
	if s, ok := n.str(); ok {
		return strconv.Quote(s)
	}
	if f, ok := n.float64(); ok {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return "?"
}

// Measures are the metric measures the engine records. Time measures are
// nanoseconds: latency_nano from when the op was due (intended time, so
// queueing counts), service_nano from dispatch to completion, ttfb_nano
// from dispatch to the first response byte.
var Measures = []string{"latency_nano", "service_nano", "ttfb_nano"}

func knownMeasure(m string) bool {
	return slices.Contains(Measures, m)
}

// timeStatistic reports whether a threshold statistic reads a time
// histogram, so its limit is a duration.
func timeStatistic(stat string) bool {
	switch stat {
	case "min", "max", "mean", "p50", "p75", "p90", "p95", "p99", "p999":
		return true
	}
	return false
}

// ratioStatistic reports whether a threshold statistic is a fraction of
// operations (or checks), so its limit is a percentage or in [0,1].
func ratioStatistic(stat string) bool {
	return stat == "error_rate" || stat == "rate"
}

// limitKind is the unit a threshold limit was written in.
type limitKind int

const (
	limitNumber limitKind = iota
	limitDuration
	limitPercent
)

// parseLimit reads a threshold limit written as a duration ("250ms", in
// nanoseconds) or a percentage ("1%", as a fraction).
func parseLimit(s string) (float64, limitKind, bool) {
	s = strings.TrimSpace(s)
	if p, ok := strings.CutSuffix(s, "%"); ok {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || f < 0 {
			return 0, 0, false
		}
		return f / 100, limitPercent, true
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, 0, false
	}
	return float64(d.Nanoseconds()), limitDuration, true
}

func metricShown(n *yNode) string {
	if n == nil || n.kind != yInt {
		return "?"
	}
	if n.neg {
		return strconv.FormatInt(n.intV, 10)
	}
	return strconv.FormatUint(n.uintV, 10)
}

func (b *builder) buildDataSources(doc *yNode) {
	n := doc.get("dataSources")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "dataSources", "dataSources must be a sequence")
		return
	}
	allowed := map[string]bool{"location": true, "format": true, "selection": true, "partition": true}
	for i, item := range n.items {
		field := fmt.Sprintf("dataSources[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "data source must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		ds := &planv0.DataSource{}
		if !b.takeString(item, "location", field, &ds.Location) ||
			!b.takeString(item, "format", field, &ds.Format) ||
			!b.takeString(item, "selection", field, &ds.SelectionMode) ||
			!b.takeString(item, "partition", field, &ds.PartitionRule) {
			continue
		}
		if !oneOf(ds.Format, dataFormats...) {
			b.diagf(item.get("format"), "PF009", field+".format", "unknown format %q (want %s)", ds.Format, strings.Join(dataFormats, ", "))
			continue
		}
		if ds.SelectionMode != "" && !oneOf(ds.SelectionMode, dataModes...) {
			b.diagf(item.get("selection"), "PF009", field+".selection", "unknown selection %q (want %s)", ds.SelectionMode, strings.Join(dataModes, ", "))
			continue
		}
		if ds.PartitionRule != "" && !oneOf(ds.PartitionRule, data.Partitions...) {
			b.diagf(item.get("partition"), "PF009", field+".partition", "unknown partition %q (want %s)", ds.PartitionRule, strings.Join(data.Partitions, ", "))
			continue
		}
		if ds.SelectionMode == "unique" && (ds.PartitionRule == "none" || ds.PartitionRule == "shared") {
			b.diagf(item.get("partition"), "PF009", field+".partition", "selection unique cannot use partition %s: every shard would send every row", ds.PartitionRule)
			continue
		}
		b.plan.DataSources = append(b.plan.DataSources, ds)
	}
}

// dataFormats and dataModes mirror engine/data's Formats and Modes; the
// compiler keeps its own copy so it does not import the data loader.
var (
	dataFormats = []string{"csv", "jsonl", "generator"}
	dataModes   = []string{"cycle", "sequential", "unique", "random"}
)

func oneOf(v string, set ...string) bool {
	return slices.Contains(set, v)
}

func (b *builder) buildSecrets(doc *yNode) {
	n := doc.get("secrets")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "secrets", "secrets must be a sequence")
		return
	}
	for i, item := range n.items {
		field := fmt.Sprintf("secrets[%d]", i)
		s, ok := item.str()
		if !ok {
			b.diagf(item, "PF009", field, "secret must be a string")
			continue
		}
		if len(s) < len("secret://") || s[:len("secret://")] != "secret://" {
			b.diagf(item, "PF011", field, "inline secret must use a secret:// URI")
			continue
		}
		provider, name, err := data.ParseSecretURI(s)
		if err != nil {
			b.diagf(item, "PF011", field, "%v", err)
			continue
		}
		if provider != "env" && provider != "file" {
			b.diagf(item, "PF011", field, "unknown secret provider %q (want env or file)", provider)
			continue
		}
		if b.secrets == nil {
			b.secrets = map[string]string{}
		}
		if prev, dup := b.secrets[name]; dup && prev != s {
			b.diagf(item, "PF011", field, "secret name %q is declared twice", name)
			continue
		}
		b.secrets[name] = s
	}
}

func (b *builder) buildHooks(doc *yNode) {
	n := doc.get("hooks")
	if n == nil {
		return
	}
	if n.kind != yMap {
		b.diagf(n, "PF009", "hooks", "hooks must be a mapping")
		return
	}
	allowed := map[string]bool{"setup": true, "teardown": true, "sessionInit": true}
	b.unknownKeys(n, "hooks", allowed)
	b.appendHook(n, "setup", "setup")
	b.appendHook(n, "teardown", "teardown")
	if si := n.get("sessionInit"); si != nil {
		// A shell command per journey would dominate the timing it is meant
		// to prepare; per-journey setup belongs in steps.
		b.diagf(si, "PF009", "hooks.sessionInit", "sessionInit hooks are not supported: put per-journey setup in the scenario's steps")
	}
}

func (b *builder) appendHook(hooks *yNode, key, mode string) {
	n := hooks.get(key)
	if n == nil {
		return
	}
	field := "hooks." + key
	if n.kind != ySeq {
		b.diagf(n, "PF009", field, "%s must be a sequence", key)
		return
	}
	for i, item := range n.items {
		s, ok := item.str()
		if !ok {
			b.diagf(item, "PF009", fmt.Sprintf("%s[%d]", field, i), "hook command must be a string")
			continue
		}
		b.plan.DataSources = append(b.plan.DataSources, &planv0.DataSource{
			Location:      mode + ":" + s,
			Format:        "hook",
			SelectionMode: mode,
		})
	}
}

func (b *builder) buildAllowHosts(doc *yNode) {
	n := doc.get("allowHosts")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "allowHosts", "allowHosts must be a sequence")
		return
	}
	for i, item := range n.items {
		s, ok := item.str()
		if !ok {
			b.diagf(item, "PF009", fmt.Sprintf("allowHosts[%d]", i), "host must be a string")
			continue
		}
		b.plan.DataSources = append(b.plan.DataSources, &planv0.DataSource{
			Location: s,
			Format:   "allow",
		})
	}
}

// stagesWorkload lowers a stages list into the scheduler's
// "stages:<start>/s,<dur>:<target>/s,..." workload token.
//
//	startRate: 0/s        # optional
//	stages:
//	  - duration: 30s
//	    target: 100/s
func (b *builder) stagesWorkload(item, n *yNode, field string) (string, bool) {
	if n.kind != ySeq || len(n.items) == 0 {
		b.diagf(n, "PF009", field+".stages", "stages must be a non-empty sequence")
		return "", false
	}
	start := "0/s"
	if sr := item.get("startRate"); sr != nil {
		s, ok := sr.str()
		if !ok {
			b.diagf(sr, "PF009", field+".startRate", "startRate must be a rate like 10/s")
			return "", false
		}
		start = s
	}
	parts := []string{"stages:" + start}
	for j, st := range n.items {
		at := fmt.Sprintf("%s.stages[%d]", field, j)
		if st == nil || st.kind != yMap {
			b.diagf(st, "PF009", at, "stage must be a mapping with duration and target")
			return "", false
		}
		b.unknownKeys(st, at, map[string]bool{"duration": true, "target": true})
		dn, tn := st.get("duration"), st.get("target")
		if dn == nil || tn == nil {
			b.diagf(st, "PF009", at, "stage needs duration and target")
			return "", false
		}
		d, ok1 := dn.str()
		t, ok2 := tn.str()
		if !ok1 || !ok2 {
			b.diagf(st, "PF009", at, "stage duration and target must be strings like 30s and 100/s")
			return "", false
		}
		parts = append(parts, d+":"+t)
	}
	s := strings.Join(parts, ",")
	if err := scheduler.ValidateWorkload(s); err != nil {
		b.diagf(n, "PF016", field+".stages", "%v", err)
		return "", false
	}
	return s, true
}

// usersWorkload lowers a closed-loop users block. Either a fixed count,
// optionally started evenly over rampUp (JMeter's ramp-up):
//
//	users: {count: 50, rampUp: 30s, think: 1s, iterations: 10}
//
// where the optional iterations caps each user's journeys (JMeter's loop
// count, k6's per-vu-iterations), or a user target that follows stages (k6 ramping-vus):
//
//	users:
//	  start: 0
//	  think: 1s
//	  stages:
//	    - {duration: 1m, target: 50}
//	    - {duration: 5m, target: 50}
//	    - {duration: 30s, target: 0}
func (b *builder) usersWorkload(n *yNode, field string) (string, bool) {
	if n.kind != yMap {
		b.diagf(n, "PF009", field, "users must be a mapping")
		return "", false
	}
	b.unknownKeys(n, field, map[string]bool{"count": true, "rampUp": true, "think": true, "start": true, "stages": true, "iterations": true})
	think, ok := b.usersDuration(n, field, "think")
	if !ok {
		return "", false
	}
	var s string
	if stages := n.get("stages"); stages != nil {
		s, ok = b.usersStagesWorkload(n, stages, field, think)
	} else {
		s, ok = b.usersCountWorkload(n, field, think)
	}
	if !ok {
		return "", false
	}
	if err := scheduler.ValidateWorkload(s); err != nil {
		b.diagf(n, "PF016", field, "%v", err)
		return "", false
	}
	return s, true
}

// usersDuration reads the users block's duration option key ("" when it
// is unset) and checks it.
func (b *builder) usersDuration(n *yNode, field, key string) (string, bool) {
	dn := n.get(key)
	if dn == nil {
		return "", true
	}
	d, ok := dn.str()
	if !ok {
		b.diagf(dn, "PF009", field+"."+key, "%s must be a duration like 30s", key)
		return "", false
	}
	return d, b.checkUsersDuration(n, field, key, d)
}

// usersStagesWorkload lowers a users block with stages to a vustages
// workload.
func (b *builder) usersStagesWorkload(n, stages *yNode, field, think string) (string, bool) {
	if c := n.get("count"); c != nil {
		b.diagf(c, "PF016", field+".count", "set either count or stages")
		return "", false
	}
	if r := n.get("rampUp"); r != nil {
		b.diagf(r, "PF016", field+".rampUp", "rampUp goes with count; stages set their own ramps")
		return "", false
	}
	if it := n.get("iterations"); it != nil {
		b.diagf(it, "PF016", field+".iterations", "iterations goes with count")
		return "", false
	}
	start := uint32(0)
	if sn := n.get("start"); sn != nil {
		v, ok := sn.uint32()
		if !ok {
			b.diagf(sn, "PF009", field+".start", "start must be a user count")
			return "", false
		}
		start = v
	}
	if stages.kind != ySeq || len(stages.items) == 0 {
		b.diagf(stages, "PF009", field+".stages", "stages must be a non-empty sequence")
		return "", false
	}
	parts := []string{fmt.Sprintf("vustages:%d", start)}
	for j, st := range stages.items {
		at := fmt.Sprintf("%s.stages[%d]", field, j)
		if st == nil || st.kind != yMap {
			b.diagf(st, "PF009", at, "stage must be a mapping with duration and target")
			return "", false
		}
		b.unknownKeys(st, at, map[string]bool{"duration": true, "target": true})
		dn, tn := st.get("duration"), st.get("target")
		d, ok1 := dn.str()
		t, ok2 := tn.uint32()
		if dn == nil || tn == nil || !ok1 || !ok2 {
			b.diagf(st, "PF009", at, "stage needs a duration like 30s and a target user count")
			return "", false
		}
		parts = append(parts, fmt.Sprintf("%s:%d", d, t))
	}
	if think != "" {
		parts = append(parts, "think="+think)
	}
	return strings.Join(parts, ","), true
}

// usersCountWorkload lowers a users block with a count to a vus workload.
func (b *builder) usersCountWorkload(n *yNode, field, think string) (string, bool) {
	cn := n.get("count")
	count, ok := cn.positiveUint32()
	if cn == nil || !ok {
		b.diagf(n, "PF009", field+".count", "users needs a positive count, or stages")
		return "", false
	}
	if sn := n.get("start"); sn != nil {
		b.diagf(sn, "PF016", field+".start", "start goes with stages")
		return "", false
	}
	ramp, ok := b.usersDuration(n, field, "rampUp")
	if !ok {
		return "", false
	}
	s := fmt.Sprintf("vus:%d", count)
	if think != "" {
		s += ",think=" + think
	}
	if ramp != "" {
		s += ",rampUp=" + ramp
	}
	if it := n.get("iterations"); it != nil {
		k, ok := it.uint64()
		if !ok || k == 0 {
			b.diagf(it, "PF009", field+".iterations", "iterations must be a positive whole number")
			return "", false
		}
		s += fmt.Sprintf(",iterations=%d", k)
	}
	return s, true
}

// requestTemplate builds a JSON request payload template,
// {"url":...,"method":...,"headers":{...},"body":...}, for an op that sets a
// method, headers or a body. Every string may hold {{slot}} substitutions;
// the slot values are JSON-escaped when rendered.
func (b *builder) requestTemplate(n *yNode, url string, slots uint32, urlNode *yNode, field string) uint32 {
	var segs []*planv0.TemplateSegment
	add := func(s string) { segs = append(segs, literalSegment(s)) }
	str := func(raw string, at *yNode, f string) {
		add(`"`)
		segs = append(segs, b.templateSegments(raw, slots, at, f, true)...)
		add(`"`)
	}
	add(`{"url":`)
	str(url, urlNode, field+".url")
	if mn := n.get("method"); mn != nil {
		m, ok := mn.str()
		if !ok || m == "" {
			b.diagf(mn, "PF009", field+".method", "method must be a non-empty string")
		} else {
			add(`,"method":`)
			add(`"` + jsonInner(strings.ToUpper(m)) + `"`)
		}
	}
	if hn := n.get("headers"); hn != nil {
		if hn.kind != yMap {
			b.diagf(hn, "PF009", field+".headers", "headers must be a mapping of name to value")
		} else {
			add(`,"headers":{`)
			keys := append([]string(nil), hn.keys...)
			slices.Sort(keys)
			for i, k := range keys {
				v, ok := hn.vals[k].str()
				if !ok {
					b.diagf(hn.vals[k], "PF009", field+".headers."+k, "header value must be a string")
					continue
				}
				if i > 0 {
					add(",")
				}
				add(`"` + jsonInner(k) + `":`)
				str(v, hn.vals[k], field+".headers."+k)
			}
			add("}")
		}
	}
	if bn := n.get("body"); bn != nil {
		v, ok := bn.str()
		if !ok {
			b.diagf(bn, "PF009", field+".body", "body must be a string (use a YAML block scalar for JSON)")
		} else {
			add(`,"body":`)
			str(v, bn, field+".body")
		}
	}
	if en := n.get("expectStatus"); en != nil {
		codes := b.expectStatus(en, field+".expectStatus")
		if len(codes) > 0 {
			add(`,"expect_status":["` + strings.Join(codes, `","`) + `"]`)
		}
	}
	for _, key := range []string{"query", "form"} {
		if pn := n.get(key); pn != nil && pn.kind == yMap {
			add(`,"` + key + `":`)
			segs = append(segs, b.payloadValue(pn, slots, field+"."+key, 0)...)
		}
	}
	if mn := n.get("multipart"); mn != nil && mn.kind == yMap && len(mn.keys) > 0 {
		add(`,"multipart":`)
		segs = append(segs, b.multipartTemplate(mn, slots, field+".multipart")...)
	}
	if jn := n.get("json"); jn != nil && (jn.kind == yMap || jn.kind == ySeq) {
		add(`,"json":`)
		segs = append(segs, b.payloadValue(jn, slots, field+".json", 0)...)
	}
	segs = append(segs, b.payloadSegments(n.get("payload"), slots, field+".payload")...)
	add("}")
	id := uint32(len(b.plan.Templates))
	b.plan.Templates = append(b.plan.Templates, &planv0.Template{Segments: mergeLiterals(segs)})
	return id
}

// expectStatus reads a step's expectStatus: one code or class, or a sequence
// of them. A code is 100..599; a class is "1xx".."5xx".
func (b *builder) expectStatus(n *yNode, field string) []string {
	items := []*yNode{n}
	if n.kind == ySeq {
		items = n.items
	}
	if len(items) == 0 {
		b.diagf(n, "PF009", field, "expectStatus must list at least one status")
		return nil
	}
	var out []string
	for i, it := range items {
		f := field
		if n.kind == ySeq {
			f = fmt.Sprintf("%s[%d]", field, i)
		}
		s, ok := "", false
		if it != nil {
			s, ok = it.str()
			if v, isInt := it.uint32(); !ok && isInt {
				s, ok = strconv.FormatUint(uint64(v), 10), true
			}
		}
		s = strings.ToLower(strings.TrimSpace(s))
		if !ok || !validStatusSpec(s) {
			b.diagf(it, "PF009", f, "expectStatus entries are codes 100-599 or classes like 2xx")
			continue
		}
		out = append(out, s)
	}
	return out
}

func validStatusSpec(s string) bool {
	if len(s) != 3 || s[0] < '1' || s[0] > '5' {
		return false
	}
	if s[1:] == "xx" {
		return true
	}
	return s[1] >= '0' && s[1] <= '9' && s[2] >= '0' && s[2] <= '9'
}

// mergeLiterals joins adjacent literal segments.
func mergeLiterals(segs []*planv0.TemplateSegment) []*planv0.TemplateSegment {
	out := segs[:0:0]
	for _, s := range segs {
		if l, ok := s.GetPart().(*planv0.TemplateSegment_Literal); ok && len(out) > 0 {
			if prev, ok := out[len(out)-1].GetPart().(*planv0.TemplateSegment_Literal); ok {
				joined := append(append([]byte(nil), prev.Literal...), l.Literal...)
				out[len(out)-1] = literalSegment(string(joined))
				continue
			}
		}
		out = append(out, s)
	}
	return out
}

// relToRoot writes file relative to the directory of root. Both are
// slash-separated display paths.
func relToRoot(file, root string) string {
	dir := filepath.Dir(filepath.FromSlash(root))
	rel, err := filepath.Rel(dir, filepath.FromSlash(file))
	if err != nil {
		return file
	}
	return filepath.ToSlash(rel)
}
