package compiler

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/ast"
	"github.com/goccy/go-yaml/parser"
)

type yKind int

const (
	yNull yKind = iota
	yBool
	yInt
	yFloat
	yString
	ySeq
	yMap
)

// yNode is a YAML value with the source position of its token.
type yNode struct {
	kind  yKind
	file  string
	line  int
	col   int
	boolV bool
	neg   bool
	huge  bool
	intV  int64
	uintV uint64
	float float64
	strV  string
	items []*yNode
	keys  []string
	vals  map[string]*yNode
}

func (n *yNode) get(k string) *yNode {
	if n == nil || n.kind != yMap {
		return nil
	}
	return n.vals[k]
}

func (n *yNode) str() (string, bool) {
	if n == nil || n.kind != yString {
		return "", false
	}
	return n.strV, true
}

func (n *yNode) uint32() (uint32, bool) {
	if n == nil || n.kind != yInt || n.neg || n.huge || n.uintV > math.MaxUint32 {
		return 0, false
	}
	return uint32(n.uintV), true
}

func (n *yNode) uint64() (uint64, bool) {
	if n == nil || n.kind != yInt || n.neg || n.huge {
		return 0, false
	}
	return n.uintV, true
}

// fullUint64 is uint64 extended to the whole uint64 range, including the
// values >= 2^63 that the parser marks huge (they do not fit an int64).
func (n *yNode) fullUint64() (uint64, bool) {
	if n == nil || n.kind != yInt || n.neg {
		return 0, false
	}
	return n.uintV, true
}

func (n *yNode) positiveUint32() (uint32, bool) {
	v, ok := n.uint32()
	if !ok || v == 0 {
		return 0, false
	}
	return v, true
}

func (n *yNode) float64() (float64, bool) {
	if n == nil {
		return 0, false
	}
	switch n.kind {
	case yFloat:
		return n.float, true
	case yInt:
		if n.neg {
			return float64(n.intV), true
		}
		if n.huge {
			return 0, false
		}
		return float64(n.uintV), true
	default:
		return 0, false
	}
}

type cycleErr struct{ path string }

func (e *cycleErr) Error() string { return "include cycle: " + e.path }

func loadMerged(paths []string, opt Options) (*yNode, []Diagnostic, error) {
	var (
		merged *yNode
		diags  []Diagnostic
	)
	for i, p := range paths {
		open := p
		if opt.BaseDir != "" && !filepath.IsAbs(p) {
			open = filepath.Join(opt.BaseDir, p)
		}
		open = filepath.Clean(open)
		display := filepath.ToSlash(open)
		n, d, err := loadFile(open, display, nil, filepath.Dir(open), opt.Visit)
		diags = append(diags, d...)
		if err != nil {
			return nil, diags, err
		}
		if n == nil {
			return nil, diags, nil
		}
		if i == 0 {
			merged = n
			continue
		}
		merged = mergeNode(merged, n)
	}
	return merged, diags, nil
}

func loadFile(path, display string, stack []string, root string, visit func(string)) (*yNode, []Diagnostic, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = filepath.Clean(path)
	}
	if slices.Contains(stack, abs) {
		return nil, nil, &cycleErr{path: abs}
	}
	// Includes (any file opened with a non-empty stack) are read through an
	// os.Root so a symlink cannot lead outside the scenario root.
	data, err := readScenarioFile(path, root, len(stack) > 0)
	if err != nil {
		return nil, nil, err
	}
	if len(data) > MaxScenarioBytes {
		return nil, nil, fmt.Errorf("compiler: %s is over the %d byte limit for a scenario file", path, MaxScenarioBytes)
	}
	if visit != nil {
		visit(path)
	}
	if d := flowDepth(data); d > MaxYAMLDepth {
		return nil, []Diagnostic{{Code: "PF009", Message: fmt.Sprintf("YAML nests %d levels deep, over the limit of %d", d, MaxYAMLDepth), File: display, Field: "document", Line: 1, Column: 1}}, nil
	}
	file, err := parser.ParseBytes(data, 0)
	if err != nil {
		return nil, []Diagnostic{parseDiag(display, err)}, nil
	}
	if file == nil || len(file.Docs) == 0 || file.Docs[0] == nil || file.Docs[0].Body == nil {
		return &yNode{kind: yNull, file: display, line: 1, col: 1}, nil, nil
	}
	node, err := convert(file.Docs[0].Body, display)
	if err != nil {
		line, col := safePos(file.Docs[0].Body)
		return nil, []Diagnostic{{
			Code:    "PF009",
			Message: err.Error(),
			File:    display,
			Field:   "document",
			Line:    line,
			Column:  col,
		}}, nil
	}
	if node.kind != yMap && node.kind != yNull {
		return node, nil, nil
	}
	base := &yNode{kind: yMap, file: display, line: node.line, col: node.col, vals: map[string]*yNode{}}
	if node.kind == yMap {
		if inc := node.get("includes"); inc != nil {
			next := append(append([]string{}, stack...), abs)
			expanded, d, err := expandIncludes(inc, path, display, next, root, visit)
			if err != nil || expanded == nil {
				return nil, d, err
			}
			node = stripKey(node, "includes")
			if node.kind == yNull {
				return expanded, d, nil
			}
			return mergeNode(expanded, node), d, nil
		}
	}
	if node.kind == yNull {
		return base, nil, nil
	}
	return stripKey(node, "includes"), nil, nil
}

// errIncludeEscapes marks an include that is lexically under the scenario
// root but resolves outside it, through a symlink.
var errIncludeEscapes = errors.New("include escapes the scenario root")

// readScenarioFile opens path and reads at most one byte past
// MaxScenarioBytes. When contained is set, path is opened relative to root
// through os.OpenInRoot, which refuses symlinks that leave root.
func readScenarioFile(path, root string, contained bool) ([]byte, error) {
	var (
		f   *os.File
		err error
	)
	if contained {
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return nil, errIncludeEscapes
		}
		f, err = os.OpenInRoot(root, rel)
		if err != nil {
			if symlinkEscapes(root, path) {
				return nil, errIncludeEscapes
			}
			if pe, ok := errors.AsType[*fs.PathError](err); ok {
				pe.Op, pe.Path = "open", path
			}
		}
	} else {
		f, err = os.Open(path)
	}
	if err != nil {
		return nil, fmt.Errorf("compiler: read %s: %w", path, err)
	}
	defer f.Close()
	if fi, err := f.Stat(); err == nil && fi.Size() > MaxScenarioBytes {
		return nil, fmt.Errorf("compiler: %s is %d bytes, over the %d byte limit for a scenario file", path, fi.Size(), MaxScenarioBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, MaxScenarioBytes+1))
	if err != nil {
		return nil, fmt.Errorf("compiler: read %s: %w", path, err)
	}
	return data, nil
}

// symlinkEscapes reports whether path, once symlinks are resolved, lies
// outside root. It only picks the diagnostic: the read itself goes through
// os.OpenInRoot, which enforces containment.
func symlinkEscapes(root, path string) bool {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(realRoot, real)
	return err != nil || !filepath.IsLocal(rel)
}

func expandIncludes(inc *yNode, fromPath, fromDisplay string, stack []string, root string, visit func(string)) (*yNode, []Diagnostic, error) {
	if inc.kind != ySeq {
		return nil, []Diagnostic{{
			Code:    "PF009",
			Message: "includes must be a sequence",
			File:    inc.file,
			Field:   "includes",
			Line:    posLine(inc),
			Column:  posCol(inc),
		}}, nil
	}
	base := &yNode{kind: yMap, file: fromDisplay, line: posLine(inc), col: posCol(inc), vals: map[string]*yNode{}}
	var diags []Diagnostic
	for i, item := range inc.items {
		spec, ok := item.str()
		field := fmt.Sprintf("includes[%d]", i)
		if !ok {
			diags = append(diags, Diagnostic{
				Code:    "PF009",
				Message: "include path must be a string",
				File:    item.file,
				Field:   field,
				Line:    posLine(item),
				Column:  posCol(item),
			})
			continue
		}
		resolved, rerr := resolveInclude(root, fromPath, spec)
		if rerr != nil {
			diags = append(diags, Diagnostic{
				Code:    "PF009",
				Message: rerr.Error(),
				File:    item.file,
				Field:   field,
				Line:    posLine(item),
				Column:  posCol(item),
			})
			return nil, diags, nil
		}
		childDisplay := displayJoin(fromDisplay, spec)
		child, d, err := loadFile(resolved, childDisplay, stack, root, visit)
		diags = append(diags, d...)
		if err != nil {
			if errors.Is(err, errIncludeEscapes) {
				diags = append(diags, Diagnostic{
					Code:    "PF009",
					Message: fmt.Sprintf("include %q escapes the scenario root", spec),
					File:    item.file,
					Field:   field,
					Line:    posLine(item),
					Column:  posCol(item),
				})
				return nil, diags, nil
			}
			if _, ok := errors.AsType[*cycleErr](err); ok {
				diags = append(diags, Diagnostic{
					Code:    "PF008",
					Message: fmt.Sprintf("include cycle involving %s", filepath.ToSlash(resolved)),
					File:    item.file,
					Field:   field,
					Line:    posLine(item),
					Column:  posCol(item),
				})
				return nil, diags, nil
			}
			return nil, diags, err
		}
		if child == nil {
			return nil, diags, nil
		}
		if child.kind == yNull {
			continue
		}
		if child.kind != yMap {
			diags = append(diags, Diagnostic{
				Code:    "PF009",
				Message: "included file must be a mapping",
				File:    child.file,
				Field:   field,
				Line:    posLine(child),
				Column:  posCol(child),
			})
			continue
		}
		base = mergeNode(base, child)
	}
	return base, diags, nil
}

func resolveInclude(root, fromFile, spec string) (string, error) {
	if spec == "" || filepath.IsAbs(spec) {
		return "", fmt.Errorf("include %q escapes the scenario root", spec)
	}
	cleaned := filepath.Clean(filepath.Join(filepath.Dir(fromFile), spec))
	rel, err := filepath.Rel(root, cleaned)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("include %q escapes the scenario root", spec)
	}
	return cleaned, nil
}

func displayJoin(fromDisplay, spec string) string {
	if filepath.IsAbs(spec) {
		return filepath.ToSlash(filepath.Clean(spec))
	}
	return filepath.ToSlash(filepath.Clean(filepath.Join(filepath.Dir(filepath.FromSlash(fromDisplay)), spec)))
}

func posLine(n *yNode) int {
	if n == nil || n.line <= 0 {
		return 1
	}
	return n.line
}

func posCol(n *yNode) int {
	if n == nil || n.col <= 0 {
		return 1
	}
	return n.col
}

func parseDiag(file string, err error) Diagnostic {
	line, col := 1, 1
	msg := err.Error()
	if se, ok := errors.AsType[*yaml.SyntaxError](err); ok && se != nil {
		if se.GetMessage() != "" {
			msg = se.GetMessage()
		}
		if tk := se.GetToken(); tk != nil && tk.Position != nil {
			if tk.Position.Line > 0 {
				line = tk.Position.Line
			}
			if tk.Position.Column > 0 {
				col = tk.Position.Column
			}
		}
	}
	return Diagnostic{
		Code:    "PF009",
		Message: msg,
		File:    file,
		Field:   "document",
		Line:    line,
		Column:  col,
	}
}

func stripKey(n *yNode, key string) *yNode {
	if n == nil || n.kind != yMap {
		return n
	}
	if _, ok := n.vals[key]; !ok {
		return n
	}
	delete(n.vals, key)
	keys := make([]string, 0, len(n.keys))
	for _, k := range n.keys {
		if k != key {
			keys = append(keys, k)
		}
	}
	n.keys = keys
	return n
}

func mergeNode(base, over *yNode) *yNode {
	if base == nil || base.kind == yNull {
		return over
	}
	if over == nil || over.kind == yNull {
		return base
	}
	if base.kind == yMap && over.kind == yMap {
		return mergeMap(base, over)
	}
	return over
}

func mergeMap(base, over *yNode) *yNode {
	out := &yNode{
		kind: yMap,
		file: over.file,
		line: over.line,
		col:  over.col,
		vals: map[string]*yNode{},
	}
	if out.line <= 0 {
		out.line = 1
	}
	if out.col <= 0 {
		out.col = 1
	}
	seen := map[string]bool{}
	for _, k := range base.keys {
		seen[k] = true
		bv := base.vals[k]
		if ov, ok := over.vals[k]; ok {
			if bv != nil && ov != nil && bv.kind == yMap && ov.kind == yMap {
				out.vals[k] = mergeMap(bv, ov)
			} else {
				out.vals[k] = ov
			}
		} else {
			out.vals[k] = bv
		}
		out.keys = append(out.keys, k)
	}
	for _, k := range over.keys {
		if seen[k] {
			continue
		}
		out.keys = append(out.keys, k)
		out.vals[k] = over.vals[k]
	}
	return out
}

// MaxScenarioBytes bounds one scenario or include file, and MaxYAMLDepth
// how deeply its collections may nest, so a hostile file (through the MCP
// server, say) cannot exhaust memory or the parser's stack.
const (
	MaxScenarioBytes = 4 << 20
	MaxYAMLDepth     = 64
)

// flowDepth is the deepest nesting of flow collections ([ and {) outside
// quoted strings and comments. Block nesting costs indentation, which the
// size cap already bounds.
func flowDepth(data []byte) int {
	depth, maxDepth := 0, 0
	var quote byte
	comment := false
	for i, c := range data {
		switch {
		case comment:
			if c == '\n' {
				comment = false
			}
		case quote != 0:
			if c == quote && (quote == '\'' || i == 0 || data[i-1] != '\\') {
				quote = 0
			}
		case (c == '"' || c == '\'') && (i == 0 || strings.IndexByte(" \t\n:[{,-", data[i-1]) >= 0):
			// A quoted scalar starts after a separator; an apostrophe
			// inside a plain scalar (it's) is not a quote.
			quote = c
		case c == '#' && (i == 0 || data[i-1] == ' ' || data[i-1] == '\t' || data[i-1] == '\n'):
			comment = true
		case c == '[' || c == '{':
			depth++
			if depth > maxDepth {
				maxDepth = depth
			}
		case c == ']' || c == '}':
			if depth > 0 {
				depth--
			}
		}
	}
	return maxDepth
}

func convert(n ast.Node, file string) (*yNode, error) {
	return convertDepth(n, file, 0)
}

func convertDepth(n ast.Node, file string, depth int) (*yNode, error) {
	if depth > MaxYAMLDepth {
		return nil, fmt.Errorf("YAML nests more than %d levels deep", MaxYAMLDepth)
	}
	convert := func(n ast.Node, file string) (*yNode, error) { return convertDepth(n, file, depth+1) }
	if n == nil {
		return &yNode{kind: yNull, file: file, line: 1, col: 1}, nil
	}
	line, col := safePos(n)
	switch t := n.(type) {
	case *ast.DocumentNode:
		if t.Body == nil {
			return &yNode{kind: yNull, file: file, line: 1, col: 1}, nil
		}
		return convert(t.Body, file)
	case *ast.NullNode:
		return &yNode{kind: yNull, file: file, line: line, col: col}, nil
	case *ast.BoolNode:
		return &yNode{kind: yBool, file: file, line: line, col: col, boolV: t.Value}, nil
	case *ast.IntegerNode:
		yn := &yNode{kind: yInt, file: file, line: line, col: col}
		switch v := t.Value.(type) {
		case uint64:
			yn.uintV = v
			if v > uint64(math.MaxInt64) {
				yn.huge = true
			} else {
				yn.intV = int64(v)
			}
		case int64:
			yn.intV = v
			if v < 0 {
				yn.neg = true
			} else {
				yn.uintV = uint64(v)
			}
		default:
			return nil, fmt.Errorf("unsupported integer %T", t.Value)
		}
		return yn, nil
	case *ast.FloatNode:
		return &yNode{kind: yFloat, file: file, line: line, col: col, float: t.Value}, nil
	case *ast.StringNode:
		return &yNode{kind: yString, file: file, line: line, col: col, strV: t.Value}, nil
	case *ast.LiteralNode:
		if t.Value == nil {
			return &yNode{kind: yString, file: file, line: line, col: col}, nil
		}
		return convert(t.Value, file)
	case *ast.AnchorNode:
		return convert(t.Value, file)
	case *ast.TagNode:
		return convert(t.Value, file)
	case *ast.AliasNode:
		return nil, fmt.Errorf("YAML aliases are not supported")
	case *ast.MappingNode:
		yn := &yNode{kind: yMap, file: file, line: line, col: col, vals: map[string]*yNode{}}
		for _, mv := range t.Values {
			if mv == nil || mv.Key == nil {
				continue
			}
			key, kline, kcol := mapKey(mv.Key)
			val, err := convert(mv.Value, file)
			if err != nil {
				return nil, err
			}
			if val == nil {
				val = &yNode{kind: yNull, file: file, line: kline, col: kcol}
			}
			if _, exists := yn.vals[key]; exists {
				yn.vals[key] = val
				continue
			}
			yn.keys = append(yn.keys, key)
			yn.vals[key] = val
		}
		return yn, nil
	case *ast.SequenceNode:
		yn := &yNode{kind: ySeq, file: file, line: line, col: col}
		for _, v := range t.Values {
			item, err := convert(v, file)
			if err != nil {
				return nil, err
			}
			yn.items = append(yn.items, item)
		}
		return yn, nil
	default:
		return nil, fmt.Errorf("unsupported YAML node %s", n.Type())
	}
}

func mapKey(k ast.Node) (string, int, int) {
	line, col := safePos(k)
	switch t := k.(type) {
	case *ast.StringNode:
		return t.Value, line, col
	case ast.ScalarNode:
		return fmt.Sprint(t.GetValue()), line, col
	default:
		if tk := k.GetToken(); tk != nil {
			return tk.Value, line, col
		}
		return "", line, col
	}
}

// safePos reads line and column from node.GetToken().Position.
// Block nodes and empty documents can have a nil token; those fall back to 1:1.
func safePos(n ast.Node) (int, int) {
	if n == nil {
		return 1, 1
	}
	if d, ok := n.(*ast.DocumentNode); ok {
		if d.Body == nil {
			return 1, 1
		}
		return safePos(d.Body)
	}
	tk := n.GetToken()
	if tk == nil || tk.Position == nil {
		switch m := n.(type) {
		case *ast.MappingNode:
			if len(m.Values) > 0 && m.Values[0].Key != nil {
				return safePos(m.Values[0].Key)
			}
		case *ast.SequenceNode:
			if len(m.Values) > 0 {
				return safePos(m.Values[0])
			}
		}
		return 1, 1
	}
	line, col := tk.Position.Line, tk.Position.Column
	if line <= 0 {
		line = 1
	}
	if col <= 0 {
		col = 1
	}
	return line, col
}
