package compiler

import (
	"errors"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	pfcel "github.com/dipjyotimetia/typhon/internal/cel"
	"google.golang.org/protobuf/encoding/protojson"
)

// Options controls compilation. BaseDir is the include root; an empty
// BaseDir means the directory of paths[0]. Includes are resolved relative
// to the file that names them. When BaseDir is set, relative input paths
// are opened under that directory.
type Options struct {
	BaseDir string // include root; empty means the directory of paths[0]
	// Visit, when set, is called with the path of every scenario file read,
	// inputs and includes alike, in read order. A file included twice is
	// reported twice.
	Visit func(path string)
	// DataRoot, when set, confines data files to it, as a hosted
	// controller does for a submitted plan: a dataSources location that
	// is absolute or resolves outside DataRoot is a diagnostic, and the
	// compiler reads data headers only through an os.Root on it.
	DataRoot string
}

// Compile merges paths[0] with overlay paths, lowers the document to a Plan,
// and stamps Header.ContentDigest. I/O failures return a non-nil error.
// Static findings return a nil plan, the diagnostics, and a non-nil error.
func Compile(paths []string, opt Options) (*planv0.Plan, []Diagnostic, error) {
	plan, diags, err := compile(paths, opt)
	if err != nil {
		return nil, diags, err
	}
	if len(diags) > 0 {
		return nil, diags, diags[0]
	}
	return plan, nil, nil
}

// Validate runs the same pipeline as Compile and returns diagnostics.
// When the inputs parsed far enough to report findings, err is nil.
func Validate(paths []string, opt Options) ([]Diagnostic, error) {
	_, diags, err := compile(paths, opt)
	return diags, err
}

func compile(paths []string, opt Options) (*planv0.Plan, []Diagnostic, error) {
	if len(paths) == 0 {
		return nil, nil, errors.New("compiler: no paths")
	}
	doc, diags, err := loadMerged(paths, opt)
	if err != nil {
		return nil, diags, err
	}
	if doc == nil {
		return nil, diags, nil
	}
	env, err := pfcel.NewEnv()
	if err != nil {
		return nil, diags, err
	}
	plan, more := build(doc, env, opt.DataRoot)
	diags = append(diags, more...)
	if len(diags) > 0 {
		return nil, diags, nil
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return nil, nil, err
	}
	if plan.Header == nil {
		plan.Header = &planv0.Header{}
	}
	plan.Header.ContentDigest = append([]byte(nil), sum[:]...)
	return plan, nil, nil
}

// LoadPlanJSON unmarshals a plan, rejecting unknown fields, and stamps the
// content digest. It does not run YAML checks.
func LoadPlanJSON(data []byte) (*planv0.Plan, error) {
	plan := &planv0.Plan{}
	opts := protojson.UnmarshalOptions{DiscardUnknown: false}
	if err := opts.Unmarshal(data, plan); err != nil {
		return nil, err
	}
	if plan.Header == nil {
		plan.Header = &planv0.Header{}
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return nil, err
	}
	plan.Header.ContentDigest = append([]byte(nil), sum[:]...)
	return plan, nil
}
