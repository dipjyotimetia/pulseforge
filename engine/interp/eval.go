package interp

import (
	"strconv"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

// exprIndex maps a proto3 id to an expressions-table index.
// Zero means the field is unset. Ids are 1-based so a SET can choose a
// template (ExprId == 0) or an expression (ExprId >= 1).
func exprIndex(id uint32, plan *planv0.Plan) (int, bool) {
	if id == 0 || plan == nil || int(id) > len(plan.Expressions) {
		return 0, false
	}
	e := plan.Expressions[id-1]
	if e == nil || e.Cel == "" {
		return 0, false
	}
	return int(id - 1), true
}

func (s *Session) eval(idx int) (any, bool, error) {
	if s.pool == nil {
		return nil, false, errNilPlan
	}
	env, err := s.pool.environment()
	if err != nil {
		return nil, false, err
	}
	expr := s.plan.Expressions[idx].Cel
	vars := map[string]any{
		"seed":          s.seed,
		"shard":         s.shard,
		"arrival_index": s.arrival,
		"slots":         s.slots,
	}
	v, err := env.EvalWithBudget(expr, vars, pfcel.DefaultStepBudget)
	if err != nil {
		return nil, isBudget(err), err
	}
	return v, false, nil
}

func (s *Session) evalString(idx int) (string, bool, bool) {
	v, budget, err := s.eval(idx)
	if err != nil {
		return "", budget, false
	}
	switch x := v.(type) {
	case string:
		return x, false, true
	default:
		str, ok := formatCEL(v)
		if !ok {
			return "", false, false
		}
		return str, false, true
	}
}

func isBudget(err error) bool {
	if err == nil {
		return false
	}
	return hasSubstr(err.Error(), "cost limit")
}

func hasSubstr(s, sub string) bool {
	if len(sub) == 0 || len(sub) > len(s) {
		return len(sub) == 0
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func formatCEL(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case bool:
		if x {
			return "true", true
		}
		return "false", true
	case int:
		return strconv.FormatInt(int64(x), 10), true
	case int32:
		return strconv.FormatInt(int64(x), 10), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case uint:
		return strconv.FormatUint(uint64(x), 10), true
	case uint32:
		return strconv.FormatUint(uint64(x), 10), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	case float32:
		return strconv.FormatFloat(float64(x), 'f', -1, 32), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	default:
		return "", false
	}
}

func truthy(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	case int:
		return x != 0
	case int32:
		return x != 0
	case int64:
		return x != 0
	case uint:
		return x != 0
	case uint32:
		return x != 0
	case uint64:
		return x != 0
	case float32:
		return x != 0
	case float64:
		return x != 0
	default:
		return v != nil
	}
}
