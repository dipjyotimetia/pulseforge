// Package cel implements the PulseForge plan expression subset (ADR-006).
package cel

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

// DefaultStepBudget is the maximum evaluation cost for a single expression.
const DefaultStepBudget uint64 = 256

// Env wraps a type-checked CEL environment with PulseForge builtins.
type Env struct {
	inner *cel.Env
	// progs caches compiled programs by budget and source. A plan has a
	// fixed set of expressions, so the cache stays small, and compiling
	// (parse, type-check, plan) costs far more than evaluating.
	progs sync.Map // progKey -> cel.Program
	nProg atomic.Int64
}

type progKey struct {
	expr   string
	budget uint64
}

// maxCachedPrograms bounds the cache for callers that evaluate arbitrary,
// unbounded sets of expressions.
const maxCachedPrograms = 4096

func (e *Env) program(expr string, budget uint64) (cel.Program, error) {
	key := progKey{expr, budget}
	if p, ok := e.progs.Load(key); ok {
		return p.(cel.Program), nil
	}
	ast, err := e.Compile(expr)
	if err != nil {
		return nil, err
	}
	prg, err := e.inner.Program(ast, cel.CostLimit(budget))
	if err != nil {
		return nil, err
	}
	if e.nProg.Load() < maxCachedPrograms {
		if _, loaded := e.progs.LoadOrStore(key, prg); !loaded {
			e.nProg.Add(1)
		}
	}
	return prg, nil
}

// NewEnv builds the fixed function library and standard CEL operators.
func NewEnv() (*Env, error) {
	e, err := cel.NewEnv(
		cel.Variable("seed", cel.IntType),
		cel.Variable("shard", cel.IntType),
		cel.Variable("arrival_index", cel.IntType),
		cel.Variable("slots", cel.ListType(cel.StringType)),
		cel.Function("sha256",
			cel.Overload("sha256_string", []*cel.Type{cel.StringType}, cel.StringType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.ValOrErr(v, "sha256: string required")
					}
					sum := sha256.Sum256([]byte(s))
					return types.String(hex.EncodeToString(sum[:]))
				})),
		),
		cel.Function("hmac_sha256",
			cel.Overload("hmac_sha256_string_string", []*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
				cel.BinaryBinding(func(key, msg ref.Val) ref.Val {
					k, ok1 := key.(types.String)
					m, ok2 := msg.(types.String)
					if !ok1 || !ok2 {
						return types.ValOrErr(key, "hmac_sha256: string key and message required")
					}
					mac := hmac.New(sha256.New, []byte(k))
					_, _ = mac.Write([]byte(m))
					return types.String(hex.EncodeToString(mac.Sum(nil)))
				})),
		),
		cel.Function("base64_encode",
			cel.Overload("base64_encode_string", []*cel.Type{cel.StringType}, cel.StringType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.ValOrErr(v, "base64_encode: string required")
					}
					return types.String(base64.StdEncoding.EncodeToString([]byte(s)))
				})),
		),
		cel.Function("base64_decode",
			cel.Overload("base64_decode_string", []*cel.Type{cel.StringType}, cel.StringType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.ValOrErr(v, "base64_decode: string required")
					}
					b, err := base64.StdEncoding.DecodeString(string(s))
					if err != nil {
						return types.NewErr("base64_decode: %v", err)
					}
					return types.String(string(b))
				})),
		),
		cel.Function("hex_encode",
			cel.Overload("hex_encode_string", []*cel.Type{cel.StringType}, cel.StringType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.ValOrErr(v, "hex_encode: string required")
					}
					return types.String(hex.EncodeToString([]byte(s)))
				})),
		),
		cel.Function("hex_decode",
			cel.Overload("hex_decode_string", []*cel.Type{cel.StringType}, cel.StringType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.ValOrErr(v, "hex_decode: string required")
					}
					b, err := hex.DecodeString(string(s))
					if err != nil {
						return types.NewErr("hex_decode: %v", err)
					}
					return types.String(string(b))
				})),
		),
		cel.Function("format_time_unix_nano",
			cel.Overload("format_time_unix_nano_int_string", []*cel.Type{cel.IntType, cel.StringType}, cel.StringType,
				cel.BinaryBinding(func(ts, layout ref.Val) ref.Val {
					n, ok1 := ts.(types.Int)
					lay, ok2 := layout.(types.String)
					if !ok1 || !ok2 {
						return types.ValOrErr(ts, "format_time_unix_nano: int timestamp and string layout required")
					}
					t := time.Unix(0, int64(n)).UTC()
					return types.String(t.Format(string(lay)))
				})),
		),
		cel.Function("uuid_from_seed",
			cel.Overload("uuid_from_seed_int_int_int", []*cel.Type{cel.IntType, cel.IntType, cel.IntType}, cel.StringType,
				cel.FunctionBinding(func(args ...ref.Val) ref.Val {
					if len(args) != 3 {
						return types.NewErr("uuid_from_seed: expected 3 arguments")
					}
					seed, sOK := args[0].(types.Int)
					shard, shOK := args[1].(types.Int)
					idx, iOK := args[2].(types.Int)
					if !sOK || !shOK || !iOK {
						return types.NewErr("uuid_from_seed: int arguments required")
					}
					return types.String(deterministicUUID(int64(seed), int64(shard), int64(idx)))
				})),
		),
		cel.Function("seeded_random",
			cel.Overload("seeded_random_int_int_int", []*cel.Type{cel.IntType, cel.IntType, cel.IntType}, cel.DoubleType,
				cel.FunctionBinding(func(args ...ref.Val) ref.Val {
					if len(args) != 3 {
						return types.NewErr("seeded_random: expected 3 arguments")
					}
					seed, sOK := args[0].(types.Int)
					shard, shOK := args[1].(types.Int)
					idx, iOK := args[2].(types.Int)
					if !sOK || !shOK || !iOK {
						return types.NewErr("seeded_random: int arguments required")
					}
					return types.Double(seededUnit(int64(seed), int64(shard), int64(idx)))
				})),
		),
	)
	if err != nil {
		return nil, err
	}
	return &Env{inner: e}, nil
}

func deterministicUUID(seed, shard, arrivalIdx int64) string {
	h := fnv.New128a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(shard))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(arrivalIdx))
	_, _ = h.Write(buf[:])
	sum := h.Sum(nil)
	// RFC 4122 variant nibble for uuid-like layout.
	sum[6] = (sum[6] & 0x0f) | 0x40
	sum[8] = (sum[8] & 0x3f) | 0x80
	hexStr := hex.EncodeToString(sum[:16])
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hexStr[0:8], hexStr[8:12], hexStr[12:16], hexStr[16:20], hexStr[20:32])
}

func seededUnit(seed, shard, arrivalIdx int64) float64 {
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(shard))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(arrivalIdx))
	_, _ = h.Write(buf[:])
	return unitFromBits(binary.LittleEndian.Uint64(h.Sum(nil)))
}

// unitFromBits maps u to [0,1). The division rounds to exactly 1.0 for the
// top 1024 values of u; those are clamped just below 1 so the range holds
// without changing any other seed's value.
func unitFromBits(u uint64) float64 {
	f := float64(u) / float64(^uint64(0))
	if f >= 1 {
		return math.Nextafter(1, 0)
	}
	return f
}

// Compile type-checks expr in the environment.
func (e *Env) Compile(expr string) (*cel.Ast, error) {
	ast, issues := e.inner.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	return ast, nil
}

// Eval type-checks and evaluates expr with vars under DefaultStepBudget.
func Eval(e *Env, expr string, vars map[string]any) (any, error) {
	return e.EvalWithBudget(expr, vars, DefaultStepBudget)
}

// EvalWithBudget type-checks and evaluates expr with a custom step budget.
func (e *Env) EvalWithBudget(expr string, vars map[string]any, budget uint64) (any, error) {
	prg, err := e.program(expr, budget)
	if err != nil {
		return nil, err
	}
	out, _, err := prg.Eval(vars)
	if err != nil {
		return nil, err
	}
	if types.IsError(out) {
		return nil, out.(*types.Err)
	}
	return out.Value(), nil
}

// RandomUUID returns a random UUID v4 string (non-deterministic helper for plans).
func RandomUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	hexStr := hex.EncodeToString(b[:])
	return strings.ToLower(fmt.Sprintf("%s-%s-%s-%s-%s",
		hexStr[0:8], hexStr[8:12], hexStr[12:16], hexStr[16:20], hexStr[20:32])), nil
}
