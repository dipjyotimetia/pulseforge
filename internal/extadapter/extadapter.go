// Package extadapter describes adapters a plan declares itself: sidecar
// processes, written in any language against the adapter.v0 contract, that
// the run starts (or dials) and routes the plan's ops to by adapter.
//
// The compiler writes a sidecar's launch spec into its capability's options
// under reserved "pf." keys; the run reads it back with FromPlan. Both sides
// share this package so the keys cannot drift.
package extadapter

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// Reserved capability option keys. Options under ReservedPrefix are the
// engine's and never reach the adapter's Prepare.
const (
	ReservedPrefix = "pf."
	// KeyCommand is the sidecar's command line, as a JSON array of strings.
	KeyCommand = "pf.sidecar.command"
	// KeySocket is the unix socket of a sidecar that is already running.
	KeySocket = "pf.sidecar.socket"
)

// LockFile is the file, next to the plan, that pins sidecar binaries.
const LockFile = "adapters.lock"

// Builtin are the adapters the engine runs in process. A plan cannot
// declare a sidecar under one of these names.
var Builtin = []string{"http", "grpc", "grpcstream", "websocket", "kafka", "pubsub", "temporal", "driver"}

// IsBuiltin reports whether name is an in-process adapter.
func IsBuiltin(name string) bool { return slices.Contains(Builtin, name) }

var nameRE = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

// ValidName reports whether name can name a declared adapter: lowercase
// letters, digits, '_' and '-', starting with a letter, at most 32 bytes.
// It becomes a socket file name and a log prefix.
func ValidName(name string) bool { return nameRE.MatchString(name) }

var optionKeyRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// EngineOptions are the settings the run passes to every adapter's
// Prepare. A declared adapter's options cannot override them.
var EngineOptions = []string{"allow_hosts", "lab", "synthetic", "max_idle_per_host", "captures", "default_timeout"}

// ValidOptionKey reports whether key can be a declared adapter's option.
func ValidOptionKey(key string) bool {
	return optionKeyRE.MatchString(key) && !strings.HasPrefix(key, ReservedPrefix) && !slices.Contains(EngineOptions, key)
}

// Sidecar is one declared adapter, as the plan carries it.
type Sidecar struct {
	// ID is the capability index, the value of Step.adapter_id.
	ID   uint32
	Name string
	// Command is the program and its arguments; empty when Socket is set.
	Command []string
	// Socket is the unix socket of an adapter that is already listening.
	Socket string
	// Kinds are the op kinds the plan declared for it, if any.
	Kinds []string
}

// IsSidecar reports whether a capability declares a sidecar.
func IsSidecar(c *planv0.Capability) bool {
	o := c.GetOptions()
	return o[KeyCommand] != "" || o[KeySocket] != ""
}

// FromPlan returns the plan's declared adapters in capability order.
func FromPlan(plan *planv0.Plan) ([]Sidecar, error) {
	var out []Sidecar
	for i, c := range plan.GetCapabilities() {
		if !IsSidecar(c) {
			continue
		}
		s := Sidecar{ID: uint32(i), Name: c.GetAdapter(), Socket: c.GetOptions()[KeySocket], Kinds: c.GetOperationKinds()}
		if raw := c.GetOptions()[KeyCommand]; raw != "" {
			if err := json.Unmarshal([]byte(raw), &s.Command); err != nil || len(s.Command) == 0 || s.Command[0] == "" {
				return nil, fmt.Errorf("adapter %s: malformed %s option", s.Name, KeyCommand)
			}
		}
		if (len(s.Command) == 0) == (s.Socket == "") {
			return nil, fmt.Errorf("adapter %s: set exactly one of sidecar.command and sidecar.socket", s.Name)
		}
		if !ValidName(s.Name) || IsBuiltin(s.Name) {
			return nil, fmt.Errorf("adapter %q cannot be a sidecar name", s.Name)
		}
		if s.ID == 0 {
			// Steps that name no adapter (streams) carry adapter id 0.
			return nil, fmt.Errorf("adapter %s: a sidecar cannot be the plan's first capability", s.Name)
		}
		out = append(out, s)
	}
	return out, nil
}

// EncodeCommand is the KeyCommand option value for a command line.
func EncodeCommand(cmd []string) string {
	raw, _ := json.Marshal(cmd)
	return string(raw)
}

// AdapterConfig drops the reserved keys from a capability's options,
// leaving what the adapter's Prepare receives.
func AdapterConfig(opts map[string]string) map[string]string {
	out := make(map[string]string, len(opts))
	for k, v := range opts {
		if !strings.HasPrefix(k, ReservedPrefix) {
			out[k] = v
		}
	}
	return out
}

// Lock is adapters.lock: the sha256 of each pinned adapter binary.
type Lock struct {
	Adapters []LockEntry `json:"adapters"`
}

// LockEntry pins one adapter.
type LockEntry struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// ErrNotLocked means the lock has no entry for the adapter.
var ErrNotLocked = errors.New("is not pinned in " + LockFile)

// ReadLock reads a lock file.
func ReadLock(path string) (Lock, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Lock{}, err
	}
	var l Lock
	if err := json.Unmarshal(raw, &l); err != nil {
		return Lock{}, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

// Verify checks digest against the first entry for name.
func (l Lock) Verify(name, digest string) error {
	for _, a := range l.Adapters {
		if a.Name == name {
			if a.Digest != digest {
				return fmt.Errorf("adapter %s: digest mismatch: the binary is %s, %s pins %s", name, digest, LockFile, a.Digest)
			}
			return nil
		}
	}
	return fmt.Errorf("adapter %s %w", name, ErrNotLocked)
}

// FileDigest is the hex sha256 of a file, the digest adapters.lock holds.
func FileDigest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
