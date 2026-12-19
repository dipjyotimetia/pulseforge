package run

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/envvar"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/kafka"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"google.golang.org/grpc"
)

// Environment variables for a Kafka cluster when the plan names none.
const (
	EnvKafkaBrokers = "TYPHON_KAFKA_BROKERS"
)

// planKinds returns the kinds the plan's op and stream steps use on the
// built-in adapters. Ops on a declared (sidecar) adapter are left out: their
// kind names are the sidecar's own, and a sidecar's "produce" or "query"
// must not start Kafka or be refused as a moved kind.
func planKinds(plan *planv0.Plan) map[string]bool {
	out := map[string]bool{}
	caps := plan.GetCapabilities()
	for _, st := range plan.GetSteps() {
		if id := int(st.GetAdapterId()); id < len(caps) && extadapter.IsSidecar(caps[id]) {
			continue
		}
		switch st.GetOpcode() {
		case planv0.Opcode_OP, planv0.Opcode_STREAM_OPEN, planv0.Opcode_STREAM_SEND, planv0.Opcode_STREAM_RECV, planv0.Opcode_STREAM_CLOSE:
			out[st.GetKind()] = true
		}
	}
	return out
}

func usesAny(kinds map[string]bool, names ...string) bool {
	for _, n := range names {
		if kinds[n] {
			return true
		}
	}
	return false
}

// planUsesBind reports whether a bind step reads an earlier op's outcome.
// Without one, adapters build capture JSON only for ops with capture rules.
func planUsesBind(plan *planv0.Plan) bool {
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_BIND {
			return true
		}
	}
	return false
}

// unboundOutcomes lists the op steps whose outcome no bind step can read,
// in a plan that has bind steps (nil otherwise: without one, adapters build
// capture JSON only for ops with capture rules anyway). A bind reads the
// outcome of the last op, stream op or await its journey ran, so an op's
// outcome is read when some path from it reaches a bind before another of
// those. Paths follow jumps, both arms of a conditional jump and of a loop;
// a fork's branch starts with no outcome. An adapter may skip building the
// response capture for these steps. Anything the walk cannot follow (a
// step or target out of range, an opcode it does not know) counts as read.
func unboundOutcomes(plan *planv0.Plan) map[*planv0.Step]bool {
	steps := plan.GetSteps()
	if !planUsesBind(plan) {
		return nil
	}
	n := uint32(len(steps))
	produces := func(st *planv0.Step) bool {
		switch st.GetOpcode() {
		case planv0.Opcode_OP, planv0.Opcode_STREAM_OPEN, planv0.Opcode_STREAM_SEND,
			planv0.Opcode_STREAM_RECV, planv0.Opcode_STREAM_CLOSE, planv0.Opcode_AWAIT:
			return true
		}
		return false
	}
	// next lists pc's successors; ok is false when the walk cannot tell.
	next := func(pc uint32) (succ []uint32, ok bool) {
		st := steps[pc]
		switch st.GetOpcode() {
		case planv0.Opcode_END:
			return nil, true
		case planv0.Opcode_JUMP:
			return []uint32{st.GetTargetStep()}, true
		case planv0.Opcode_JUMP_IF:
			return []uint32{pc + 1, st.GetTargetStep()}, true
		case planv0.Opcode_LOOP:
			return []uint32{st.GetBodyStart(), st.GetBodyEnd() + 1}, true
		case planv0.Opcode_OP, planv0.Opcode_STREAM_OPEN, planv0.Opcode_STREAM_SEND,
			planv0.Opcode_STREAM_RECV, planv0.Opcode_STREAM_CLOSE, planv0.Opcode_AWAIT,
			planv0.Opcode_BIND, planv0.Opcode_SET, planv0.Opcode_ASSERT, planv0.Opcode_FORK,
			planv0.Opcode_JOIN, planv0.Opcode_PAUSE, planv0.Opcode_AWAIT_REG,
			planv0.Opcode_TXN_BEGIN, planv0.Opcode_TXN_END:
			return []uint32{pc + 1}, true
		}
		return nil, false
	}
	// read reports whether the outcome of the producer at pc can reach a bind.
	read := func(pc uint32) bool {
		seen := make([]bool, n)
		stack, ok := next(pc)
		if !ok {
			return true
		}
		for len(stack) > 0 {
			at := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if at >= n || steps[at] == nil {
				return true
			}
			if seen[at] {
				continue
			}
			seen[at] = true
			st := steps[at]
			if st.GetOpcode() == planv0.Opcode_BIND {
				return true
			}
			if produces(st) {
				continue // replaces the outcome
			}
			succ, ok := next(at)
			if !ok {
				return true
			}
			stack = append(stack, succ...)
		}
		return false
	}
	out := map[*planv0.Step]bool{}
	for pc, st := range steps {
		if st == nil || !produces(st) || st.GetOpcode() == planv0.Opcode_AWAIT || len(st.GetCaptureIds()) > 0 {
			continue
		}
		if !read(uint32(pc)) {
			out[st] = true
		}
	}
	return out
}

// adapterOptions returns the plan's options for one adapter: file paths
// made absolute against the scenario directory and secret:// values
// resolved into secrets (never into config).
func adapterOptions(ctx context.Context, cfg Config, name string) (config, secrets map[string]string, err error) {
	config = map[string]string{}
	secrets = map[string]string{}
	for _, c := range cfg.Plan.GetCapabilities() {
		if c.GetAdapter() != name {
			continue
		}
		for k, v := range c.GetOptions() {
			switch {
			case strings.HasPrefix(k, extadapter.ReservedPrefix):
				// The engine's own (a sidecar's launch spec).
			case strings.HasPrefix(v, "secret://"):
				val, err := resolveOptionSecret(ctx, cfg, v)
				if err != nil {
					return nil, nil, fmt.Errorf("run: adapters.%s %s: %w", name, k, err)
				}
				secrets[k] = val
			case isPathOption(k):
				config[k] = absPath(cfg.BaseDir, v)
			default:
				config[k] = v
			}
		}
	}
	return config, secrets, nil
}

func isPathOption(key string) bool {
	return strings.HasSuffix(key, "ca_file") || strings.HasSuffix(key, "cert_file") || strings.HasSuffix(key, "key_file") || key == "protoset"
}

func absPath(base, list string) string {
	parts := strings.Split(list, ",")
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" && !filepath.IsAbs(p) && base != "" {
			p = filepath.Join(base, p)
		}
		parts[i] = p
	}
	return strings.Join(parts, ",")
}

func resolveOptionSecret(ctx context.Context, cfg Config, uri string) (string, error) {
	provider, _, err := data.ParseSecretURI(uri)
	if err != nil {
		return "", err
	}
	dir := cfg.SecretsDir
	if dir == "" {
		dir = envvar.Get("TYPHON_SECRETS_DIR")
	}
	if dir == "" {
		dir = cfg.BaseDir
	}
	if dir == "" {
		dir = "."
	}
	switch provider {
	case "env":
		return data.EnvResolver{}.Resolve(ctx, uri)
	case "file":
		return data.FileResolver{Dir: dir}.Resolve(ctx, uri)
	}
	return "", fmt.Errorf("unknown secret provider %q", provider)
}

// prepareAdapters prepares each adapter with the run's base settings plus
// the plan's options for it.
func prepareAdapters(ctx context.Context, cfg Config, ports map[string]port.AdapterPort, base map[string]string, extra map[string]map[string]string) error {
	for name, p := range ports {
		if p == nil {
			continue
		}
		opts, secrets, err := adapterOptions(ctx, cfg, name)
		if err != nil {
			return err
		}
		merged := make(map[string]string, len(base)+len(opts))
		maps.Copy(merged, base)
		maps.Copy(merged, opts)
		maps.Copy(merged, extra[name])
		if name == "http" && !planUsesBind(cfg.Plan) {
			merged["captures"] = "on_rules"
		}
		if err := p.Prepare(ctx, secrets, merged); err != nil {
			return fmt.Errorf("run: prepare %s adapter: %w", name, err)
		}
	}
	return nil
}

// startKafka serves the Kafka adapter in this process, on a private unix
// socket, and registers it with the host. Brokers come from the plan's
// adapters.kafka.brokers or TYPHON_KAFKA_BROKERS and must be
// allowlisted. Without brokers, a lab run uses the in-memory broker (with
// a warning) and any other run fails before load starts.
// kafkaStopGrace bounds how long stopping the in-process Kafka server
// waits for in-flight RPCs.
const kafkaStopGrace = 5 * time.Second

// newKafkaServer builds the in-process Kafka adapter. Tests replace it to
// watch the adapter's lifecycle.
var newKafkaServer = func() adapterv0.AdapterServer { return kafka.New(kafka.NewMemory()) }

func startKafka(ctx context.Context, cfg Config, h *host.Host, allow map[string]struct{}, warn io.Writer) (port.AdapterPort, map[string]string, func(), error) {
	opts, _, err := adapterOptions(ctx, cfg, "kafka")
	if err != nil {
		return nil, nil, nil, err
	}
	brokers := strings.TrimSpace(opts["brokers"])
	if brokers == "" {
		brokers = strings.TrimSpace(envvar.Get(EnvKafkaBrokers))
	}
	prep := map[string]string{}
	if brokers == "" {
		if !cfg.Lab {
			return nil, nil, nil, fmt.Errorf("run: the plan uses kafka but names no brokers: set adapters.kafka.brokers or %s (the in-memory broker is for --lab runs only)", EnvKafkaBrokers)
		}
		if warn != nil {
			fmt.Fprintln(warn, "warning: kafka uses the in-memory broker (lab mode): nothing reaches a real cluster")
		}
		prep["broker"] = "memory"
	} else {
		for b := range strings.SplitSeq(brokers, ",") {
			b = strings.TrimSpace(b)
			if b == "" {
				continue
			}
			hostname, _, err := net.SplitHostPort(b)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("run: kafka broker %q: want host:port", b)
			}
			if _, ok := allow[strings.ToLower(strings.Trim(hostname, "[]"))]; !ok {
				return nil, nil, nil, fmt.Errorf("run: kafka broker host %s is not allowlisted", hostname)
			}
		}
		prep["broker"] = "franz"
		prep["brokers"] = brokers
	}

	dir, err := os.MkdirTemp("", "pf-kafka-")
	if err != nil {
		return nil, nil, nil, err
	}
	sock := filepath.Join(dir, "kafka.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, nil, nil, fmt.Errorf("run: kafka adapter socket: %w", err)
	}
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, newKafkaServer())
	go func() { _ = srv.Serve(lis) }()
	stop := func() {
		// Let in-flight RPCs finish, but never wait on them for long.
		force := time.AfterFunc(kafkaStopGrace, srv.Stop)
		srv.GracefulStop()
		force.Stop()
		_ = os.RemoveAll(dir)
	}
	if err := h.Dial(ctx, "kafka", sock); err != nil {
		stop()
		return nil, nil, nil, fmt.Errorf("run: kafka adapter: %w", err)
	}
	p, err := h.Port("kafka")
	if err != nil {
		stop()
		return nil, nil, nil, err
	}
	return p, prep, stop, nil
}

// adapterOpTimeouts reads each capability's default_timeout option (an
// adapter's defaultTimeout in YAML), indexed like Step.adapter_id. Op steps
// of that adapter without a timeout of their own get it instead of the
// run's default op timeout. A plan that sets none returns nil.
func adapterOpTimeouts(plan *planv0.Plan) []time.Duration {
	var out []time.Duration
	for i, c := range plan.GetCapabilities() {
		raw := c.GetOptions()["default_timeout"]
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			continue
		}
		if out == nil {
			out = make([]time.Duration, len(plan.GetCapabilities()))
		}
		out[i] = d
	}
	return out
}
