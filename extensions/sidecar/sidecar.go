// Package sidecar serves an in-process style adapter (port.Builtin) as an
// adapter.v0 sidecar, for the adapters under extensions/ that are not
// linked into the typhon binary. It also holds the checks every such
// adapter makes on the engine's prepare settings: the run's host
// allowlist and lab mode.
package sidecar

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// Configure is called on every Prepare, before the adapter's own Prepare,
// with the plan's adapter options (merged with the engine's allow_hosts,
// lab and synthetic settings) and the options' resolved secrets. It sets
// the adapter's backend up, or refuses the run.
type Configure func(ctx context.Context, config, secrets map[string]string) error

// Handler adapts b to adaptersdk.Handler. Sessions are not used: every
// op runs with an empty session key, as the adapters here keep no
// per-session state.
func Handler(b port.Builtin, configure Configure) adaptersdk.Handler {
	return &handler{b: b, configure: configure}
}

type handler struct {
	b         port.Builtin
	configure Configure
	once      sync.Once
}

func (h *handler) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return h.b.Descriptor(), nil
}

func (h *handler) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	known := map[string]bool{}
	for _, k := range h.b.Descriptor().GetKinds() {
		known[k.GetName()] = true
	}
	var errs []string
	for _, k := range req.GetKinds() {
		if !known[k.GetName()] {
			errs = append(errs, "unknown kind "+k.GetName())
		}
	}
	return &adapterv0.ValidateResponse{Ok: len(errs) == 0, Errors: errs}, nil
}

func (h *handler) Prepare(ctx context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	config, secrets := req.GetConfig(), req.GetSecrets()
	if h.configure != nil {
		if err := h.configure(ctx, config, secrets); err != nil {
			return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: err.Error()}, nil
		}
	}
	if err := h.b.Prepare(ctx, secrets, config); err != nil {
		return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: err.Error()}, nil
	}
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (h *handler) Execute(ctx context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	return h.b.Execute(ctx, "", op)
}

func (h *handler) Shutdown(ctx context.Context, _ *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	var err error
	h.once.Do(func() { err = h.b.Shutdown(ctx) })
	return &adapterv0.ShutdownResponse{}, err
}

// Lab reports whether the engine prepared the adapter for a lab run.
func Lab(config map[string]string) bool {
	return config["lab"] == "true"
}

// CheckHost refuses host unless the run's allowlist (the allow_hosts
// setting the engine sends) names it.
func CheckHost(config map[string]string, name, host string) error {
	host = strings.ToLower(strings.TrimSpace(host))
	allowed := strings.Split(strings.ToLower(config["allow_hosts"]), ",")
	if host == "" || !slices.Contains(allowed, host) {
		return fmt.Errorf("%s host %s is not allowlisted (add it to .typhon/allow or --allow-host)", name, host)
	}
	return nil
}

// NeedBackend refuses a run that has no real backend unless it is a lab
// run, where the in-memory stand-in is allowed with a warning on stderr.
func NeedBackend(config map[string]string, name, option string) error {
	if !Lab(config) {
		return fmt.Errorf("%s: set adapters.<name>.options.%s to reach the real service (or run with --lab for the in-memory stand-in)", name, option)
	}
	fmt.Fprintf(os.Stderr, "warning: %s uses its in-memory stand-in (lab mode): set the %s option to reach the real service\n", name, option)
	return nil
}

// Main parses -socket, serves h on it until SIGINT or SIGTERM, and exits.
// name prefixes error messages.
func Main(name string, h adaptersdk.Handler) {
	socket := flag.String("socket", "", "unix socket to serve the adapter on (the engine passes it)")
	flag.Parse()
	if *socket == "" {
		fmt.Fprintln(os.Stderr, name+": -socket is required")
		os.Exit(2)
	}
	if err := serve(*socket, h); err != nil {
		fmt.Fprintln(os.Stderr, name+":", err)
		os.Exit(1)
	}
}

func serve(socket string, h adaptersdk.Handler) error {
	if err := os.RemoveAll(socket); err != nil {
		return err
	}
	lis, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer os.Remove(socket)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := adaptersdk.Serve(ctx, lis, h); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
