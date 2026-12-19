package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/provisioner"
	"github.com/spf13/cobra"
)

// provisionHardening holds the `typhon provision` flags for transport
// security, network isolation, resources, placement and evidence lifetime.
type provisionHardening struct {
	insecure          bool
	metricsNamespace  string
	metricsPodLabels  string
	serviceMonitor    bool
	nodeSelector      string
	tolerations       []string
	priorityClass     string
	serviceAccount    string
	workerResources   string
	ctrlResources     string
	linger            time.Duration
	evidenceSize      string
	correlatorAllowNS []string
	podLogFormat      string
	maxArrivals       uint64
	allowHigh         bool
}

func (h *provisionHardening) register(cmd *cobra.Command) {
	f := cmd.Flags()
	f.BoolVar(&h.insecure, "insecure-plaintext", false, "serve the controller over plaintext h2c instead of generating a per-run TLS certificate (not recommended)")
	f.StringVar(&h.metricsNamespace, "metrics-namespace", "", "namespace allowed by the NetworkPolicies to scrape /metrics (for example monitoring)")
	f.StringVar(&h.metricsPodLabels, "metrics-pod-labels", "", "pod labels (k=v,...) allowed to scrape /metrics; with --metrics-namespace both must match")
	f.BoolVar(&h.serviceMonitor, "service-monitor", false, "also render a Prometheus Operator ServiceMonitor and a headless worker metrics Service")
	f.StringVar(&h.nodeSelector, "node-selector", "", "node selector for every pod (k=v,...)")
	f.StringArrayVar(&h.tolerations, "tolerations", nil, "toleration for every pod, key[=value][:Effect] (repeatable)")
	f.StringVar(&h.priorityClass, "priority-class", "", "priorityClassName for every pod")
	f.StringVar(&h.serviceAccount, "service-account", "", "service account for worker pods (IRSA, GKE or Azure Workload Identity)")
	f.StringVar(&h.workerResources, "worker-resources", "", "override worker resources: requests.cpu=,requests.memory=,limits.cpu=,limits.memory= (default: sized from each worker's share of in-flight journeys and users, arrival rate and the run's interval histograms, up to 8 CPUs and 8Gi)")
	f.StringVar(&h.ctrlResources, "controller-resources", "", "override controller resources (same keys as --worker-resources; default: sized from the worker count, series and run length, CPU limit 2 up to 50 workers, 4 up to 200, 8 beyond)")
	f.DurationVar(&h.linger, "linger", 10*time.Minute, "keep the controller pod up this long after the verdict so its evidence can be copied (0 exits at once)")
	f.StringVar(&h.evidenceSize, "evidence-size", "", "render a per-run PersistentVolumeClaim of this size (e.g. 1Gi) for controller evidence")
	f.StringArrayVar(&h.correlatorAllowNS, "correlator-allow-namespace", nil, "namespace that may also reach the correlator, e.g. the system under test (repeatable)")
	f.StringVar(&h.podLogFormat, "pod-log-format", "json", "--log-format for the controller and worker pods: json (one JSON record per stderr line) or text")
	f.Uint64Var(&h.maxArrivals, "max-arrivals", 0, "controller --max-arrivals: cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	f.BoolVar(&h.allowHigh, "allow-high-load", false, "allow a run that schedules more than 100,000,000 arrivals in all (or --max-arrivals above it): rendered onto the controller and the workers")
}

func (h *provisionHardening) apply(in *provisioner.RenderInput) error {
	var err error
	in.InsecurePlaintext = h.insecure
	in.MetricsNamespace = h.metricsNamespace
	if in.MetricsPodLabels, err = provisioner.ParseKeyValues(h.metricsPodLabels); err != nil {
		return err
	}
	in.ServiceMonitor = h.serviceMonitor
	if in.NodeSelector, err = provisioner.ParseKeyValues(h.nodeSelector); err != nil {
		return err
	}
	for _, t := range h.tolerations {
		tol, err := provisioner.ParseToleration(t)
		if err != nil {
			return err
		}
		in.Tolerations = append(in.Tolerations, tol)
	}
	in.PriorityClass = h.priorityClass
	in.ServiceAccount = h.serviceAccount
	if in.WorkerResources, err = provisioner.ParseContainerResources(h.workerResources); err != nil {
		return err
	}
	if in.ControllerResources, err = provisioner.ParseContainerResources(h.ctrlResources); err != nil {
		return err
	}
	in.Linger = h.linger
	in.EvidenceSize = h.evidenceSize
	in.CorrelatorAllowNamespaces = h.correlatorAllowNS
	switch h.podLogFormat {
	case "json", "text":
		in.LogFormat = h.podLogFormat
	default:
		return fmt.Errorf("provision: --pod-log-format %q: want json or text", h.podLogFormat)
	}
	in.MaxArrivals = h.maxArrivals
	in.AllowHighLoad = h.allowHigh
	return checkProvisionArrivals(in)
}

// checkProvisionArrivals checks the arrival cap the way local and
// controller do: --max-arrivals above the safety cap needs
// --allow-high-load. A profile that schedules more than the cap with
// nothing rendered to lift it gets a warning, since every worker pod
// would refuse its shard. An explicit --max-arrivals lifts the workers'
// cap (the controller sends it with StartScenario).
func checkProvisionArrivals(in *provisioner.RenderInput) error {
	if in.MaxArrivals > run.SafetyCap && !in.AllowHighLoad {
		return fmt.Errorf("provision: --max-arrivals %d exceeds %d; pass --allow-high-load", in.MaxArrivals, run.SafetyCap)
	}
	if in.Plan != nil && in.Plan.GetHeader().GetHardEndUnixNano() < absoluteHardEndFloor {
		cuts, err := profileCutWarnings(in.Plan, false)
		if err != nil {
			return fmt.Errorf("provision: %w", err)
		}
		in.Warnings = append(in.Warnings, cuts...)
	}
	if in.MaxArrivals > 0 || in.AllowHighLoad || in.Plan == nil {
		return nil
	}
	// An absolute hard end is only known when the run starts.
	if raw := in.Plan.GetHeader().GetHardEndUnixNano(); raw >= absoluteHardEndFloor {
		return nil
	}
	window := provisioner.HardEnd(in.Plan)
	total, _, err := scheduler.ExpectedArrivals(in.Plan, window, nil)
	if err != nil {
		return fmt.Errorf("provision: %w", err)
	}
	if total > run.SafetyCap {
		in.Warnings = append(in.Warnings, fmt.Sprintf("the profile schedules about %d arrivals over %s, above the safety cap of %d, and nothing lifts it: every worker pod will refuse its shard; render with --allow-high-load (or --max-arrivals)", total, window, run.SafetyCap))
	}
	return nil
}

// absoluteHardEndFloor tells an absolute Unix-nanosecond hard end from a
// duration, as the engine does.
const absoluteHardEndFloor int64 = 1_000_000_000_000_000_000

// reportManifest prints the manifest's warnings and cleanup command.
func reportManifest(w io.Writer, m provisioner.Manifest) {
	for _, warn := range m.Warnings {
		fmt.Fprintf(w, "WARNING: %s\n", warn)
	}
	if m.ExecutionID != "" {
		fmt.Fprintf(w, "submit with: kubectl create -f <manifest>   (create-only)\ncollect:     typhon collect <evidence-dir>/%s   (docs/strict-execution.md)\ncleanup:     %s\npurge:       %s   (only after the evidence was exported)\n", m.ExecutionID, m.Cleanup, m.Purge)
		return
	}
	fmt.Fprintf(w, "apply with: kubectl apply --server-side -f <manifest>\ncleanup:    %s\n", m.Cleanup)
}

// lingerAfterVerdict keeps the controller (and its pod) alive for d after
// the verdict so the evidence directory can still be read. SIGTERM or
// SIGINT ends the wait early; the verdict exit code is unchanged.
func lingerAfterVerdict(ctx context.Context, w io.Writer, d time.Duration) {
	if d <= 0 {
		return
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(w, "lingering %s so the evidence can be copied; SIGTERM ends it early\n", d)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
