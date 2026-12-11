package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/provisioner"
	"github.com/spf13/cobra"
)

// provisionHardening holds the `pulseforge provision` flags for transport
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
	f.StringVar(&h.workerResources, "worker-resources", "", "override worker resources: requests.cpu=,requests.memory=,limits.cpu=,limits.memory=")
	f.StringVar(&h.ctrlResources, "controller-resources", "", "override controller resources (same keys as --worker-resources)")
	f.DurationVar(&h.linger, "linger", 10*time.Minute, "keep the controller pod up this long after the verdict so its evidence can be copied (0 exits at once)")
	f.StringVar(&h.evidenceSize, "evidence-size", "", "render a per-run PersistentVolumeClaim of this size (e.g. 1Gi) for controller evidence")
	f.StringArrayVar(&h.correlatorAllowNS, "correlator-allow-namespace", nil, "namespace that may also reach the correlator, e.g. the system under test (repeatable)")
	f.StringVar(&h.podLogFormat, "pod-log-format", "json", "--log-format for the controller and worker pods: json (one JSON record per stderr line) or text")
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
	return nil
}

// reportManifest prints the manifest's warnings and cleanup command.
func reportManifest(w io.Writer, m provisioner.Manifest) {
	for _, warn := range m.Warnings {
		fmt.Fprintf(w, "WARNING: %s\n", warn)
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
