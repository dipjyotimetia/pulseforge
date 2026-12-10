// Package provisioner renders Kubernetes manifests and starts a local
// controller plus worker processes. SPEC-25 is still a stub; this follows
// the worker contract and ADR-017.
package provisioner

import (
	"fmt"
	"strings"
)

// ManifestSpec is the distributed run the manifests describe.
type ManifestSpec struct {
	Name           string
	Namespace      string
	Image          string
	RunID          string
	PlanDigest     string
	ShardCount     int
	ControllerPort int
}

// Manifests returns a controller Deployment, a Service, and an indexed worker Job.
func Manifests(spec ManifestSpec) (string, error) {
	if spec.Name == "" || spec.RunID == "" || spec.Image == "" || spec.ShardCount < 1 {
		return "", fmt.Errorf("provisioner: name, run id, image, and shard count are required")
	}
	if spec.Namespace == "" {
		spec.Namespace = "default"
	}
	if spec.ControllerPort == 0 {
		spec.ControllerPort = 7443
	}
	addr := fmt.Sprintf("%s-controller:%d", spec.Name, spec.ControllerPort)
	var b strings.Builder
	fmt.Fprintf(&b, `apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s-controller
  namespace: %s
spec:
  replicas: 1
  selector:
    matchLabels:
      app: %s-controller
  template:
    metadata:
      labels:
        app: %s-controller
    spec:
      containers:
      - name: controller
        image: %s
        args: ["-listen", ":%d", "-run", "%s", "-plan", "/plan/plan.pb", "-out", "/evidence", "-shard-count", "%d"]
        ports:
        - containerPort: %d
---
apiVersion: v1
kind: Service
metadata:
  name: %s-controller
  namespace: %s
spec:
  selector:
    app: %s-controller
  ports:
  - port: %d
    targetPort: %d
---
apiVersion: batch/v1
kind: Job
metadata:
  name: %s-workers
  namespace: %s
spec:
  completions: %d
  parallelism: %d
  completionMode: Indexed
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: worker
        image: %s
        args: ["-controller", "%s", "-run", "%s", "-plan", "/plan/plan.pb", "-plan-digest", "%s", "-shard-count", "%d"]
`, spec.Name, spec.Namespace,
		spec.Name, spec.Name, spec.Image, spec.ControllerPort, spec.RunID, spec.ShardCount, spec.ControllerPort,
		spec.Name, spec.Namespace, spec.Name, spec.ControllerPort, spec.ControllerPort,
		spec.Name, spec.Namespace, spec.ShardCount, spec.ShardCount,
		spec.Image, addr, spec.RunID, spec.PlanDigest, spec.ShardCount)
	return b.String(), nil
}
