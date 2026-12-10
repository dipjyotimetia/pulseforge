# SPEC-25: Kubernetes provisioner and calibration

**Milestone:** M3  
**Depends on:** SPEC-22, SPEC-23

## Scope

Render Kubernetes manifests for one distributed run and estimate CPU and memory from the plan. Rendering does not talk to a cluster. Applying manifests is out of scope.

## Interfaces

Package `provisioner`.

```text
Calibrate(plan, workers) Resources
Render(input) ([]byte, error)
```

`Resources` is `CPUMillis`, `MemoryMi`, `Replicas`.

Calibration:

- CPU: `250 + 50 * sum(scenario.in_flight_ceiling)` milliseconds, minimum 250, maximum 4000 per replica.
- Memory: `128 + 32 * len(scenarios)` MiB, minimum 128, maximum 2048.
- A nil plan returns an error.
- `workers < 1` is treated as 1 replica for the worker Deployment.

`Render` emits a multi-document YAML stream using `github.com/goccy/go-yaml`:

1. `Deployment` `pulseforge-controller` (1 replica) command `controller`.
2. `Deployment` `pulseforge-worker` (`replicas` from calibration) command `worker`.
3. `Deployment` `pulseforge-correlator` (1 replica) command `correlator`.

Each pod template sets image, namespace, and labels `app.kubernetes.io/name=pulseforge` and `pulseforge/run-id`. Resource requests use the calibrated CPU and memory. The namespace is `pulseforge` when input namespace is empty. Image is required.

## Behaviour

- Output is deterministic: documents in the order above, no timestamps.
- The package does not import `k8s.io/client-go`.
- Manifests are API `apps/v1`.

## Acceptance

- A plan with two scenarios and ceilings 2 and 4 calibrates CPU to `250+50*(2+4)=550` and memory to `128+64=192`.
- Render of that plan contains three Deployments, the worker replica count, the run id label, and the image.
- An empty image is rejected.

## Tasks

- [ ] Pure calibration.
- [ ] YAML renderer and tests that decode the documents back.
