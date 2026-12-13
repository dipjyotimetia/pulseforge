# Strict executions on Kubernetes

The strict profile runs one distributed execution so that its result can be
read back from its own evidence volume after the controller, the workers and
the CI job that launched them are gone, and so that no crash, retry or lost
acknowledgement can turn into a pass. It uses the same single controller,
fixed worker slots and fleet verdict as every other distributed run. It adds
no service, database, broker, operator or CRD.

It is opt-in. Without `--strict` / `--execution-id`, `provision`,
`controller`, `worker` and `local` behave exactly as before.

Status (issue #31): slices 1 and 2 are in: immutable executions with
recoverable evidence, and stopping the fleet when a worker is lost after
start. A prepared-start barrier (slice 3) is not in yet. Kind and GKE
acceptance runs are still to do.

## Quick start

```bash
export PULSEFORGE_SECRET=$(openssl rand -hex 32)
kubectl -n load create secret generic pulseforge-auth --from-literal=secret=$PULSEFORGE_SECRET

IMAGE=ghcr.io/you/pulseforge@sha256:... NAMESPACE=load \
  deploy/k8s/strict/run-and-collect.sh checkout.yaml --workers 4
```

[`run-and-collect.sh`](../deploy/k8s/strict/run-and-collect.sh) renders the
execution, prints its id, submits it create-only and then runs
[`collect.sh`](../deploy/k8s/strict/collect.sh), which you can also run
again on its own later with `EXECUTION_ID=...` if the CI job died.

By hand:

```bash
pulseforge provision checkout.yaml --strict --workers 4 \
  --image ghcr.io/you/pulseforge@sha256:... --evidence-size 1Gi \
  --mint-join-token --out run.yaml        # prints "execution id: x..."
kubectl create -f run.yaml                # create-only, never apply
```

## What is different

| | Legacy run | Strict execution |
| --- | --- | --- |
| Run id (wire, labels, object names, evidence directory) | the scenario `name:` | an opaque execution id, `x` + 24 random base32 characters, or `--execution-id` |
| Plan and its digest | unchanged | unchanged: the id is never written into the plan |
| Same scenario run again | clears the earlier `merged/` and `workers/` | a new execution id and directory; nothing is cleared |
| Evidence volume | `emptyDir`, or `--evidence-claim` / `--evidence-size` | a claim of its own (`--evidence-size` required, `--evidence-claim` refused) |
| Submit | `kubectl apply --server-side` | `kubectl create` (create-only) |
| Cleanup | deletes every object, the claim included | deletes compute only; the claim is purged by name after export |
| Image | any; a warning when not pinned | must be pinned by digest; workers must report the controller's build |
| Data files | workers must agree with each other | workers must match the data the controller was given |
| Uploaded bundles | the latest upload of a worker replaces the earlier one | the first accepted bundle of a slot is committed with a receipt and never replaced |
| Result | the controller's exit code and `merged/summary.json` | `final.json`, verified by `pulseforge collect` |
| Correlator Deployment | `--correlator` | refused for now: workers use a local correlator, so external callbacks cannot reach them |
| Worker lost after start | its slot fails over to a replacement; the verdict is invalid (`worker_failover`) | no replacement: the controller stops every other worker at once, stops waiting for the lost slot and commits an invalid verdict (`worker_lost`) |
| Worker Job retries | a retry per replica, and pods lost to a node drain are replaced | none (`backoffLimit: 0`, no disruption exception) |

The controller notices a lost worker from its lease alone, when it runs out
without a renewal (`--lease-ttl`), so no replacement has to register first.
The healthy workers get an AbortScenario at once, and every heartbeat
answer after that repeats it as Stop, so a worker that missed the frame
still stops; ops already in flight finish or are cut by the worker's own
stop. The lost worker stops its own load when it sees its lease lapse.

Not a loss:

- a lease that runs out after the worker uploaded, or while its upload is
  being written to the evidence volume;
- a lease that runs out after the hard end (in the graceful stop), even
  before the controller has moved the run to finalizing. A missing upload
  then follows the `--finish-grace` rule and the verdict is invalid as
  `missing_worker_evidence`.

An interrupted run (SIGINT) stops waiting for lost slots at once.

## The evidence directory

The controller keeps one directory per execution under its evidence
directory, `<evidence-dir>/<execution id>/`. Each file is published once,
from a synced staging file linked into place, and never overwritten:

| File | Written | Meaning |
| --- | --- | --- |
| (the directory itself) | first thing at `Open`, with one `mkdir` | the claim. A second controller, a retried pod or a rerun of the same id finds it and refuses to admit the execution. It is never released. |
| `admission.json` | at `Open` | execution id, plan name and digest, data digest, image, engine version, slots, owner (pod name/pid), admission time, hard end |
| `start-intent.json` | at `Start`, before any StartScenario frame or heartbeat start is visible | from here on the execution may have sent load |
| `workers/slot-NNN.zip`, `workers/slot-NNN.receipt.json` | at each slot's first accepted upload | the bundle, then its receipt (worker, fence, sha256, size). The bundle must carry the admitted plan and name the execution in `run.json`. |
| `merged/` | at `Finish` | the merged evidence, the same layout as a legacy run |
| `final.json` | last, after every merged file was synced and checksummed | the commit point: verdict, coverage, receipts and the checksum of every merged file |

An identical upload retry (a lost acknowledgement) gets the stored receipt
back, also while the run is finalizing or after it completed, and is not
counted again. Different bytes for a committed slot, a stale fence, or a
bundle of another plan or execution are refused.

## Reading the result: `pulseforge collect`

```bash
pulseforge collect <evidence-dir>/<execution id> [--json] [--out DIR | --tar] [--hold 15m]
```

`collect` verifies the directory, or an exported copy of it, and exits with
the code the committed evidence supports:

| Exit | When |
| --- | --- |
| 0 pass, 1 objective fail | only a verified `final.json` with complete coverage: every merged file, receipt and bundle matches its checksum and every slot has a receipt |
| 2 invalid | a committed invalid result, or an execution with a start intent and no verified commit: no `final.json` (the controller died during load or mid-merge), a checksum that does not match, a missing or corrupt record |
| 3 setup failure | proven pre-start: the claim has no admission record, or there is no start intent, so no worker was told to start |
| 4 collection error | the directory could not be read or exported. Not a verdict, and never a reason to rerun the execution or purge its claim: collect again later |

Never read the verdict from the controller Job's status: exits 1 and 2 both
fail the Job, and a controller killed after its commit fails it too, while
`final.json` still holds the committed result.

`--out` copies the execution directory to a new or empty directory. `--tar`
writes it to stdout (the result line goes to stderr), which is how the
helper pod in `collect.sh` exports it through `kubectl exec`: the image is
distroless, so `kubectl cp` cannot work. `--hold` keeps that helper pod up
for the exec.

## Storage requirements

The claim's filesystem must support atomic `mkdir`, hard links that fail on
an existing name, `fsync` of files and directories, and writes by the
image's nonroot user through `fsGroup` (65532). Block-backed
`ReadWriteOnce` volumes (ext4, xfs) do. Check your storage class before
relying on it; SMB-backed volumes, for example, may not support hard links,
and the controller then refuses to admit the execution instead of running
without durable evidence.

## Not in this slice

- A readiness barrier before the common start.
- The provider-neutral execution contract and the serverless profiles
  (Cloud Run Jobs, AWS Batch on Fargate, Azure Container Apps Jobs).
- Kind and GKE acceptance runs.
