# SPEC-23: Leases, fencing and failure policy

**Milestone:** M3  
**Depends on:** SPEC-22  
**Decisions:** ADR-017

## Scope

Worker membership is a **time-bounded lease** with a monotonic **fencing token**. A renewed lease keeps the shard. An expired or revoked lease frees the shard so another worker can be granted a **higher** token. Evidence uploaded under a stale token or an expired lease is rejected. Partial worker bundles merge by summing counters and by refusing two different digests for the same relative path.

## Interfaces

Package `controller` (same manager as SPEC-22).

| Method | Behaviour |
| --- | --- |
| `Grant(runID, workerID, scenario, shard, count, ttl, now)` | New lease, state `active`, token = previous token for that shard + 1 (starts at 1) |
| `Renew(workerID, token, now)` | Extends expiry when token matches and `now` is before expiry |
| `ExpireDue(now)` | Active leases with `expiry <= now` become `expired` and the shard is free |
| `Revoke(workerID)` | Active lease becomes `released` and the shard is free |
| `MergeCounters(parts ...map[string]uint64)` | Sum per key |
| `MergeFiles(parts ...[]FileDigest)` | Same path and same digest collapses; same path and different digest returns an error |

`Register` grants the first lease (token 1 unless the shard was previously fenced). Heartbeat calls `Renew` with the token from registration. A heartbeat with a stale token does not extend the lease; the ack carries the old expiry so the worker can stop.

## Behaviour

- Two grants for the same scenario shard never leave two active leases. The earlier token is released when the later grant commits.
- `UploadEvidence` checks the caller’s worker id still holds the active lease. Expired, released, or unknown workers get `accepted=false` and a rejection reason. No bytes are written.
- Reassignment: after `ExpireDue`, the next `Grant` or `Register` for that shard receives `token+1`.
- Merge is a pure function. It does not talk to the network. Callers pass decoded counter maps and file digest lists from uploaded bundles.

## Acceptance

- Renew with the current token succeeds; renew with `token-1` fails.
- After expiry, a new grant has a strictly greater token and the old worker’s upload is rejected.
- Revoke frees the shard immediately.
- Counter merge sums duplicate keys.
- Two files with the same path and different digests fail the merge; identical digests collapse to one entry.

## Tasks

- [ ] Lease table guarded by the manager mutex.
- [ ] Fencing on register, renew, and upload.
- [ ] Pure merge helpers and tests.
