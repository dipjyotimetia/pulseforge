# SPEC-26: Authorisation, identity and limits

**Milestone:** M3  
**Depends on:** SPEC-16, SPEC-22  
**Decisions:** ADR-019

## Scope

Every mutating manager call and every worker RPC requires an identity. Unknown callers fail closed. Roles are `operator`, `viewer`, and `worker`. Limits cap workers, virtual users, and run duration before a run is marked validated.

## Interfaces

Package `controller`.

Token format, ASCII: `role:subject:hex` where `hex` is lowercase hex SHA-256 of `secret + "|" + role + "|" + subject`. `ParseToken(secret, token)` returns `Identity` or an error. Empty secret, empty token, wrong role, or wrong mac fails.

| Role | Actions |
| --- | --- |
| operator | open, start, pause, resume, abort, finish, read |
| viewer | read |
| worker | register, heartbeat, upload |

`Authorize(id, action)` returns an error when the role does not list the action. A zero identity fails.

`Limits` is `MaxWorkers`, `MaxVirtualUsers`, `MaxDuration`. `CheckLimits(limits, workers, virtualUsers, duration)` fails when a positive limit is exceeded. Zero means that dimension is unset and is not a failure.

gRPC metadata key `authorization` carries `Bearer <token>`. `Register` and `UploadEvidence` require a worker (or operator) token. Manager methods `Open`, `Start`, `Pause`, `Resume`, `Abort`, `Finish` require operator. `Phase` requires any role that can `read` (operator or viewer).

## Behaviour

- Comparison of the mac uses a constant-time compare.
- Tokens are not written into evidence bundles or log strings returned in errors (errors say `unauthorized` or `bad token`).
- `Open` with limits rejects a plan whose summed `in_flight_ceiling` exceeds `MaxVirtualUsers`, or whose hard-end duration exceeds `MaxDuration`.
- `Register` past `MaxWorkers` active workers returns `ResourceExhausted`.

## Acceptance

- A forged mac is rejected.
- A viewer cannot start; an operator can; a worker can register and cannot open.
- Limits reject an oversized virtual-user sum and an oversized duration.
- The error text does not contain the secret.

## Tasks

- [ ] Token issue helper for tests (`IssueToken`).
- [ ] Authorize and limit checks on the manager.
- [ ] Metadata extraction on the gRPC methods.
