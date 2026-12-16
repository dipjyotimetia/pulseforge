# Security policy

## Reporting a vulnerability

Please report security problems privately through GitHub:
**[Report a vulnerability](https://github.com/dipjyotimetia/typhon/security/advisories/new)**
(the repository's Security tab, then *Report a vulnerability*). Do not open
a public issue, discussion or pull request for an undisclosed problem.

Include what you found, how to reproduce it, the Typhon version
(`typhon version`) and the impact you expect. You should get an
acknowledgement within 5 working days and a plan or a fix within 30 days.
We credit reporters in the release notes unless you ask us not to.

## Supported versions

Typhon is pre-1.0. Security fixes go into the latest 0.x release only.

| Version | Supported |
| --- | --- |
| latest 0.x | yes |
| older | no |

## What counts

Typhon sends load to systems you point it at, so some safety properties
are part of its contract. These are in scope:

- A plan reaching a host that is not on its allowlist (`allowHosts`,
  `.typhon/allow`, `--allow`), or a run outliving its `hardEnd`.
- A plan reading Typhon's own credentials (`TYPHON_*`) through
  `secret://env`, or secrets appearing in evidence, reports or logs.
- Controller and worker authentication, tokens and mTLS (`typhon
  controller`, `worker`, `local --remote`, `provision`).
- Sidecar adapters running anything other than the binary pinned in
  `adapters.lock`.
- Memory or CPU exhaustion of the controller from a worker or an
  unauthenticated client.

Out of scope: load you configured on purpose against a host you
allowlisted, and the behaviour of third-party sidecar adapters.
