# SPEC-12: Built-in HTTP adapter

**Milestone:** M1  
**Depends on:** SPEC-04, SPEC-11  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

Implement the Adapter contract for **HTTP/1.1 and HTTP/2 over TLS** as a built-in **Call** adapter registered with the adapter host. Powers the majority of M1 standalone runs against `refserver` and customer HTTP APIs.

## Interfaces

| Kind | Methods |
| --- | --- |
| `http` | `get`, `post`, `put`, `patch`, `delete`, `request` (custom verb) |

**Phase timings** (reported to recorder): `blocked`, `dns`, `connect`, `tls`, `sending`, `waiting`, `receiving` (k6-aligned; see `docs/observability-adapters.md`).

Payload schema published in adapter descriptor for compiler validation (SPEC-08).

## Behaviour

- **Connection policy:** max idle per host, idle timeout, max connections per host, HTTP/2 where negotiated.
- **DNS cache** with TTL; respect plan forbid lists.
- **TLS:** SNI, min version, optional pinned roots; session resumption.
- **Redirects:** follow up to cap; re-check allowlist on each hop ([ADR-019](../adr/ADR-019.md)).
- **Cookies:** jar **per session** (not global).
- **Compression:** gzip/br when Accept-Encoding allows.
- **Proxies:** `HTTP_PROXY` / plan override.
- **Body:** stream with hard size cap; truncate + error status when exceeded.
- **Safety:** block link-local, metadata IPs, and file URLs unless plan explicitly allows lab mode.
- **Port exhaustion** on generator → recorded as generator status, not silent hang.

## Acceptance

- **HTTP adapter conformance kit** (in `conformance/adapters/http/`) passes for all kinds.
- Phase timings vs **pcap** of refserver traffic within **1 ms** on reference host.
- **Accuracy harness** ([SPEC-06](SPEC-06.md)) all latency distributions green with HTTP adapter driving load.
- Redirect and SSRF safety cases covered in induced tests.

## Tasks

- [ ] HTTP client, pools, and HTTP/2 support.
- [ ] Phase timestamp hooks.
- [ ] Optional pcap capture for conformance diff.
- [ ] Redirects, cookies, compression.
- [ ] Allowlist / SSRF safety checks.
- [ ] Conformance suite + refserver integration.