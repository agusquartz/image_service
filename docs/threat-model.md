# Threat Model

## Scope and security objectives

This model covers one deployed Core instance, its HTTP clients, optional
image-worker process, SQLite catalogs, and LocalFS or S3-compatible storage.
Goals are to prevent unauthorized API use, cross-tenant access through an
integrating application, resource-exhaustion abuse, stale job publication, and
loss of recoverable state. This document records current boundaries; it is not
an independent security audit or penetration-test result.

## Assets and trust boundaries

| Asset/boundary | Current protection and limitation |
| --- | --- |
| Stored objects | Storage credentials and deployment/network permissions; API authorization is instance-wide |
| API operations | Configurable read/write bearer-key policies; default is private/private |
| ERP tenant data | ERP must authenticate the caller and map it to authorized namespace(s); namespaces are not identities or ACLs |
| SQLite jobs/catalog | Local persistent volume and filesystem permissions; one Core owns its database |
| Worker | Authenticated Core registration/assignment; trusted process with configured storage access |
| Upload and decode resources | Actual input/output limits, staging thresholds, decoder limits, and weighted memory admission; operators can raise settings and must size hardware accordingly |
| Metrics | Independently configurable authentication; defaults to authenticated when enabled |

## Actors and threats

- Unauthenticated internet client attempts reads or mutations.
- Authenticated but abusive client submits expensive, oversized, or repeated
  work.
- A tenant user attempts to access another tenant's namespace through an ERP.
- A stale or compromised worker writes output after its assignment lease ends.
- A crash interrupts a mutation between SQLite and external storage steps.
- A proxy misconfiguration supplies misleading client address headers.
- A dependency or deployment operator exposes storage, database, worker socket,
  or credentials beyond the intended trust boundary.

## Rate-limit identity

Read/write rate budgets are per process and keyed primarily by the IP address
of the TCP peer accepted by the service. The service does not use a browser
fingerprint, User-Agent, device/PC data, or geolocation. It does not trust
`X-Forwarded-For` or similar headers. If socket peer information is absent, a
valid configured bearer key is hashed as a fallback; otherwise requests share
an `unknown-client` bucket.

This means legitimate users behind the same NAT, CGNAT, CDN, or reverse proxy
share the same IP budget. It does not block a geographic region, but can cause
collateral `429 Too Many Requests` responses for clients sharing an egress IP.
The current single instance-wide API key does not provide per-user fairness.
Do not enable forwarded-header identity without restricting the listener to a
known trusted proxy and validating the proxy chain. Browser/device fingerprint
limits are intentionally absent: they are spoofable, unstable, and introduce
privacy concerns. For shared-IP deployments, use appropriately sized limits or
enforce per-user quotas/rate limits in the authenticated application or trusted
edge proxy.

## Current mitigations and residual risks

- Authentication is enabled by default and startup rejects missing credentials
  under protected policies.
- Input bytes are counted from the body; declared type/length are hints, not
  trusted enforcement.
- Processing uses configurable dimension/allocation limits and memory
  admission. Values can be increased without a project-defined hard ceiling;
  a bad operator configuration can exhaust host/container memory.
- Async jobs use SQLite persistence, leases, retries, dedupe, generations, and
  conditional publication where available. Delivery is at-least-once, not
  exactly-once; handlers and external side effects must be idempotent or
  fenced.
- The worker is inside the deployment trust boundary. Compromise of a worker
  or its storage credentials can affect objects it is permitted to access.
- Instance-level API keys do not provide tenant-level authorization. A
  multi-tenant ERP must authorize users and derive namespace paths server-side.
- Per-process in-memory rate limits do not coordinate across replicas.

## Operational requirements

Keep Core and worker endpoints on trusted networks, use TLS for remote
connections, protect API/storage/database secrets, restrict filesystem access,
persist SQLite and storage data, and monitor `429`, `5xx`, readiness, job
failures, disk usage, and memory. See [Security](security.md),
[Reliability](reliability.md), and [Deployment](deployment.md).

## Security test coverage

The repository smoke tests cover default/private authentication, explicitly
configured public policies, missing-key startup rejection, rate-limit responses,
request-size/type validation, and several storage/worker failure paths. These
are regression checks, not an independent security assessment. Additional
security-focused checks should include authorization-boundary tests through a
real multi-tenant ERP integration, trusted-proxy spoofing tests before any
proxy-IP mode is added, worker-token and socket-permission tests, dependency
update/vulnerability review, and periodic external penetration testing. Record
scope, version, environment, and unresolved findings; do not describe these as
passed until they have actually been run.

## Out of scope / not yet demonstrated

No independent penetration test, formal tenant ACL system, trusted-proxy IP
mode, distributed rate limiter, or formal security certification is claimed.
