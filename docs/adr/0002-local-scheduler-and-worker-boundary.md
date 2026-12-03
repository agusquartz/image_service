# ADR 0002: Local scheduler and processor workers

- Status: Accepted for the current implementation
- Date: 2026-12-03

## Context

The Core owns HTTP admission, authorization, durable job identity, storage
publication, and recovery. CPU-heavy processing can run in-process or in a
separate image-worker. Workers on the same host can use HTTP over a Unix-domain
socket. Workers on another host need TCP, encrypted transport, and a clear
authentication boundary without exposing Core's internal control routes.

## Decision

Keep scheduling and durable job state in the Core's local SQLite catalog.
Treat workers as replaceable executors that receive a versioned assignment,
read staged input, and write output to an assignment-specific staging key.
The Core publishes and verifies output, then schedules cleanup. Synchronous
HTTP operations may await an in-process or worker result; durable async jobs
also use the same processor boundary and persist their lifecycle in the Core.
Use an owner-restricted Unix-domain socket for local workers. For remote
workers, the worker connects to an HTTPS endpoint, verifies the server
certificate, and may present a client certificate to a trusted
TLS-terminating proxy. Core also requires the dedicated bearer token and must
only accept forwarded control traffic from that proxy. Plain HTTP is permitted
only for loopback development.

## Alternatives considered

- Worker-owned job catalog: splits recovery ownership and complicates client
  status and retries.
- Worker writes directly to final object keys: makes stale attempts and
  partially published output harder to fence.
- Distributed scheduler now: unnecessary while each Core owns its own data and
  SQLite database.

## Consequences

The Core remains a coordination component and can be a bottleneck for control
traffic, but image bytes need not pass through it during final publication.
The TLS proxy, not Core, validates client certificates; the bearer token remains
the application authorization mechanism. Workers are trusted deployment
components with access to the configured storage. Storage credentials are
deployment-scoped, not issued per job. Assignment execution can repeat;
per-attempt output keys and Core publication checks prevent an old worker
attempt from becoming authoritative.

## Revisit when

Measurements justify native TLS termination in Core, per-job storage
capabilities, cross-Core coordination, or a stronger worker identity mechanism.
Keep the TLS proxy and storage permission model explicit while the current
single-Core design remains sufficient.
