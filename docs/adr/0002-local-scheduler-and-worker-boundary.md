# ADR 0002: Local scheduler and processor workers

- Status: Accepted for the current implementation
- Date: 2026-12-03

## Context

The Core owns HTTP admission, authorization, durable job identity, storage
publication, and recovery. CPU-heavy processing can run in-process or in a
separate image-worker. The current worker transport is local HTTP over a Unix
domain socket; remote worker transport is a separate future boundary.

## Decision

Keep scheduling and durable job state in the Core's local SQLite catalog.
Treat workers as replaceable executors that receive a versioned assignment,
read staged input, and write output to an assignment-specific staging key.
The Core publishes and verifies output, then schedules cleanup. Synchronous
HTTP operations may await an in-process or worker result; durable async jobs
also use the same processor boundary and persist their lifecycle in the Core.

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
Workers are trusted deployment components with access to the configured
storage. Assignment execution can repeat; per-attempt output keys and Core
publication checks prevent an old worker attempt from becoming authoritative.

## Revisit when

Measured CPU saturation, throughput, or availability needs justify remote or
shared workers, or a processor needs stronger isolation. Specify authentication,
transport security, shared-storage permissions, fencing, and failure recovery
before widening the trust boundary.
