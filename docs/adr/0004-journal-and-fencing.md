# ADR 0004: Mutation journal and job fencing

- Status: Accepted for current storage catalog and async processing flows
- Date: 2026-12-03

## Context

SQLite and LocalFS/S3 do not share a transaction. A crash can occur between a
storage mutation and recording or applying its catalog effects. Leases can
expire while a worker is slow or disconnected, allowing a retry to overlap an
older attempt.

## Decision

Journal supported HTTP storage mutations before executing the storage action,
reconcile pending entries after restart, and make catalog application
idempotent. Durable jobs use leases, retry state, stable job/dedupe identities,
unique per-claim lease-owner tokens, attempt generations, per-attempt output
staging, and conditional publication where supported. A successful job handler
must tolerate repeated invocation.

## Alternatives considered

- Claim exactly-once execution: impossible across independent SQLite and
  storage transactions without a shared transactional system.
- Rely only on leases: a lease reduces concurrent ownership but does not stop a
  stale executor from finishing after expiry.
- Reconcile solely by full scans: simple correctness fallback, but expensive
  and slow for large storage.

## Consequences

The delivery model is at-least-once. Fencing protects publication paths that
carry generation or expected-version checks; it does not make every external
side effect transactional. Direct storage edits and failures between object
store operations and SQLite updates can remain temporarily inconsistent until
reconciliation. Operators should monitor failures and preserve both metadata
and object storage during recovery.

## Revisit when

Adding a processor/job with non-idempotent external effects, changing storage
providers, or requiring stronger atomicity. Document each new side effect,
dedupe key, fencing token, retry window, and recovery action.
