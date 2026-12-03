# ADR 0001: Local SQLite/WAL catalogs

- Status: Accepted for the current single-Core deployment model
- Date: 2026-12-03

## Context

The Core needs durable jobs, upload-session state, and an optional storage
inventory. These records are local coordination state; the image objects live
in LocalFS or S3-compatible storage. The current scheduler and catalogs belong
to one Core process/instance.

## Decision

Use SQLite with WAL mode for local durable metadata and job state. Keep
connections behind the owning crate/module API, use bounded work and indexed
queries, and keep large file payloads in configured storage rather than the
database.

## Alternatives considered

- In-memory maps: lower setup cost, but state is lost on restart.
- PostgreSQL: supports shared/distributed coordination, but adds an operational
  service and is not required by the current single-Core ownership boundary.
- Object-storage metadata alone: does not provide the transactional query and
  lease primitives needed by the scheduler.

## Consequences

SQLite is simple to deploy and recover as a local database, but is not a
distributed scheduler or a cross-Core lock service. Database backups must be
consistent with WAL state and, for restoration, aligned with the corresponding
storage state. A single connection mutex can serialize some database work;
measure contention before changing the design.

## Revisit when

Multiple Core instances must share job ownership/catalog state, observed SQLite
contention violates the deployment's latency objectives, or operational
requirements demand a managed database. Any replacement must preserve job
identity, lease/recovery, migrations, and restore semantics.
