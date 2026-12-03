# Architecture Decision Records

ADRs record decisions that shape the system and the conditions that could make
them worth revisiting. They complement the current-state [Architecture](../architecture.md)
and [Reliability](../reliability.md) guides; they are not promises that future
alternatives are already implemented.

| ADR | Decision |
| --- | --- |
| [0000](0000-file-infrastructure-architecture.md) | Evolve the image-only executable into modular file infrastructure |
| [0001](0001-local-sqlite-catalogs.md) | Local SQLite/WAL catalogs for single-Core durable state |
| [0002](0002-local-scheduler-and-worker-boundary.md) | Local durable scheduler and separate processor workers |
| [0003](0003-transfer-streaming-and-processing-buffers.md) | Bounded transfer streaming and processor-owned buffering |
| [0004](0004-journal-and-fencing.md) | Mutation journal, leases, generations, and conditional publication |
| [0005](0005-generic-processor-contract.md) | Generic processor envelope with capability-owned options |
