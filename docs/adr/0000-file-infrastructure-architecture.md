# ADR 0000: Evolve to modular file infrastructure

- Status: Accepted in the current development branch; not part of the `v0.1.0` production baseline
- Date: 2026-12-03

## Context

The published [`v0.1.0` production baseline](https://github.com/agusquartz/image_service/releases/tag/v0.1.0)
is an image-processing and storage service distributed as a standalone Linux
binary. Its public purpose and runtime are centered on accepting images,
validating and converting them to WebP, and storing the result.

The project direction is broader: provide file infrastructure, where image
handling is the first processor capability. Keeping HTTP, durable coordination,
image processing, worker execution, and storage in one image-specific binary
would make future processors increase the Core's dependency, binary, and
operational footprint. The system also needs builds that can omit the local
image implementation and delegate processing to a separate process.

## Decision

Evolve the implementation toward a modular Core plus capability processors:

- **Core (`file-core`)** owns HTTP APIs, authentication, configuration, request
  admission, storage coordination, lifecycle, durable job identity, and final
  publication.
- **Processor contract (`processor-contract`)** defines a format-neutral
  request/result envelope and capability identity. Capability-specific
  settings and result metadata stay with their processor.
- **Image capability (`processor-image`)** owns image decoding, WebP policy,
  dimensions, decoder safeguards, and image result metadata. It can be linked
  in-process when the corresponding Cargo feature is enabled.
- **Worker protocol (`worker-protocol`)** defines versioned control messages
  and storage references. It does not make unimplemented capabilities
  available by merely listing their names.
- **Worker runtime (`worker-runtime`)** builds the separate `image-worker`
  executable. The local worker transport uses an owner-restricted Unix-domain
  socket. Core remains the source of durable state and publishes worker output
  from per-attempt staging after the job is validated.
- **Cargo features** let deployments include the in-process image processor,
  worker dispatch, both, or neither where supported. The default build keeps
  the current image API behavior for compatibility.

For synchronous image APIs, Core may dispatch processing to a worker and await
the result before responding. Durable image-job APIs persist acceptance and
progress in the Core and can return before processing finishes. Both modes use
the same capability boundary; a worker does not force every HTTP operation to
become asynchronous.

## Alternatives considered

- Keep one image-only executable and add each processor into it: simplest in
  the short term, but makes Core size and dependencies grow with every
  capability and prevents image-free builds.
- Move all HTTP and durable state into each processor: duplicates API,
  authorization, persistence, and recovery behavior across capabilities.
- Make every operation worker-only and asynchronous: simplifies the Core
  runtime but changes synchronous API behavior and is unnecessary when a
  processor can be awaited before replying.
- Introduce a distributed scheduler and shared worker pool immediately: adds
  cross-instance consistency, networking, and operations before current
  single-Core ownership requires them.

## Consequences

The Core can remain comparatively small and processor capabilities can be
compiled or deployed independently. Durable job state and storage publication
remain centralized in the Core, which gives retries one owner and allows both
synchronous and asynchronous HTTP contracts.

The split adds crate boundaries, feature combinations, a versioned worker
protocol, and deployment coordination between Core and worker binaries. A
protocol-incompatible Core and worker cannot safely process assignments and
must be upgraded together. The current in-process contract still materializes
input as `Bytes`; large-file streaming through processor execution is not yet
provided. Image is the only implemented processing capability; Video,
Document, and Blob names in capability enums/protocol types are extension
points, not working processors.

The `v0.1.0` release remains a valid monolithic production baseline. This ADR
describes the development architecture and does not retroactively claim that
workers, feature-selected builds, or generic processors were included in that
release.

## Revisit when

There is a second production processor, Core/worker process boundaries need to
cross hosts, multiple Cores need shared job ownership, worker output needs a
different storage trust model, or measured large-file workloads require a
streaming processor input contract. Revisit compatibility and migration
strategy before changing public API behavior or persisted job formats.
