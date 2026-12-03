# ADR 0005: Generic processor contract

- Status: Accepted
- Date: 2026-12-03

## Context

The project is file infrastructure with image processing as its first
capability. A shared contract that directly requires output dimensions and
image decoder limits makes future document, video, or blob processors depend
on image concepts.

## Decision

Keep the shared request/result envelope format-neutral: input bytes and media
type, generic output byte limits, opaque capability-specific options, output
bytes/media type, and opaque metadata. Each capability owns and validates its
own option and metadata schema. The image adapter owns image dimensions,
decoder allocation, and WebP policy. Version the worker wire protocol when its
serialized envelope changes.

## Alternatives considered

- Put optional image fields directly on the shared request: easy initially,
  but every new capability grows a cross-capability field bag.
- Add a crate per capability immediately: creates crate overhead before there
  is another implemented processor.
- Use opaque JSON for all fields: weakens generic invariants. Keep common
  resource limits typed and only capability-specific settings opaque.

## Consequences

The contract is generic at the execution boundary while concrete capability
schemas remain strongly validated by their owners. The Core must not interpret
opaque options or metadata except in a capability-specific adapter. Wire
protocol v4 carries the generic request and result envelope. The in-process
contract still materializes source input as `Bytes`; it does not yet promise
streaming processor input for large files. Keep this straightforward path for
the current bounded image workload, using configurable input and concurrency
limits. Before adding large-file capabilities such as video, evolve the
contract additively with a format-neutral staged-source/reference input and
bounded asynchronous reads, while retaining `Bytes` for smaller inputs.
Staging ownership and cleanup belong to the Core. Incremental source reads
reduce compressed-input buffering, but do not guarantee low decoder memory;
for example, image codecs may still allocate decoded pixels.

## Revisit when

There is a second production processor, options need schema negotiation, or
large-file processors need streamed/storage-reference input. In that case,
introduce a generic async input-source abstraction rather than adding
image-specific fields. If options need schema negotiation or opaque metadata
prevents useful generic orchestration, introduce typed
capability-specific payloads behind an explicit versioned envelope rather than
adding image fields to the shared request.
