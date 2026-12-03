# ADR 0003: Bounded transfers and processing buffers

- Status: Accepted for the current image implementation
- Date: 2026-12-03

## Context

Large request and response bodies should not require unbounded memory. At the
same time, image decoding and encoding need access to image data and can use
substantially more memory than the compressed file size.

## Decision

Bound incoming transfers, spill beyond the configured memory threshold to
private staging, enforce actual byte limits, and use bounded streaming for
storage downloads and byte ranges. Image processing separately reserves
estimated memory and applies decoder limits. The input staging threshold is
not a promise that the full image processor is streaming or has constant RAM.

## Alternatives considered

- Buffer every request and download entirely in memory: simple, but memory
  scales with concurrent object sizes.
- Claim end-to-end streaming through image decode/encode: the current image
  codecs still materialize decoded pixels and encoded output.
- Stream decoder input directly: depends on codec support and complicates
  validation, retries, and random-access formats.

## Consequences

Storage GET and range delivery can use bounded chunks and backpressure. Image
processing still needs a decoded working image and bounded output. Configure
limits and memory budgets against actual container/host resources; no universal
hard cap is imposed by the project.

## Revisit when

Codec APIs provide safe incremental processing with measurable memory benefits,
or benchmarks show storage transfer memory is a material constraint. Preserve
byte limits, cancellation behavior, and backpressure under any redesign.
