# Performance Engineering Report

## Purpose

This report describes how to interpret and reproduce the exploratory runs in
[`bench/`](../bench/README.md). Results are evidence for a particular host,
build, storage backend, and configuration, not a universal capacity promise.

## What to record

For each run, preserve the release/commit and build features, CPU model and
architecture, RAM and container limits, OS/kernel, storage backend and network
placement, configuration and worker count, request mix and payload size,
concurrency or arrival rate, duration/warm-up, and tool/version. Report
throughput, latency percentiles, HTTP errors/timeouts, dropped iterations,
process/container RSS, CPU, storage latency, and job queue depth where
available. Keep raw private logs and credentials out of Git.

## Reading current benchmark material

The repository's `bench` material is exploratory. It does not establish
million-request concurrency, a production SLO, or a safe universal RPS ceiling.
The sustained constrained multi-instance run completed the 320 RPS stage with
no HTTP failures or dropped iterations. At 640 RPS it recorded 105 HTTP `503`
responses and 58 dropped iterations. The 1,280 RPS ramp was stopped early
after one container reached 95 MiB of its 100 MiB limit and the generator
reached 512 VUs; it was not a valid steady-state result. No OOM or restart was
reported. Interpret this as a capacity boundary for that run, not a
cross-hardware comparison or proof that every error originated inside the
service. Consult the linked raw run notes for exact setup before comparing.

## Reproducibility and next measurements

Use a fixed dataset and seeded resource identifiers; warm up storage; separate
sync and async POST/PUT; include GET and DELETE; report successful operations
separately from accepted jobs; and verify async jobs reached terminal success
before counting them. Ramp in stages and stop on sustained errors, memory
pressure, storage saturation, or growing queue lag. Repeat runs and report
variance. Do not extrapolate linearly to one million simultaneous requests:
connection setup, queues, storage, network, and memory pressure introduce
nonlinear limits.

The current `/metrics` endpoint covers HTTP request totals, request duration,
and rate-limited count. It does not currently expose processing profiles,
storage latency/usage, per-job queue depth, or process RSS. Collect those from
the runtime/orchestrator or add explicitly scoped metrics before claiming them.
