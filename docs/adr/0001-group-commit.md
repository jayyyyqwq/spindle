# 0001: One writer goroutine, group commit, acknowledge after fsync

Status: accepted

## Context

An fsync is the slowest thing the log does by far. If every `Append` fsynced on
its own, throughput would be capped at one over the fsync time, whatever the CPU
could do. Yet an acknowledged record has to be on disk.

## Options

1. **Each caller writes and fsyncs under a mutex.** Simple, and exactly one fsync
   per record.
2. **A background flusher** that fsyncs on a timer, with `Append` returning
   after the write. Fast, but an acknowledged record can be lost (this is
   `SyncInterval`, offered as a weaker option).
3. **One committer goroutine** takes every append that is waiting, writes them
   in one call, fsyncs once, and then releases all of them (group commit).

## Decision

Option 3 is the default (`SyncAlways`).

- Callers send a request to a queue and wait. The committer takes the first
  request, then drains whatever else is already queued (up to 4 MiB), writes
  them with one `WriteAt`, fsyncs, and wakes every caller.
- While the committer is inside an fsync, new requests pile up, so the batch
  size follows the load without any timer or tuning. There is no linger delay:
  a lone caller is never made to wait for company.
- The committer is the only writer, so it also assigns offsets, which makes
  them consecutive and unique by construction.
- Records become visible to readers only after the fsync, so a reader can never
  see a record that a crash could take back.

## What it buys

Median of 5 runs on the benchmark laptop (`bench/README.md`), 100-byte records:

| Writers | Records per second | Appends sharing one fsync |
|---|---|---|
| 1 | about 1,070 | 1 |
| 8 | about 4,330 | 4 |
| 64 | about 34,300 | 32 |

A caller that sends 100 records per `Append` reaches about 101,000 per second
with a single writer. The two ways to amortise an fsync, many callers or
big batches, are both available and both measured.

## Consequences

- One goroutine does all the writing. That is a ceiling on write throughput
  (about 960,000 records per second with no fsync at all on this machine), far
  above what the disk allows with fsync.
- Latency for a lone writer is one fsync. Group commit improves throughput, not
  the latency of a single request.
- An error in a batch fails every request in it. After a failed write or fsync
  the log stops (ADR 0002).
- A caller whose context ends while waiting gets `ctx.Err()`, but its records may
  still be written. The API documents this, since "I stopped waiting" is not "it
  did not happen".
