# 0002: After a failed write or fsync, the log stops

Status: accepted

## Context

When `fsync` returns an error, what the file now contains is unknowable. Some
pages may have reached the disk, some not, and on several systems the kernel
marks the failed pages clean, so a second `fsync` can return success without
having written anything. A database that retried after a failed fsync and then
acknowledged the data would be lying to its clients. This is a documented way
real databases have lost data.

## Options

1. **Retry.** Try the fsync again. If it passes, carry on.
2. **Fail the batch, keep going.** Return an error to those callers and accept
   new appends.
3. **Fail-stop.** Return an error to the callers in that batch and refuse all
   further appends until the log is reopened.

## Decision

Option 3. The first failed write or fsync stores the error. Every request from
then on gets `ErrFailed` without touching the file. Records from the failed batch
never become visible to readers (the high-water mark moves only after the
fsync succeeds). Reopening the log runs recovery, which reads what actually
reached the disk and keeps exactly the records that are intact.

The same applies if the background fsync under `SyncInterval` fails.

## Evidence

`TestFailedFsyncStopsTheLog` makes fsync fail, then makes it succeed again, and
checks that the log still refuses to carry on, that `End` did not move, and
that after a power cut every record acknowledged before the failure is present.
The crash-at-every-step test also fails writes and fsyncs at each position.

## Consequences

- A transient disk hiccup takes the log down until someone restarts it. For a
  system that holds the only copy of the data, that is the right trade.
- A wrapper that restarts the process (a supervisor, a container restart
  policy) turns this into a short outage. The HTTP server answers `503` with
  `unavailable` while the log is failed.
