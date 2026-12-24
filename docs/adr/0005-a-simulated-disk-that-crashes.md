# 0005: Test durability against a simulated disk, not by pulling the plug

Status: accepted

## Context

The promise is "an acknowledged record survives a crash". Killing the process
(`kill -9`) tests part of it, but a killed process leaves the operating
system's cache intact: every `write` the process made still reaches the disk.
A power cut does not. On a laptop with a consumer SSD, power-cut testing is
slow, destructive and not repeatable.

## Decision

`internal/memfs` implements the log's `FS` interface in memory and models what a
disk promises and does not.

- A file has a page-cache view (what reads see) and a durable image (what a
  power cut leaves). `Sync` copies the first into the second.
- On `Crash`, bytes written since the last sync survive **sector by sector, at
  random**: any mix of old and new 512-byte sectors, possibly cut short, with the
  last sector sometimes torn into garbage. Synced bytes never change.
- Creating or removing a file, and creating a directory, is durable only after
  `SyncDir` of its parent. Unsynced ones may vanish, and a vanished directory
  takes its contents with it.
- A failed `Sync` drops the dirty pages, as Linux does: a later successful
  `Sync` does not make them durable (`TestAFailedSyncLosesThePagesForGood`).
- Locks vanish on `Crash`, like a rebooted machine.
- `FailAfter(n)` makes the n-th mutating call fail and every later one, which
  stands in for the process dying between two system calls.

`TestCrashAtEveryStep` runs a fixed workload once to count its disk operations
(161 without retention, 205 with), then once per operation, dying just before
it, then turns the result into 3 different post-crash disks and requires, on
each one, that:

- the log opens;
- offsets are consecutive;
- every acknowledged record is present with identical bytes (unless retention
  legitimately deleted it);
- `Verify` finds nothing wrong and no torn tail remains;
- the log accepts a new write at the right offset.

That is 1,098 crashes at the exact failing positions, not random ones.

## What mutation testing showed

Each of these deliberate bugs was introduced and the tests run:

| Bug introduced | Result |
|---|---|
| no `SyncDir` after creating a segment | crash test fails: acknowledged record lost |
| acknowledge without calling `fsync` | crash and concurrent-writer tests fail |
| recovery finds the torn tail but does not cut it | crash test fails (`Verify` reports a torn tail) |
| plain `MkdirAll` instead of `makeDirDurable` | four crash tests fail |

## What it does not show

- It is a model. A real disk has behaviours it does not capture (write
  reordering across files beyond what `Sync` orders, firmware that lies about
  flushes, bit rot). A bug in the model is possible; the mutation results above
  are the evidence that it is strict enough to catch the common mistakes.
- It does not test the real operating system's `fsync`. The tests that use the
  real disk (`TestOnTheRealFilesystem`, the process-kill test) cover the real
  code path but only for process death.
- Concurrent writers are tested against crashes too, but their interleaving is
  not controlled, so those runs are not exhaustive.
