# 0004: Creating a file or directory is not durable until its parent is synced

Status: accepted. Two bugs of this kind were found by the tests during
development, which is why this record exists.

## Context

`fsync` on a file makes its contents durable. It does not make the file's name
durable: that is an entry in the parent directory, and the entry reaches the
disk only when the directory is synced. A log that creates a segment, fsyncs
data into it, acknowledges the records and then crashes can find the file
gone. Every acknowledged record in it goes with it. The same holds for a newly
created directory in its own parent, and for deleting old segments.

## Decision

- `createSegment` calls `SyncDir` on the log's directory before anything is
  written to the new file, so no record can be acknowledged inside a file whose
  name might not survive.
- `Open` calls `makeDirDurable`, which syncs the parent of every directory on
  the way down to the log's directory, so a brand new topic cannot vanish.
- Segment deletion by retention syncs the directory afterwards. A deletion
  that is lost only brings an old segment back, which is harmless.
- `roll` fsyncs the old segment before creating the next, so that finding a newer
  file after a crash proves the older one is intact.

## How it was found

The simulated disk (ADR 0005) models directory entries as durable only after
`SyncDir`, and drops unsynced ones at random when the power is cut.

1. Removing the `SyncDir` in `createSegment` made `TestCrashAtEveryStep` fail on
   the very first records: "ACKNOWLEDGED record 0 was lost".
2. The broker tests exposed a second, unplanned instance: after a crash the
   whole `topics/orders` directory could be missing, because only files inside
   it had been synced. The simulated disk did not yet model directories, which
   was a gap in the test tool; closing it exposed the gap in the log. After
   the fix, replacing `makeDirDurable` with a plain `MkdirAll` makes four crash
   tests fail.

## Platform note

Windows does not allow opening a directory to sync it, so `SyncDir` does nothing
there. NTFS journals metadata operations, which usually gives similar
protection, but this project cannot show that, and all durability claims in the
README are about the logic tested against the simulated disk and about process
kills, not about Windows power loss.
