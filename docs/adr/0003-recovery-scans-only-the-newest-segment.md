# 0003: Recovery scans only the newest segment

Status: accepted

## Context

After a crash the log must find out how much of its last write survived. A
log can be hundreds of gigabytes in thousands of segments, so opening it must
not read all of it.

## Decision

- **The newest segment is scanned on every Open.** Each frame is checked: its
  length is plausible, its checksum matches, and the offset inside it is the one
  expected. The scan keeps every good frame and cuts the file at the end of the
  last one.
- **Older segments are not scanned at Open.** A segment is only created after
  the previous one was fsynced and sealed (`roll`), so an older segment cannot
  have a torn tail. Its end offset is known from the next segment's name. Its
  sparse index is built the first time it is read, by a full scan that also
  verifies it. `spindle verify` (`Verify`) scans everything on demand.
- **Three kinds of bad bytes are told apart:**

| What recovery finds | Meaning | What it does |
|---|---|---|
| a frame cut short at the end | a write the crash interrupted | cut it off |
| a bad checksum or impossible length | a torn or garbled tail (a zero-filled tail looks like this) | cut it off from there |
| an intact frame with the wrong offset | not a torn write: a misplaced file or a bug | refuse to open (`ErrCorrupt`), change nothing |

- Damage found later, in an older segment, is reported as `ErrCorrupt` by the
  read that meets it. Bad data is never returned as if it were good.

## The limit, stated plainly

Recovery cannot tell a torn tail from bit rot in the middle of the newest
segment. Both look like "the frames stop being valid here". It keeps everything
before the first bad frame and drops everything after it, including records that
were acknowledged and are physically intact. (Kafka behaves the same way after
an unclean shutdown.) `TestDamageInTheNewestSegmentLosesWhatFollowsIt` pins this
behaviour down so it cannot change by accident. Detecting it would need a
second copy or a separate commit marker, which is out of scope.

## Evidence

- Tests for a torn tail, a zero-filled tail, random garbage (50 cases), damage
  in the middle, a wrong-offset frame (the file is left untouched), and a
  record spliced out of a sealed segment (every checksum still passes; the gap
  in offsets exposes it).
- A fuzzer (`FuzzOpenArbitraryTail`) puts arbitrary bytes after three good
  records. Open must either recover all three or fail with `ErrCorrupt`, and
  the log must then accept writes and verify clean. Run for 20 seconds it made
  75,000 attempts without a failure.
- Removing the code that cuts the tail makes the crash test fail.
