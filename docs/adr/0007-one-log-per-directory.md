# 0007: One log per directory, enforced

Status: accepted. Added after an independent review reproduced data loss.

## Context

A log assumes it is the only writer of its directory: it keeps the next offset in
memory and writes there. Two logs on one directory each hand out offset 0, then
1, and each overwrites the other's bytes. Nothing in the first version prevented
that, and the broker, one level up, could create exactly that situation.

The review found it with topic names. On Windows (NTFS) the names `a` and `a.`
are the same directory. The broker saw two topics, opened two logs on one
directory, and acknowledged writes to both. Reading back returned errors, and
`spindle verify` showed two acknowledged records gone. The names `nul`, `con` and
`aux.txt` are Windows device names and made the server return `500` for a bad
client request.

## Decision

1. **Lock the directory.** `Open` takes an operating-system lock on a `LOCK` file
   in the log's directory and `Close` releases it. A second `Open` returns
   `ErrLocked`. The lock is a `flock` on Unix and a file opened with a share mode
   of zero on Windows (no dependency needed). Both are released by the operating
   system if the process dies, so a crashed server restarts normally; a lock
   file created with `O_EXCL` would not have been.
2. **Make aliasing names impossible.** A topic name may not end in `.`, and may
   not be a Windows device name (`con`, `prn`, `aux`, `nul`, `com0`-`com9`,
   `lpt0`-`lpt9`, with or without an extension). These are refused on every
   operating system, so a data directory can be moved between them.
3. **Discover topics by directory, not by name.** The broker lists
   subdirectories only, so a stray file such as `desktop.ini` cannot stop the
   server from starting.

The lock is the safety net and the name rules are the fix: even a name nobody
thought of that happens to alias would now fail at `Open` instead of corrupting
data.

## Evidence

- `TestSecondLogOnTheSameDirectoryIsRefused` (simulated disk) and
  `TestTheRealFilesystemLocksToo` (real disk) open a directory twice.
- `TestAFailedOpenReleasesItsLock`: a failed `Open` does not leave the directory
  locked.
- `TestTopicNames` lists the rejected and accepted names.
- The kill test restarts the server dozens of times with no stale lock.

## A cost found by testing

The first version of the Windows lock made the kill test fail about one run in
five: after the server was killed, the next start sometimes found the `LOCK` file
still open and gave up. The cause was not determined (handle teardown after a
kill, or a virus scanner touching a file that was just in use, both fit). A real
second log keeps the lock for as long as it lives, whereas this was a matter of
milliseconds, so `Open` now retries a sharing violation for up to 1.5 seconds
before reporting `ErrLocked`. The kill test then passed every run (seven so far). The
price is that on Windows a restart after a hard kill can wait a moment for the
lock, and a genuine second `Open` takes 1.5 seconds to be refused. On Unix the
lock is released the instant the process dies and there is no wait.

## Limits

- On a platform with neither `flock` nor Windows share modes (this build has a
  stub), there is no lock. The README says so.
- A network filesystem may not honour the lock. Do not share a data directory
  between hosts.
- The lock protects against another process opening the directory, not against
  another program writing into it.
