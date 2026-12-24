# Changelog

## Unreleased

- Exercise concurrent reads during retention on the real filesystem.
- Count exactly the requested number of records in append and read benchmarks.
- Verify stopped logs on a read-only mount and ignore stray topic files.
- Report complete frames with bad checksums during verification and stop
  appending if retention fails to sync a directory.
- Refresh the Linux image and default Compose to a named volume with a health check.

## 0.1.0

- Append-only commit log: checksummed frames, consecutive offsets, segment
  files, sparse index, retention by size.
- Group commit: concurrent appends share one fsync.
- Crash recovery: a torn tail is cut off at open; intact data in the wrong
  place refuses to open.
- Fail-stop after a failed write or fsync.
- Topics and consumer-group offsets over HTTP, with long-poll fetch.
- `spindle verify` checks every segment of a data directory.
