# 0006: Consumer group offsets are stored in a log

Status: accepted

## Context

A consumer group needs to remember how far it has read, across restarts and
crashes of the server.

## Options

1. **A small file rewritten on each commit** (write temp, fsync, rename). Needs
   rename durability and atomic replace, which the `FS` interface does not have
   and which brings its own crash cases.
2. **A database.** A new dependency and a second persistence story.
3. **A log of commits**, one record per commit, replayed on start. Kafka does the
   same with its internal `__consumer_offsets` topic.

## Decision

Option 3. The `_offsets` log is an ordinary spindle log with `SyncAlways`, so a
commit that returns is durable by the same mechanism, and the same crash tests
cover it. The key is `group NUL topic`, the value is the offset. On start the
log is replayed and the last record for each key wins. A topic name cannot start
with an underscore, so the name `_offsets` can never clash with a topic.

`TestCommittedOffsetSurvivesAPowerCut` crashes the disk 25 ways after a commit.

## Limits

- The log is never compacted: it grows by one small record per commit. A
  consumer that commits after every message produces roughly 50 bytes per
  message of history that is never reclaimed. Compaction needs an atomic
  directory swap or a compacted segment type; both are out of scope.
- Retention is deliberately off for this log, since deleting old records would
  delete live offsets.
- A commit may point at any offset up to the end of the topic, including one
  that retention has since deleted. A consumer that resumes there gets
  `offset_out_of_range` and must choose where to restart.
