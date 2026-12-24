# Failure modes

What goes wrong, what spindle does about it, and which test shows it. "Not
tested" means the behaviour is designed but no automated test covers it. The
simulated-disk tests model a power cut; the process-kill tests use the real
disk but only end the process (see ADR 0005).

| What goes wrong | What happens | Evidence |
|---|---|---|
| Power is cut at any point in a write, a segment roll, or a deletion | Every acknowledged record is present after recovery, byte for byte. Offsets stay consecutive. The log accepts writes again. | `TestCrashAtEveryStep`: every one of 161 (no retention) and 205 (retention) disk operations, 3 random disk states each |
| Several writers when the power is cut | Same promise. | `TestCrashWithConcurrentWriters` |
| A mix of appends, restarts and cuts in random order | Same promise after every recovery. | `TestRandomHistoryWithCrashes` (rapid, 100 histories) |
| The server process is killed (`kill -9`) while clients write | Every acknowledged record is at exactly its acknowledged offset. A client that never saw the reply and retried can create a duplicate. | `internal/e2e` kill test: 24,000 records, 23 to 99 kills per run, 160 to 207 duplicates, none lost |
| A write is torn: a frame cut short, or a zero-filled or garbage tail | Found by checksum at Open and cut off; earlier records are untouched. | `TestTornTailIsCutOffAtOpen`, `TestZeroFilledTailIsCutOff`, `TestGarbageTailIsCutOff` |
| Arbitrary bytes follow the last good record | Open recovers every earlier record or refuses with `ErrCorrupt`; never panics. | `FuzzOpenArbitraryTail` (75,000 runs) |
| An append fsync fails | The log stops: that batch and every later append get `ErrFailed`, readers never see the batch. Reopen to recover. | `TestFailedFsyncStopsTheLog` |
| Syncing the directory after a retention removal fails | The log stops before another segment can be removed. The segment whose removal did not sync can reappear after a crash. | `TestRetentionStopsWhenADirectorySyncFails` |
| Offline verification encounters a complete frame with a bad checksum in the newest segment | The verifier reports corruption and leaves the file untouched. | `TestVerifyReportsBadChecksumInNewestSegment` |
| A new segment's file name is lost in a crash | Cannot happen: the directory is synced before any record is written to it. | mutation: removing the sync fails the crash tests (ADR 0004) |
| A new topic's directory is lost in a crash | Cannot happen: `Open` syncs each parent directory on the way down. | mutation: four crash tests fail without it (ADR 0004) |
| Bit rot or damage in the middle of the **newest** segment | Recovery keeps everything before the first bad frame and **drops what follows, including intact acknowledged records**. | `TestDamageInTheNewestSegmentLosesWhatFollowsIt` (pins the limit down, ADR 0003) |
| Damage in an older segment | Not seen at Open. The first read through it returns `ErrCorrupt`; bad data is never returned. `spindle verify` finds it on demand. | `TestCorruptionInASealedSegmentIsNeverReturnedAsData` |
| A record is missing from the middle of an older segment | Every checksum passes, but the offsets have a gap, so it is `ErrCorrupt`. | `TestRecordMissingFromASealedSegmentIsDetected` |
| An intact frame is in the wrong place | Open refuses (`ErrCorrupt`) and leaves the file alone, rather than cutting it as if it were a torn write. | `TestFrameWithTheWrongOffsetFailsOpen` |
| Any single bit of a frame flips | Detected. | `TestEveryBitFlipIsDetected` (every bit of an example frame) |
| A second log (or process) opens a directory already in use | `Open` returns `ErrLocked`; nothing is written. The lock vanishes if the process dies. | `TestSecondLogOnTheSameDirectoryIsRefused`, `TestTheRealFilesystemLocksToo` (ADR 0007) |
| Two topic names are the same directory on this OS (`a` and `a.`), or a name is a Windows device (`nul`, `con`) | Refused at the API with `400 invalid_name`. | `TestTopicNames` (ADR 0007) |
| A stray file sits in the `topics` directory | Ignored; the server starts. | `TestStrayFilesInTheTopicsDirectoryAreIgnored` |
| Retention cannot delete a segment (another program has it open) | Nothing newer is deleted until it can be; no gap is ever left on disk. | `TestRetentionNeverDeletesPastASegmentItCouldNotDelete` |
| A read races shutdown | `ErrClosed` (`503`), not a misleading "deleted by retention". | `TestReadAfterCloseSaysClosed` |
| A consumer committed an offset, then the power was cut under `SyncInterval` or `SyncNever` and the topic lost its last records | At start the committed offset is pulled back to the end of the topic, so the consumer does not later skip the new records that reuse those offsets. | `TestCommittedOffsetsNeverPointPastTheirTopicAfterACrash` |
| A consumer group's committed offset when the power is cut | A commit that returned is still there. | `TestCommittedOffsetSurvivesAPowerCut` (25 disk states) |
| Many clients append at once | Their appends share fsyncs; offsets are unique and consecutive. | `TestGroupCommitSharesFsyncs`, benchmarks |
| Retention deletes a segment a reader is using | The reader finishes or gets `ErrOffsetOutOfRange`; it never reads freed data. | `TestReadersDuringRetention` runs concurrent readers on the simulated and real filesystem. |
| A record larger than 1 MiB, an oversized HTTP body, malformed JSON | Rejected (`413`/`400`), nothing written. | `internal/server` tests |
| The client disconnects or the request times out | `503 cancelled`, not logged as a server fault. The records may still have been written. | by design; Not tested |
| `SyncInterval` or `SyncNever` and the power is cut | Up to `SyncEvery` of acknowledged records (or, for `SyncNever`, whatever the OS had not flushed) can be lost. This is the policy working as documented. | `TestSyncIntervalReturnsBeforeSyncing` shows the early return; the loss window is by definition |
| Windows power loss | **Not claimed.** Directory syncs are skipped there (NTFS journals metadata), and this project has not been tested against a real power cut on any OS. | ADR 0004 |
| The offsets log grows | By one small record per commit, forever. | design limit, ADR 0006 |
| A hot topic and a slow disk | Throughput is bounded by fsync latency per batch. | `bench/`, ADR 0001 |
