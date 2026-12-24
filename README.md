<h1 align="center">spindle</h1>

<p align="center">
  An append-only commit log in Go, the storage layer of a Kafka-style broker.<br>
  Standard library only. Built to be killed.
</p>

<p align="center">
  <img alt="go" src="https://img.shields.io/badge/go-1.24%2B-00ADD8">
  <img alt="dependencies" src="https://img.shields.io/badge/dependencies-none-brightgreen">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-blue">
</p>

---

## Read this first

The durability claims are about **process crashes** and about a **simulated
power cut**. The simulated disk is a model, and the real-disk tests only end the
process; none of it has been tested against a real power cut, on any OS. On
Windows, directory syncs are skipped (see the limits below). Details in
[ADR 0005](docs/adr/0005-a-simulated-disk-that-crashes.md).

## What it guarantees

| Guarantee | How | Shown by |
|---|---|---|
| A record acknowledged under `SyncAlways` survives a crash | the batch is fsynced before `Append` returns | `TestCrashAtEveryStep`: killed before each of 366 disk operations, 3 random disk states each |
| Offsets are consecutive, never repeated | one writer goroutine assigns them | `TestGroupCommitSharesFsyncs`, crash tests |
| A torn or garbled tail is found and cut off, earlier data untouched | CRC-32C per record, scan of the newest segment at open | torn, zero-filled and garbage-tail tests, `FuzzOpenArbitraryTail` |
| Damaged data is never returned as good data | checksum and offset checked on every read | `TestCorruptionInASealedSegmentIsNeverReturnedAsData` |
| A durability sync failure stops writes | append or retention sync failure leaves the log in `ErrFailed` until reopened | `TestFailedFsyncStopsTheLog`, `TestRetentionStopsWhenADirectorySyncFails` |
| Concurrent appends share fsyncs | group commit | benchmarks below |

## How an append works

```mermaid
flowchart TD
    A[Append from any goroutine] --> Q[request queue]
    Q --> C[the one committer goroutine]
    C --> G[gather everything waiting<br/>into one batch]
    G --> R{segment full?}
    R -- yes --> S[fsync old segment,<br/>create new one,<br/>sync the directory]
    R -- no --> W
    S --> W[assign offsets,<br/>encode frames with CRC,<br/>one write]
    W --> F[one fsync]
    F -- fails --> X[log stops:<br/>ErrFailed for this batch<br/>and all later ones]
    F -- ok --> V[readers can now see the batch]
    V --> K[release every waiting Append]
```

While the committer is inside an fsync, new appends queue up. The next batch
takes all of them under one fsync, so the more writers there are, the cheaper
each append gets.

## Use it as a library

```go
l, err := spindle.Open(spindle.Options{Dir: "data/orders"})
if err != nil { /* ... */ }
defer l.Close()

first, err := l.Append(ctx, spindle.Record{Key: []byte("k"), Value: []byte("hello")})
// first is the record's offset; with the default SyncAlways it is on disk.

entries, err := l.Read(first, 100, 1<<20) // up to 100 records, about 1 MiB
for _, e := range entries { fmt.Println(e.Offset, string(e.Value)) }

l.Wait(ctx, l.End()) // blocks until a newer record arrives
```

`Options` has the sync policy (`SyncAlways`, `SyncInterval`, `SyncNever`),
segment size and retention. Any storage that implements the small `FS`
interface can be used, which is how the tests crash it.

## Run the server

Run the container demo with `docker compose up -d --build --wait`. Compose
stores the log in the `spindle-data` named volume. To reuse a previous host
directory, set `SPINDLE_DATA_MOUNT=./data` before starting Compose and ensure
the container's user (UID 10001) can write to it.

To run Spindle directly with Go:

```bash
./scripts/setup.sh
./scripts/run.sh
```

Then, from a second terminal:

```bash
curl -s -X POST localhost:9090/topics/orders/records -d '{"records":[{"key":"a","value":"hello"},{"key":"b","value":"world"}]}'
curl -s 'localhost:9090/topics/orders/records?offset=0&max=10'
curl -s 'localhost:9090/topics/orders/records?offset=2&wait_ms=5000'
curl -s -X PUT localhost:9090/groups/workers/topics/orders/offset -d '{"offset":2}'
curl -s localhost:9090/groups/workers/topics/orders/offset
```

The third request waits up to 5 seconds for a record at offset 2 and returns as
soon as one is appended. Topic names are lower case letters, digits, `.`, `_`
and `-`. Keys and values are text; send `"encoding":"base64"` for binary.

| Endpoint | |
|---|---|
| `POST /topics/{topic}/records` | append up to 1,000 records; creates the topic |
| `GET /topics/{topic}/records?offset=&max=&wait_ms=` | read; long poll up to 30 s |
| `GET /topics/{topic}` | start and end offsets |
| `GET /topics` | topic names |
| `PUT` / `GET /groups/{group}/topics/{topic}/offset` | a consumer group's committed offset |

`spindle serve` takes `-dir -addr -sync -segment-bytes -retention-bytes`.
`spindle verify` reads every segment and exits 1 if it finds corruption. It
reports an incomplete newest frame separately. Verify a stopped broker or a
stable filesystem snapshot. In Compose, use the same mounted data:

```bash
docker compose stop spindle
docker compose run --rm --no-deps spindle verify -dir /data
```

When running directly with Go, stop the server and run
`go run ./cmd/spindle verify -dir data`.

## Evidence

- **Crash at every step.** `TestCrashAtEveryStep` counts the disk operations of
  a workload, then runs it again once per operation, dying just before it and
  cutting the power with the simulated disk in a random state. Every
  acknowledged record must come back identical.
- **Bugs on purpose.** Each of these was introduced, and the tests failed:
  skipping the fsync, skipping the directory sync after creating a segment,
  skipping the directory sync of a new topic, and not cutting the torn tail.
  Two of those bugs were first found by the tests while the log was being built
  ([ADR 0004](docs/adr/0004-directory-and-file-creation-durability.md)).
- **Real process kills.** The test builds the server, runs 8 clients, kills the
  process 25 to 100 times per run and restarts it. 24,000 acknowledged records
  were all present at their acknowledged offsets; retries after a lost reply
  made about 200 duplicates, which is what at-least-once produce looks like.
- **Fuzzing.** The frame decoder and crash recovery are fuzzed (657,000 and
  75,000 cases in a 20-second run each, none failing).
- **Concurrent retention.** Readers receive intact consecutive records or an
  offset-out-of-range error while a writer rotates and deletes old segments.
  The regression runs on the simulated and real filesystem.
- **Benchmarks.** See below, and [`bench/README.md`](bench/README.md).
- **Failure modes.** [`docs/failure-modes.md`](docs/failure-modes.md), including
  what is not tested.

## What group commit buys

Historical Windows baseline for 100-byte records with `SyncAlways` (median of 5 runs):

| Writers | Records per second | fsyncs per append |
|---|---|---|
| 1 (an fsync per record) | about 1,070 | 1.0 |
| 8 | about 4,330 | 0.25 |
| 64 | about 34,300 | 0.031 |
| 1, sending 100 records per call | about 101,000 | 0.010 per record |

The log gets cheaper per record as load rises, because one fsync is shared. One
fsync took about 0.93 ms in this run. See the [Linux release results and
benchmark methodology](bench/README.md) for the controlled two-CPU run.

## Known limitations

- **Single node, single partition per topic, no replication.** One disk failure
  loses the data. This is a storage layer, not a cluster.
- **Power-loss durability is untested on real hardware.** Process kills and a
  simulated disk only. On Windows, directory syncs are skipped.
- **Damage in the middle of the newest segment loses what follows it**, even
  intact acknowledged records, because recovery cannot tell it from a torn tail.
  Older segments are protected: damage there is reported, not repaired.
- **Older segments are verified on first read, not at open.** `spindle verify`
  checks everything.
- **Duplicates on retry.** A client that loses a reply and retries writes the
  batch twice. There are no producer ids or idempotent produce.
- **The offsets log never shrinks.** One small record per commit, forever.
- **No authentication, TLS, quotas or compression.** Records are stored in clear.
- **A failed fsync stops the log** until the process restarts. That is on purpose.
- **One process per data directory.** An OS lock enforces it (not on platforms
  without `flock` or Windows share modes, and not across a network filesystem).
  Records handed to `Append` must not be modified until it returns, even after a
  cancelled context, since the log may still be reading them.
- **Not tested:** clients disconnecting mid-request.

## When to use something else

For a real message broker use [Apache Kafka](https://kafka.apache.org/) or
[Redpanda](https://redpanda.com/); for an embedded log in Go,
[tidwall/wal](https://github.com/tidwall/wal) or the write-ahead log inside
etcd. This project is a small, readable log whose crash behaviour is written down
and tested, not a replacement for any of them.

## Layout

```
log.go                     Open, Append (group commit), Read, Wait, retention, Close
segment.go                 segment files, sparse index, the recovery scan
codec.go                   frame format and checksums
verify.go                  Verify: the read-only full check
fs.go                      the FS interface and the real filesystem
internal/memfs/            a simulated disk that crashes on demand
internal/broker/           topics and consumer-group offsets
internal/server/           the HTTP interface
internal/e2e/              kills the real server mid-load
cmd/spindle/               serve and verify
bench/                     benchmarks, method and recorded results
docs/                      ADRs and the failure-mode table
```

[MIT licence](LICENSE)
