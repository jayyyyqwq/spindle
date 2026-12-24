# Benchmarks

The log is measured on the real disk through the real fsync, in a temporary
directory, with 100-byte values.

- **Append** appends one record per call from a number of concurrent writers.
  With `SyncAlways` and a single writer, every record pays for its own fsync;
  that is the "fsync per record" baseline. More writers let group commit put
  many appends under one fsync. `SyncNever` bypasses per-append fsync. Sealing a
  segment still syncs it.
- **AppendBatch** is the other way to amortise fsyncs: one writer sends 100 records
  in one `Append`.
- **ReadSequential** reads a preloaded 200,000-record log in pages of 1,000.

`fsyncs/append` and `appends/write` come from the log's own counters, so the
effect of batching is shown directly rather than inferred from timing.

## Linux release run

Go 1.27.5 on Linux amd64, in a two-CPU Debian container on the AMD Ryzen 7
7730U Docker Desktop host. The test uses the container's real filesystem in a
temporary directory. Eight samples per case, with exact record counts in
the timed batched append and read loops.

```bash
GOMAXPROCS=2 go test -p 2 -run '^$' -bench '^BenchmarkAppend$/^sync=always$/^writers=(1|8)$' -benchtime 200ms -count 8 ./bench
GOMAXPROCS=2 go test -p 2 -run '^$' -bench '^Benchmark(AppendBatch|ReadSequential)$' -benchtime 200ms -count 8 ./bench
```

[Linux raw results](results/2026-12-09-linux.txt) · [Linux benchstat](results/2026-12-09-linux-benchstat.txt)

| Linux case | Median time per record | Fsyncs per record |
| --- | ---: | ---: |
| SyncAlways, one writer | 2.29 ms | 1.00 |
| SyncAlways, eight writers | 572 µs | 0.25 |
| SyncAlways, batches of up to 100 | 26.1 µs | 0.010 |
| Sequential read | 152 ns | N/A |

The Windows baseline below predates the exact final-batch counting fix. Its
timings also include a different filesystem and a different fsync interface.

## Command

```bash
go test -run '^$' -bench . -benchtime 3s -count 5 ./bench | tee bench/results/<date>-<os>.txt
go run golang.org/x/perf/cmd/benchstat@latest bench/results/<date>-<os>.txt
```

## Hardware and software of the recorded run

| | |
|---|---|
| CPU | AMD Ryzen 7 7730U, 8 cores / 16 threads |
| RAM | 13.8 GB |
| Disk | Micron MTFDKCD512QFM, NVMe SSD, the system drive (the temp directory is on it) |
| OS | Windows 11 Home |
| Go | 1.27.2 |
| fsync | Go's `File.Sync`, which calls `FlushFileBuffers` on Windows |

Other applications were open on the machine, and an unrelated code review was
running tests on the same disk during part of this run.

## Results

Median of 5 runs, `bench/results/2026-10-29-windows.txt`. Records per second is
`1 / time per record`. The run-to-run spread of the appends was under 1 percent
for one writer and about 6 percent for 64.

| Case | Time per record | Records per second | Appends per write | fsyncs per append |
|---|---|---|---|---|
| `SyncAlways`, 1 writer (fsync per record) | 934 us | about 1,070 | 1.0 | 1.0 |
| `SyncAlways`, 8 writers | 231 us | about 4,330 | 4.0 | 0.25 |
| `SyncAlways`, 64 writers | 29.2 us | about 34,300 | 32.4 | 0.031 |
| `SyncAlways`, 1 writer sending 100 records per call | 9.9 us | about 101,000 | | 0.010 per record |
| `SyncNever`, 1 writer | 7.9 us | about 126,000 | 1.0 | 0 |
| `SyncNever`, 64 writers | 1.04 us | about 963,000 | 29.7 | 0 |

One fsync costs about 0.93 ms on this machine. Group commit with 64 writers is
about 32 times faster than one fsync per record, because each fsync now covers
about 32 appends. A caller that batches 100 records itself is about 95 times
faster.

`ReadSequential` ranged from about 150 to 500 ns per record (2 to 6 million
records per second) across runs on this machine, depending on what else was
running. It is CPU-bound and I could not get a stable figure, so no single
number is quoted for it.

## Caveats

- benchstat reports "need >= 6 samples" because `-count 5` gives five. Read the
  numbers as a shape, not as exact figures.
- **fsync cost is the whole story and it is specific to this disk and OS.** A
  consumer NVMe drive with `FlushFileBuffers` on Windows is not a server SSD
  with a power-loss-protected cache on Linux, where an fsync can be an order of
  magnitude cheaper. The ratios between the rows are the finding, not the
  absolute rates.
- The HTTP server adds its own cost on top; these numbers are for the library.
- Reads come from the operating system's file cache, so `ReadSequential` shows
  the cost of decoding and checking records, not disk speed.
- CI only runs a short smoke pass.
