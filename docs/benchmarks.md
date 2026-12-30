# Broker benchmarks

[README](../README.md) · [Delivery and recovery](architecture.md) · [Benchmark source](../benchmark_test.go)

The most useful comparison here is ACK at two queue depths. A depth of 1 leaves an empty file to write. A depth of 1,000 leaves 999 records to encode and sync. The larger snapshot uses about seven times as many bytes of Go heap per operation, even though the disk timings overlap.

## Reproduce the measurements

Run from the repository root on a local filesystem. Tests and benchmarks use temporary directories. No running server is required.

```sh
go version
go test -run '^$' -bench . -benchmem -benchtime=100x -count=5 ./...
```

The table reports the median of five runs of 100 operations each on an Apple M2, macOS arm64, Go 1.23.4, with eight logical processors available to Go. The range is the minimum and maximum **run average**, not per-request latency percentiles. Each message has a decimal ID and a 12-byte payload.

| Operation | Median time/op | Range | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Enqueue | 1.879 ms | 1.743–2.174 ms | 194 | 1 |
| Enqueue in parallel | 4.127 ms | 1.582–4.595 ms | 252 | 1 |
| Claim work | 2.627 µs | 2.026–2.870 µs | 341 | 3 |
| ACK at depth 1 | 7.972 ms | 7.754–8.245 ms | 5,200 | 13 |
| ACK at depth 1,000 | 7.576 ms | 7.143–8.293 ms | 38,001 | 14 |
| Outbox delivery | 14.255 ms | 14.062–15.619 ms | 6,026 | 21 |

## What the timer includes

- **Enqueue** appends and syncs a unique message. Parallel workers share one queue and serialize writes under its mutex. The parallel figure divides elapsed time by total operations across workers.
- **Claim** scans zero to 63 outstanding deliveries, generates a random receipt, and records the lease. The benchmark resets each batch outside the timer. A claim requires no disk write.
- **ACK** times the replacement of the work log, including file sync and rename. Setup, refill, and claim run outside the timer. Depth includes the claimed job.
- **Outbox delivery** processes one ready event, syncs both destination writes, and rewrites its processed status. Publishing, the polling interval, verifying the saved record, and removing it are outside the timer. The destination queues grow during the run.

The first depth-1,000 run allocated 1,013 objects per ACK. Encoding each existing slice element by pointer in [the log rewrite](../storage.go) reduced the median to 14 allocations without changing the file format. The broker still rewrites every remaining record. Increasing queue depth further or changing storage hardware can change the timings substantially.

These measurements exclude HTTP, network time, and work performed by consumers. Use the short 10-iteration CI run to catch broken benchmarks. For performance comparisons, repeat the longer run on the same machine with the same Go version, filesystem, and background load.
