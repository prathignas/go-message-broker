# Why is Consume so much faster than ACK?

[README](../README.md) · [Day 22 source](../day22_bench_test.go)

[Consume](../day21-ack.go#L687-L707) moves one job from a slice to an in-memory map. [Ack](../day21-ack.go#L711-L732) builds a list of all other unfinished jobs and [rewrites the log](../day21-ack.go#L110-L143). The benchmark times different amounts of work.

## Repeat the measurement

```sh
go test -run '^$' -bench . -benchmem ./...
```

One run of the original Day 22 benchmarks on an Apple M2, macOS arm64, Go 1.23.4, with eight logical processors. Times include the local filesystem where the benchmark writes to disk. They can vary between runs.

| Benchmark | Iterations | Time per operation | Bytes per operation | Allocations per operation |
| --- | ---: | ---: | ---: | ---: |
| Enqueue | 349 | 3.612 ms | 208 | 1 |
| Consume | 1,248,475 | 963.7 ns | 0 | 0 |
| ACK at depth 1 | 265 | 4.625 ms | 840 | 8 |
| ACK at depth 1,000 | 100 | 11.432 ms | 65,626 | 1,008 |
| Outbox delivery | 94 | 11.758 ms | 1,699 | 17 |
| Parallel enqueue | 391 | 2.937 ms | 219 | 1 |

## What the timer includes

- [Enqueue](../day22_bench_test.go#L46-L60) appends JSON, syncs the file and updates memory. [Parallel enqueue](../day22_bench_test.go#L172-L191) shares one queue across goroutines. Its time per operation measures aggregate throughput.
- [Consume](../day22_bench_test.go#L62-L88) uses batches of up to 64 jobs. It checks up to 63 in-flight entries for expiry. The timer excludes building the batch and clearing the map.
- [ACK](../day22_bench_test.go#L90-L124) starts with one job in flight. At depth 1 the replacement file is empty. At depth 1,000 the broker writes 999 remaining jobs. Setup and consumption are outside the timer.
- [Outbox delivery](../day22_bench_test.go#L126-L170) times one call to `processPending`, including both enqueues, marking the event processed and printing the delivery line. It excludes the poller's 100 ms wait.

To focus on the cost of a longer log, run `go test -run '^$' -bench '^BenchmarkAck$' -benchmem .` and compare the two rows. These are direct Go calls, so the numbers exclude HTTP and worker processing time.
