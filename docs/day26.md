# Day 26 · Reviewing the broker

[Day index](history.md) · [Architecture](architecture.md) · [HTTP examples](api.md) · [Benchmarks](benchmarks.md) · [Open bugs](bugs.md)

Day 26 brings together the design, measurements and final checks. The runnable broker is still [Day 21](../day21-ack.go). Days 22–25 add benchmarks and tests around it.

## What did ACK change?

Imagine a worker takes an order to pack books and stops halfway through.

| Step | [Day 13](../days/day13/day13-workqueue.go#L129-L151) | [Day 21](../day21-ack.go#L687-L732) |
| --- | --- | --- |
| A worker takes the order | The queue rewrites the log immediately without the job. | The job moves to `inFlight`. Its row stays on disk. |
| The worker stops | The broker has already removed the job. | After the deadline, the next work request can take it again. |
| The broker restarts before ACK | The order is missing from the rewritten log. | The broker reloads the unfinished order as waiting work. |
| The worker finishes | There is no separate ACK step. | ACK rewrites the file without this job and retains other unfinished jobs. |

This also explains the [Day 22 numbers](benchmarks.md). Consuming a job changes memory. Acknowledging it writes all the remaining jobs back to disk. At a depth of 1,000, that means writing 999 jobs to finish one.

## Reproduce the checks

Run from the repository root with Go 1.23 or later. The recorded run used Go 1.23.4 on macOS arm64.

```sh
go build ./...
go vet .
go test -race -shuffle=on -count=1 -cover ./...
go test -run '^$' -bench . -benchmem -benchtime=10x .
```

| Check | Result | What it covered |
| --- | --- | --- |
| Build | Passed | All 23 programs, including the three separate Day 7 exercises |
| [Day 6](../days/day06/day6-persistence_test.go) | 3 passed | Save, reload and missing files |
| [Day 21](../day21-ack_test.go) | 6 passed | ACK persistence, timeouts, duplicate IDs, concurrent ACKs and HTTP responses |
| [Day 23](../day23_race_test.go) | 6 passed | Concurrent reads, writes, deduplication and ACK versus NACK |
| [Day 24](../day24_integration_test.go) | 4 passed | Fan-out, retries, dead letters and redelivery |
| [Day 25](../day25_crash_test.go) | 5 passed | Reopening queue and outbox logs with unfinished work |
| [Day 22](../day22_bench_test.go) | 6 cases ran | Enqueue, consume, ACK at two depths, outbox delivery and parallel enqueue |

All 24 tests passed with the race detector. Day 25 closes and reopens files. A sudden power loss remains outside those tests.

## What is still open?

The [bug notes](bugs.md) cover six cases for the current broker. Start with the oversized log row. It can affect the next message in the file, even if that next message is small.

One older issue is visible by running `go vet ./...`. Days 17–20 use a malformed JSON tag for `Attempts`. Compare [Day 17](../days/day17/day17-cleanup.go#L62) with [Day 21](../day21-ack.go#L51). The earlier programs build with their original tags and formatting intact.
