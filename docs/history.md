# How the queue grew, day by day

[README](../README.md) · [Architecture](architecture.md) · [Open questions](bugs.md)

Each early exercise started with the previous day's code. The links below jump to where those ideas ended up in the Day 21 broker. Days 22–25 exercise the same implementation.

| Day | Question | Where to look |
| --- | --- | --- |
| 10 | How do I give the first item to the next caller? | [A slice and Dequeue](../day21-ack.go#L817-L835) |
| 11 | Where do messages come from after a restart? | [Enqueue writes a row](../day21-ack.go#L789-L815) and [NewQueue reads it back](../day21-ack.go#L487-L532) |
| 12 | How can two groups read the same notification? | [A separate offset for each group](../day21-ack.go#L645-L685) |
| 13 | What if only one worker should take a job? | [Take the first waiting item under a mutex](../day21-ack.go#L687-L707) |
| 14 | How can both queues use the same interface? | [Consume chooses a path](../day21-ack.go#L754-L760) |
| 15 | Can one HTTP request write to both queues? | [Direct fan-out](../day21-ack.go#L982-L1012) |
| 16 | How do I remember an event when the second write fails? | [Save to the outbox](../day21-ack.go#L534-L551) and [deliver in the background](../day21-ack.go#L342-L360) |
| 17 | Which outbox rows can I remove? | [Cleanup checks status and age](../day21-ack.go#L431-L458) |
| 18 | How does a subscriber resume after restart? | [Save and reload group offsets](../day21-ack.go#L379-L421) |
| 19 | Can later events proceed while a failed one waits? | [RecordFailure](../day21-ack.go#L575-L602) and [GetReady](../day21-ack.go#L614-L630) |
| 20 | What happens after five failed attempts? | [Move to the DLQ](../day21-ack.go#L285-L294) and [replay by ID](../day21-ack.go#L1081-L1100) |
| 21 | What if a worker takes a job and disappears? | [ACK, NACK and timeout](../day21-ack.go#L687-L780) and [six tests](../day21-ack_test.go) |
| 22 | Why does ACK slow down with a longer queue? | [Benchmarks](../day22_bench_test.go) and [measurements](benchmarks.md) |
| 23 | Who wins when 20 workers ask for one job? | [Concurrent access tests](../day23_race_test.go) |
| 24 | What if notifications succeeds and orders fails? | [Partial delivery and retry](../day24_integration_test.go#L31-L62) |
| 25 | What happens to unfinished work when the logs reopen? | [Restart tests](../day25_crash_test.go) |

## Four tests worth replaying

Run from the project root. Each uses temporary files.

```sh
go test -v -run '^TestAckSaveFailureAllowsRetry$' .
go test -race -v -run '^TestConcurrentConsume$' .
go test -v -run '^TestIntegrationPartialFailureRetry$' .
go test -v -run '^TestRestartRecoversOnlyUnfinishedOrders$' .
```

1. **Failed ACK.** A directory blocks the temporary file. The worker can retry the same ACK after the obstruction is gone.
2. **Twenty workers.** Closing a channel releases the goroutines together. Exactly one should get the job.
3. **Partial delivery.** The test moves the retry time into the past. Check why the second attempt leaves just one notification.
4. **Restart.** Three orders start in the queue. One finishes, one is in flight and one is waiting. Reopening the log should bring back exactly two. The test closes and reopens files, so it covers a restart without simulating a power cut.
