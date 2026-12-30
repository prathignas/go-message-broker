# Development history

[README](../README.md) · [Architecture](architecture.md) · [Benchmarks](benchmarks.md)

The broker grew out of a series of Go exercises. Day numbers identify the original exercises. The standalone project combines the implementation and tests in one Go module.

| Exercises | Engineering question | What changed |
| --- | --- | --- |
| 10–11 | What survives a restart? | An HTTP FIFO queue gained an append-only message log and startup replay. |
| 12–14 | Who should receive the next message? | Independent subscriber offsets and competing workers became separate delivery modes in one server. |
| 15–17 | What happens if the first destination accepts an event and the second fails? | Direct fan-out led to a persistent outbox, background delivery, and cleanup of old processed events. |
| 18–20 | How should progress survive downtime and repeated errors? | The broker persisted group offsets, scheduled retries with exponential backoff, and added a dead-letter queue with replay and discard. |
| 21 | What if saving the ACK fails? | The broker began saving the remaining work before removing a job from memory. Tests covered failed ACKs and reopening queue files. |
| 22–25 | Which assumptions hold under load or after reopening the logs? | Benchmarks, concurrency tests, integration scenarios, and restart tests exercised the same broker implementation. |

## Four experiments to repeat

Run these commands from the module root. The tests use temporary files.

```sh
go test -v -run '^TestAckSaveFailureAllowsRetry$' .
go test -v -run '^TestIntegrationPartialFailureRetry$' .
go test -race -count=3 -run '^(TestConcurrent|TestRestart)' .
go test -v -run '^TestInterruptedRetryAfterProcessExit$' .
```

1. [Failed ACK](../ack_test.go) blocks creation of the replacement log. The first ACK must fail without losing the job. After the obstruction is gone, a retry can complete.
2. [Partial delivery](../integration_test.go) lets the notification write succeed and makes the order write fail. Retrying the same event must leave one notification and one order.
3. [Concurrent access](../concurrency_test.go) exercises shared state while the race detector is active. [Restart recovery](../recovery_test.go) reopens the same paths and checks which jobs and retry fields survived.
4. [Interrupted replay](../recovery_test.go) exits a child process without cleanup after copying a dead letter into the outbox. The parent recovers the unfinished order, completes the replay, and checks both destinations and the dead-letter queue.

These tests exercise process restarts. They do not simulate sudden power loss or prove that storage hardware honors flush requests.

## A restart bug that small messages missed

The earlier log reader used a scanner with a default token limit around 64 KiB. A 70 KiB payload could be accepted and written, yet the order queue failed to reopen. The outbox reader stopped at the oversized record and returned an incomplete history, hiding even the smaller event that followed it.

The [log reader](../storage.go) now reads through each newline and propagates read and decode errors. [Storage regression tests](../storage_test.go) write an 80 KiB record followed by a small one, then reopen the work queue, outbox, and dead-letter queue. They also check that malformed logs cause a startup error without changing the original files.

```sh
go test -v -run '^(TestLargeRecordRecovery|TestRecoveryRejectsCorruptLogs)$' .
```
