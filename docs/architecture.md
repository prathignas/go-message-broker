# Follow one order through the broker

[README](../README.md) · [HTTP examples](api.md) · [All 26 days](history.md) · [Day 26 review](day26.md)

Suppose the payload is `pack the books`. We'll use `101` as a short example ID. The HTTP handlers generate the real ID from `UnixNano()`.

## How the design changed

| Starting point | Problem | Change |
| --- | --- | --- |
| [Day 10 · FIFO](../days/day10/day10-queue.go#L53-L71) | The queue vanishes on restart. | [Day 11](../days/day11/day11-persistent-queue.go#L47-L95) appends each write to a file and reads the rows on startup. |
| [Day 12 · Groups](../days/day12/day12-queue.go#L107-L125) | Every group can read a message, but only one worker should take an order. | [Day 13](../days/day13/day13-workqueue.go#L129-L151) adds competing consumers. [Day 14](../days/day14/day14-unified.go#L216-L232) separates the two logs. |
| [Day 15 · Fan-out](../days/day15/day15-fanout.go#L310) | A failure between writes leaves only one queue updated. | [Day 16](../days/day16/day16-outbox.go#L102) introduces a poller. [Day 19](../days/day19/day19-backoff.go#L388) schedules retries and [Day 20](../days/day20/day20-dlq.go#L263) sets failed events aside. |
| [Day 13 · Take a job](../days/day13/day13-workqueue.go#L129-L151) | A worker can stop after the broker removes the job. | [Day 21](../day21-ack.go#L687-L732) keeps it on disk until ACK. |

## Where does the message go?

[main](../day21-ack.go#L903-L938) opens the files and creates two instances of the same [Queue](../day21-ack.go#L31-L41) type. The `isWorkQueue` flag decides what [Consume](../day21-ack.go#L754-L760) does.

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Outbox
    participant P as Poller
    participant N as Notifications
    participant Q as Orders
    C->>O: Publish 101
    O-->>C: 201 queued in outbox
    P->>O: GetReady()
    O-->>P: Pending event 101
    P->>N: Enqueue 101
    N-->>P: Saved
    P->>Q: Enqueue 101
    Q-->>P: Saved
    P->>O: MarkProcessed(101)
```

[The publish handler](../day21-ack.go#L1025-L1050) saves the event in the outbox. The client can leave once it gets the ID. A background goroutine checks for ready events every 100 ms. It calls [processPending](../day21-ack.go#L342-L360) to deliver each one.

**Why keep an outbox?** Compare [Day 15’s original fan-out](../days/day15/day15-fanout.go#L310) with [the direct route still in the broker](../day21-ack.go#L982-L1012). If the notification write succeeds and the order write fails, the handler returns an error. There is no pending event for the poller to revisit. With the outbox, the broker can remember exactly which event to try again.

## What if the order write fails?

1. Notifications accepts `101` and sets `seen["101"]` in that queue. Orders returns an error.
2. [RecordFailure](../day21-ack.go#L575-L602) records the reason, increments `Attempts` and sets `NextRetryAt` one second ahead.
3. [GetReady](../day21-ack.go#L614-L630) skips `101` until that time. The poller can deliver `102` while `101` waits.
4. On retry, the poller starts with notifications again. [Enqueue](../day21-ack.go#L789-L815) recognizes `101` and returns success without writing a second copy. Orders gets another chance.
5. If delivery keeps failing, the waits are 1, 2, 4 and 8 seconds. Failure five marks the event `failed`. On the next tick [moveDeadLetters](../day21-ack.go#L285-L294) copies it into `dlq.log` before removing it from the outbox.

A manual [retry](../day21-ack.go#L1081-L1100) keeps the ID and resets the attempt count. A worker NACK takes a separate path and never increments the outbox counter.

## What changes when a worker takes a job?

```mermaid
flowchart TD
    A["Waiting in q.messages"] -->|Consume| B["In q.inFlight with a 10 s deadline"]
    B -->|NACK| A
    B -->|Expired when another worker asks| A
    B -->|ACK| C["Rewrite orders.log without this ID"]
    C -->|Success| D["Delete ID from q.inFlight"]
    C -->|Write failed| B
```

The [worker path](../day21-ack.go#L687-L707) holds the mutex while moving a job between the slice and the map. It releases the lock before the worker does the work. Another worker can take the next job immediately.

Imagine three jobs. A worker takes `101`, a second takes `102`, and `103` waits.

| Moment | Waiting | In flight | IDs on disk |
| --- | --- | --- | --- |
| Before either worker asks | 101, 102, 103 | — | 101, 102, 103 |
| Both workers are busy | 103 | 101, 102 | 101, 102, 103 |
| Worker one ACKs 101 | 103 | 102 | 103, 102 |
| Broker restarts | 103, 102 | — | 103, 102 |

[Ack](../day21-ack.go#L711-L732) saves the waiting jobs **and** the other workers' unfinished jobs. Writing only the waiting slice would lose `102`. The order can change because the broker writes waiting jobs first and then iterates over a map. [Day 25 tests this case](../day25_crash_test.go#L36-L51).

[Nack](../day21-ack.go#L734-L752) puts the job back at the front immediately. An expired job returns when the next work request runs [requeueExpiredLocked](../day21-ack.go#L762-L780). No timer moves it in the background.

## How do subscribers read the same event?

[consumePubSubInternal](../day21-ack.go#L663-L685) reads the entry at the group's offset, increments that offset and attempts to save it before returning. With messages `[101, 102]`, email can read both while analytics reads only `101`. The saved offsets are then `{"email":2,"analytics":1}`. Analytics will read `102` next. Two readers using the same group share one position.

## What survives a restart?

| File in the working directory | What the broker reloads |
| --- | --- |
| `orders.log` | Unacknowledged orders, including work that was in flight |
| `notifications.log` | Notification history, even for groups that have read it |
| `notifications.log.offsets` | The next position for each group |
| `outbox.log` | Events, status, attempts, retry times and errors |
| `dlq.log` | Failed events waiting for manual retry or discard |

[NewQueue](../day21-ack.go#L487-L532) rebuilds `messages` and `seen` from the rows still on disk. In-flight deadlines live only in memory. An ACK removes a row from the order log, so that ID will no longer be in the rebuilt order queue's `seen` map after a restart.

[Cleanup](../day21-ack.go#L324-L340) runs every minute and removes processed outbox entries older than one hour. It leaves the notification history alone.
