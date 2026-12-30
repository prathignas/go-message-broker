# Follow one order through the broker

[README](../README.md) · [HTTP examples](api.md) · [Tests by day](history.md)

Suppose the payload is `pack the books`. We'll use `101` as a short example ID. The HTTP handlers generate the real ID from `UnixNano()`.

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

**Why keep an outbox?** Try tracing the older [direct fan-out handler](../day21-ack.go#L982-L1012). If the notification write succeeds and the order write fails, the handler returns an error. There is no pending event for the poller to revisit. With the outbox, the broker can remember exactly which event to try again.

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
