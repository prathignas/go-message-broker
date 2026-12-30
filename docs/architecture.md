# Delivery and recovery

[README](../README.md) · [HTTP API](api.md) · [Benchmarks](benchmarks.md) · [Development history](history.md)

An event can be **accepted** by the outbox, **delivered** to both destinations, and still be **unfinished** at the worker. Those transitions have different failure modes. The outbox tracks delivery to queues. A worker's ACK tracks completion of a job. A subscriber's offset tracks its next read.

## Worker leases

The work log contains both waiting and in-flight orders. Claiming a job changes only memory. Every claim gets a ten-second lease and a fresh receipt. An order ID identifies the job across deliveries, while the receipt identifies a specific attempt.

```mermaid
sequenceDiagram
    participant A as Worker A
    participant Q as Work queue
    participant B as Worker B
    A->>Q: Claim work
    Q-->>A: Job 42, receipt A
    Note over A,Q: Lease expires
    B->>Q: Claim work
    Q-->>B: Job 42, receipt B
    A->>Q: ACK job 42 with receipt A
    Q-->>A: 409 Conflict
    B->>Q: ACK job 42 with receipt B
    Q->>Q: Save all other unfinished jobs
    Q-->>B: 200 OK
```

A NACK returns the job to the queue immediately. An expired lease makes a job eligible for redelivery on the next claim. After a restart all unfinished jobs are available again. Redelivery and rebuilding the queue can change processing order.

An ACK rewrites the work log with every other waiting and in-flight job. The broker removes the acknowledged job from memory only after the replacement succeeds. A failed write leaves the current claim retryable until its lease expires. The rewrite costs more as the queue grows, which is why the [ACK benchmark](benchmarks.md) varies queue depth.

**Design workers for at-least-once delivery.** A worker may finish its external side effect and crash before ACK. Another worker can then receive the same job. Store a stable operation key with the side effect to prevent applying it twice. A receipt prevents an old worker from acknowledging a newer claim, but it cannot undo an external action.

## Outbox and partial delivery

```mermaid
flowchart TD
    P["Pending event"] --> N{"Notification stored?"}
    N -->|Yes| W{"Order stored?"}
    W -->|Yes| S["Mark processed"]
    N -->|No| F["Record failure"]
    W -->|No| F
    F --> T{"Five failures?"}
    T -->|No| R["Wait for next retry"]
    R --> P
    T -->|Yes| D["Move to dead letters"]
    D -->|Retry with same ID| P
    D -->|Discard| X["Remove dead letter"]
```

The [poller](../poller.go) checks for ready events every 100 ms and writes notifications first. If orders are unavailable, a subscriber can see an event before a worker does. The poller retries using the same event ID. The notification queue recognizes that ID and avoids a second append.

After failures one through four the poller schedules delays of 1, 2, 4, and 8 seconds. The fifth failure ends automatic attempts. An operator can inspect the last error and retry or discard the dead letter. This retry policy applies to outbox delivery. A worker NACK does not increment the outbox failure count.

The poller checks once a minute for processed events older than one hour and removes them from the outbox. This cleanup leaves the notification log and all unfinished work intact.

A crash can interrupt the transition between two stores. When moving events to or from dead letters, the broker saves the destination copy before removing the source. Separate files provide no atomic transaction across destinations. The poller serializes transfers with manual retry and discard. An interrupted replay can leave the event in both stores. The poller clears the leftover dead letter before delivering the pending event.

**How long does deduplication last?** Each queue remembers every ID it accepts for the lifetime of the process, so the in-memory ID sets grow with traffic. On startup, each [queue](../queue.go) rebuilds its set of seen IDs from its own log. The notification log retains the full history. An acknowledged order disappears from the work log. If the worker finishes and the broker restarts before the outbox records success, a pending event can recreate that order. This is one reason to make the external operation idempotent.

## Notification offsets

Groups read one shared history. A group offset is the index of its next message. For a group at position 7, the broker reads message 7, saves position 8, and then writes the HTTP response. A failed save leaves the group at 7. If the response is lost after the save, the next request starts at 8. Use a work queue for processing that needs an explicit acknowledgement.

## Storage decisions

The [server](../main.go) takes an exclusive advisory lock on `./data/` using `flock` on Linux and macOS. A second broker pointed at the same directory cannot start. External tools that ignore advisory locks can still change files.

On interrupt or SIGTERM the broker drains active HTTP requests and stops the poller before closing the logs.

The broker keeps the working set in memory and serializes changes under the owning store's mutex. Keeping file writes inside the critical section simplifies consistency and makes disk latency visible to concurrent callers.

| File | Contents | What reopening restores |
| --- | --- | --- |
| `orders.log` | Unacknowledged orders | All unfinished jobs become ready |
| `notifications.log` | Retained notification history | Messages for existing and new groups |
| `notifications.log.offsets` | JSON map of group positions | Each group's next read |
| `outbox.log` | Events and delivery state | Pending work, scheduled retries, and retained results |
| `dlq.log` | Events that exhausted attempts | Failures awaiting manual action |

[Storage code](../storage.go) writes one JSON record per line and syncs appends. A rewrite first creates a temporary file beside the destination, flushes and syncs it, then renames it into place. The rename commits the change. The broker attempts to sync the directory afterward and logs a failure at that step. These safeguards target process restarts on a local filesystem. They do not cover every device, power-loss, or filesystem failure.

Recovery reads complete lines, including records larger than 64 KiB. Invalid JSON, an incomplete final line, or an out-of-range offset stops startup. Continuing with a partial history could cause a later rewrite to erase valid records. Stop the broker, preserve a copy of the entire data directory, and investigate the reported file before restoring a consistent backup. Missing log files can be created empty, so verify the working directory before restarting.
